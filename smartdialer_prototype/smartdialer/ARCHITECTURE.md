# SmartDialer — Architecture Decision Document

## 1. High-level architecture

```
                 +-----------+
                 | Campaign  |  (borrower queue)
                 +-----+-----+
                       |
                       v
      +----------------------------------+
      | Pacing Engine                    |
      |  - Progressive: 1 agent = 1 req  |
      |  - Predictive: rolling stats     |
      +----------------+-----------------+
                       | "I think we can start N calls"
                       v
      +----------------------------------+
      | Safety Controller                |   <-- non-bypassable boundary
      |  - hard cap = available agents   |
      |  - provider health check         |
      |  - predicted vs realized drift   |
      |  - abandon-rate ceiling          |
      +----------------+-----------------+
                       | approved count (<= requested)
                       v
      +----------------------------------+
      | Call Allocator                   |
      |  - picks agent/borrower pairs    |
      |  - atomic agent reservation      |
      |  - talks to TelecomProvider      |
      +----------------+-----------------+
                       |
                       v
      +----------------------------------+
      | TelecomProvider (A or B, mocked) |
      +----------------------------------+
```

**Why this shape, structurally, prevents the safety mechanism from being
switched off:** the pacing engine's only output is an integer, handed to a
function it calls (`safety.evaluate(...)`). It has no reference to
`CallAllocator` or `TelecomProvider` at all — there is no method on the
pacing engine that could place a call even if its code were buggy or
adversarial. Enforcement is by object graph, not convention.

## 2. Agent state machine

```
OFFLINE -> AVAILABLE -> RESERVED -> DIALING -> CONNECTED -> WRAP_UP -> AVAILABLE
              ^                        |                                  |
              |________________________|__________________________________|
              (any state can also drop to OFFLINE / PAUSED — agents can vanish or pause at any point)
```

Implemented as an explicit transition table (`AGENT_TRANSITIONS` in
`models.py`) — an illegal transition raises rather than silently
succeeding, which is what turns "we think this can't happen" into "the
code refuses to let it happen."

### Preventing two workers from reserving the same agent

Each `Agent` record has its own `threading.Lock`. `reserve_agent()`:

1. Acquires that agent's lock.
2. Re-checks `state == AVAILABLE` *inside* the lock (not before).
3. Only then flips to `RESERVED` and bumps a `version` counter.

A second worker racing in either blocks on the lock and then sees
`state != AVAILABLE` (fails cleanly with `ConcurrencyConflict`), so exactly
one worker ever wins per agent. `run_concurrent_reservation_demo()` in
`simulator.py` races 20 threads for 1 agent and asserts exactly 1 winner;
`tests/test_smartdialer.py::test_two_workers_cannot_reserve_same_agent`
does the same with 50.

**This is a stand-in for real row-level locking, not a toy.** The same
pattern in Postgres is:

```sql
UPDATE agents SET state='RESERVED', version=version+1, reserved_by_call=?
WHERE agent_id=? AND state='AVAILABLE' AND version=?;
-- if rowcount == 0 -> someone else won, fail cleanly
```

or `SELECT ... FOR UPDATE` inside a transaction. In Redis it's a `WATCH` /
`MULTI` or a Lua script (atomic on the Redis side). The *lock in this
prototype and a `WHERE version = ?` in Postgres solve the identical
problem* — that's why the prototype doesn't need Postgres/Redis to prove
the concurrency story is sound; it needs to prove the *algorithm* is
sound, and the algorithm ports directly.

## 3. Call state machine

```
QUEUED -> RESERVED -> INITIATED -> RINGING -> ANSWERED -> CONNECTED -> COMPLETED
   |          |            |           |          |
   v          v            v           v          v
CANCELLED  CANCELLED/    FAILED/    FAILED/    FAILED/COMPLETED
           FAILED        CANCELLED  CANCELLED
```

`INITIATED -> ANSWERED` directly is also legal (some providers skip/drop
the `RINGING` event on fast-connecting lines) — discovered while writing
tests, see `models.py` comment. This is exactly the kind of "the provider
won't behave nicely" case the assignment warns about; the fix is to make
the *legal-transition table* match reality, not to special-case the event
handler.

### Handling a hostile provider: `CallStore.apply_provider_event`

Three independent guards, applied in order:

1. **Duplicate event id -> no-op.** Every event carries a unique
   `event_id`; we track `seen_event_ids` per call and short-circuit dupes
   before touching state at all.
2. **Terminal state is sticky.** Once a call reaches `COMPLETED` /
   `FAILED` / `CANCELLED`, every later event is discarded. We don't
   "resurrect" a finished call because a stale `RINGING` arrives after
   `COMPLETED` — first terminal state wins.
3. **Out-of-order events are rank-checked.** `CALL_STATE_RANK` gives each
   mid-flight state a number (`QUEUED=0 ... CONNECTED=5`). An incoming
   event whose rank is `<=` the call's current rank is discarded as stale
   — e.g. a late `RINGING` (rank 3) arriving after we've already recorded
   `ANSWERED` (rank 4) is dropped, not applied.

Worked examples (from `simulator.run_duplicate_and_out_of_order_demo`):

- `ANSWERED, ANSWERED, ANSWERED, COMPLETED` → dedup + terminal-sticky
  collapse this to exactly one `ANSWERED` transition followed by one
  `COMPLETED` transition. Final state: `COMPLETED`.
- `COMPLETED, ANSWERED, RINGING` → first event lands the call in
  `COMPLETED`; the following `ANSWERED` and `RINGING` are both discarded
  by the terminal-sticky rule. Final state: `COMPLETED`.
- **Worker crashes right after `ANSWERED`, then `COMPLETED` arrives later**
  (from the technical-discussion question list): the crash doesn't matter
  to `apply_provider_event` at all — it's a pure function of
  `(call_id, event_id, new_state)` against whatever's in the store, called
  by *whichever* process/thread receives the provider callback. There's no
  "the worker that started this call must be the one to finish it"
  assumption anywhere.

## 4. Failure cases — what happens

| Case | What happens |
|---|---|
| **Worker crash** (reserved → borrower reserved → call initiated → crash) | The call is left in `RESERVED`/`INITIATED` with a real `updated_at` timestamp. A separate **reaper** pass (`DialerWorker.reap_stale_calls`, run every tick by every worker — it's idempotent and ownerless) marks any call stuck past a threshold as `FAILED` and releases its agent back to `AVAILABLE`. No "worker registry" or heartbeat system needed for this prototype's scale; at real scale this becomes a periodic reconciliation job, see §6. |
| **Provider outage** | `provider.health()` drops. On the very next tick, the Safety Controller's rule 3a (`provider_health < floor`) forces progressive-equivalent pacing (cap ≈ available agents) regardless of what the predictive engine asked for. New calls are throttled to what's safe; in-flight calls are left to resolve (they'll either complete or eventually get reaped if the provider truly stops responding). Retries aren't automatic per-call in this prototype — a failed call's borrower simply re-enters the queue on the next campaign pass, which avoids hammering a provider that's already struggling. |
| **Agent availability suddenly drops** (100 → 60 in seconds) | `available_agents` is read live from `AgentStore.available_count()` on every single tick — there's no cached/stale copy anywhere in the pacing path. So reaction is immediate, within one tick interval (demoed in `run_agent_dropout_demo`: the very next `tick()` requests 0 more calls). |
| **Duplicate events** | See §3 — deduplicated by `event_id`, zero extra state transitions. |
| **Out-of-order events** | See §3 — rank-checked, stale events discarded rather than applied or crashing. |

## 5. Predictive pacing logic ("why 17 calls and not 10?")

No ML model — a rolling-window statistical estimator (`pacing/predictive.py`):

```
answer_rate      = (answered outcomes) / (all outcomes) over last 50 calls
target_in_flight = available_agents / answer_rate
request          = target_in_flight - calls_already_in_flight
request          = min(request, available_agents * 1.5)   # sanity cap
```

Intuition: if only 35% of dialed calls answer, we need roughly
`agents / 0.35 ≈ 2.9×` as many attempts in flight as we have agents, to
keep exactly `agents`-worth of connects landing. We subtract calls already
committed so we don't double-request capacity we've already asked for.
`pacing.explain()` prints this reasoning for any tick, which is how you'd
answer "why did the system decide to initiate 17 calls instead of 10" in
the interview — the number is always reconstructable from
`(answer_rate, available_agents, calls_in_flight)` at that tick.

Deliberately **not** a black box: this is a Little's-Law-flavored heuristic
(true Erlang-C would also model the answer-to-connect handoff distribution
and staffing curves), chosen because it's auditable in one line, easy to
sanity-check under scenario A/B/C, and — critically — it doesn't matter how
clever it is, because the Safety Controller is what actually enforces
safety, not the pacing math.

## 6. Distributed system thinking

The assignment explicitly says not to reach for Kafka/Redis/microservices
just because they sound impressive. Here's the reasoning for what this
prototype uses instead, and where each piece stops scaling:

- **Agent/borrower allocation, duplicate jobs, concurrent updates** — all
  solved by the same primitive: atomic compare-and-swap on a row, guarded
  by a lock (in-memory here; `UPDATE ... WHERE version = ?` in Postgres at
  real scale). One primitive, reused everywhere, is simpler to reason
  about than different mechanisms per problem.
- **Idempotency / retries** — every provider event carries a globally
  unique `event_id`; the call store's `seen_event_ids` set is the
  dedup key. A retried "place call" request just needs the allocator to be
  idempotent on `call_id` (create-if-absent), which `CallStore.create`
  already is structurally.
- **Worker crashes / stale state** — no worker "owns" a call in a way that
  matters after the fact. Any process can run the reaper against shared
  state and reach the same conclusion. This avoids needing distributed
  leader election or heartbeats just to detect a stuck call — a stuck call
  is *visible in the data* (an old `updated_at` on a non-terminal state),
  not something you need cluster coordination to notice.
- **Multiple dialer workers on the same campaign** — because allocation is
  a CAS on shared state, N workers can run the *identical* `tick()` loop
  against the same stores with no partitioning logic needed. The store is
  the coordination point, not the workers.

What we deliberately did **not** add: a message queue between pacing and
allocation (there's no need to decouple two in-process function calls that
run in milliseconds), a cache layer in front of agent state (the
"DB says AVAILABLE but cache says RESERVED" trap from the assignment's
question list is exactly why — a stale cache is a source of exactly the
bug we're trying to prevent, not a fix for one), and per-agent
microservices (agents aren't independent enough to shard that way; the
Safety Controller needs a *global* view of available capacity).

## 7. Scale: 100 → 1,000 → 10,000 agents — what breaks first, and why

**What breaks first: the single in-process lock-per-row store itself**,
for two independent reasons that hit at different agent counts:

1. **Single point of coordination.** All reservation traffic for all
   10,000 agents currently goes through one Python process. That process
   is a single point of failure and a single throughput ceiling — the load
   test in `tests/load_test.py` shows ~150k reservation-ops/sec is
   achievable *in one process*, but that's an in-memory dict with Python's
   GIL serializing thread execution; it is not representative of real
   cross-process throughput, and it's exactly the same problem whether
   agent count is 100 or 10,000 — it's a property of "one process," not of
   scale per se.

2. **Lock contention on hot agents at genuine multi-process scale.** With
   multiple real dialer worker *processes* (not threads in one process),
   the CAS moves to the database: `UPDATE ... WHERE agent_id=? AND
   state='AVAILABLE'`. At 100–1,000 agents with a handful of workers,
   row-level locking is fine — conflict rate is low because there are many
   more agents than concurrent reservation attempts. At 10,000 agents, the
   real bottleneck isn't lock contention *per agent* (there are more agents
   to spread load across) — **it's the write throughput of a single
   Postgres primary handling every reservation, provider-event, and
   pacing-tick write for the whole system**, plus **the campaign-level
   pacing calculation itself**, which currently assumes one process can
   see "how many agents are available right now" instantaneously and
   globally.

**How I'd fix it, in order:**

1. **Partition by campaign, not by agent.** Most collections operations
   run many campaigns concurrently; each campaign's pacing loop only needs
   a consistent view of *its own* agent pool. Sharding the coordination
   point by campaign turns one global bottleneck into N independent ones
   — this is the single highest-leverage change and doesn't require new
   infrastructure, just a partitioning key.
2. **Move the hot-path CAS to the database with proper indexing**
   (`agent_id` PK, `state` indexed) and accept eventual consistency for
   *read* paths (dashboards, monitoring) while keeping the reservation
   *write* path strongly consistent — reads don't need to block on the
   same lock writes do.
3. **Only then** consider a queue (e.g. for provider events specifically,
   which are naturally an inbound event stream) — but not for the
   reservation path itself, where a queue would add latency to a decision
   that needs to be atomic and fast.

"Add more servers" doesn't fix any of this on its own, because more
worker processes hitting one database primary just moves the contention
point, it doesn't remove it — hence partitioning before scaling out.

## 8. Provider abstraction

`TelecomProvider` is a two-method interface (`place_call`, `health`). The
dialer only ever depends on the interface. `ProviderA` (fast, reliable, low
failure) and `ProviderB` (slower, occasional timeouts, duplicate events,
out-of-order events) implement it identically from the allocator's point of
view — the allocator's own code never branches on provider identity. A real
Plivo/Twilio adapter is a third implementation of the same interface; the
Safety Controller/pacing/allocator code wouldn't change at all.

## 9. What I'm least confident about

The predictive pacing formula (`§5`) is a reasonable first cut, but it
treats "calls in flight" as homogeneous — it doesn't distinguish a call
that just started dialing (long way from resolving) from one that's
already ringing (about to resolve one way or another). A more accurate
model would weight in-flight calls by *expected time-to-resolution*, not
just count them. I kept it simple because the Safety Controller is the
actual safety boundary, but a more accurate predictor would mean less
oscillation between over- and under-pacing (visible in the scenario logs —
requested counts swing between 0 and near-agent-count tick to tick).

## 10. Final question

> How would you build a SmartDialer that gets as much of the utilization
> benefit of predictive dialing as possible, while retaining the
> deterministic safety characteristics of progressive dialing?

Don't try to make the *predictive engine* safe — make it advisory-only,
and put a deterministic, non-bypassable controller between it and the
telecom provider that enforces the same hard invariant progressive dialing
guarantees by construction ("never more agent-bound calls than available
agents," plus a bounded, explicitly-configured lead ratio for the abandon
buffer). The predictive engine's only job is to answer "how many calls
would be useful," as a plain number, with no path to a phone line. Safety
comes from the *shape of the pipeline* (pacing engine has no reference to
the allocator or provider) plus a controller that ignores the pacing
engine entirely and falls back to progressive-equivalent behavior whenever
its inputs look untrustworthy (provider unhealthy, predicted-vs-realized
answer rate has drifted, abandonment is climbing). That gets you
predictive dialing's utilization upside during normal operation, and
progressive dialing's safety guarantee during every abnormal one — because
it's the same guarantee, always enforced by the same component, regardless
of which pacing engine produced the request.
