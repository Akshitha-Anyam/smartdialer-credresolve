# SmartDialer

A functional prototype of a collections dialer supporting **Progressive**
and **Predictive** dialing modes, with a hard **Safety Controller** boundary
between pacing decisions and the telecom provider.

```
Campaign -> Pacing Engine (Progressive | Predictive) -> Safety Controller -> Call Allocator -> Telecom Provider
```

## Setup

Requires Python 3.10+ (uses `X | Y` type hints and dataclasses).

```bash
cd smartdialer
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

No database, no external services — everything runs in-process so it's a
`pip install` and go.

## Run the demos / simulation

```bash
python -m smartdialer.simulator
```

This runs, in order:
1. **Concurrency demo** — 20 threads race to reserve 1 agent; exactly one wins.
2. **Duplicate + out-of-order provider events** — shows a call surviving a
   flood of duplicate `ANSWERED` events and stragglers arriving after
   `COMPLETED`.
3. **Worker crash demo** — a call stuck in `INITIATED` gets reaped and its
   agent released.
4. **Provider outage demo** — Safety Controller reacts the instant
   `provider.health()` drops.
5. **Agent dropout demo** — 40 of 100 agents vanish; the very next tick
   reflects it (no lag, because pacing always reads live `available_count()`).
6. **Scenario matrix A/B/C** from the assignment (answer rate × talk time),
   plus a progressive-mode baseline for comparison — prints every pacing
   decision and the Safety Controller's reasoning for each tick.

## Run the tests

```bash
python -m pytest tests/test_smartdialer.py -v
```

14 tests covering: concurrent agent reservation, call/agent state-machine
legality, event idempotency (duplicates), out-of-order event handling,
Safety Controller clamping (unhealthy provider, answer-rate drift, abandon
rate), predictive-engine sanity, and a full pipeline smoke test against the
misbehaving `ProviderB`.

## Run the load test

```bash
python -m tests.load_test
```

Hammers agent reservation with many threads at 100 / 1,000 / 10,000-agent
pool sizes and reports conflict rate + throughput. See `ARCHITECTURE.md` for
what this does (and doesn't) tell us about real scale.

## Project layout

```
smartdialer/
  models.py            Agent + Call state machines (states, legal transitions)
  store.py              Thread-safe stores; atomic agent reservation (CAS);
                         idempotent/out-of-order-safe provider event handling
  providers.py           TelecomProvider interface + ProviderA (reliable) /
                         ProviderB (slow, duplicate/out-of-order events)
  safety_controller.py  The non-bypassable boundary between pacing and dialing
  pacing/
    progressive.py       1 available agent -> at most 1 call requested
    predictive.py        Rolling-window statistical pacing engine
  call_allocator.py     Picks agent+borrower pairs, talks to the provider,
                         drives state transitions off provider events
  worker.py              Ties it together into one tick(); stale-call reaper
                         for crash recovery
  simulator.py           Runnable demos (see above)
tests/
  test_smartdialer.py    Unit tests
  load_test.py           Basic concurrency/throughput load test
ARCHITECTURE.md          Design decisions, failure-mode reasoning, scaling
                         analysis, and the short final-question answer
```

## Which mode is implemented?

Both. Progressive is the deliberately-simple baseline; Predictive is the
main mode with the statistical pacing engine. The Safety Controller applies
to both — in fact Progressive mode *is* what the Safety Controller falls
back to when it doesn't trust the predictive numbers.
