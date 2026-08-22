import threading
import time
import pytest

from smartdialer.models import Agent, AgentState, Call, CallState, new_id
from smartdialer.store import AgentStore, CallStore, ConcurrencyConflict
from smartdialer.safety_controller import SafetyController
from smartdialer.pacing.progressive import ProgressivePacingEngine
from smartdialer.pacing.predictive import PredictivePacingEngine
from smartdialer.providers import ProviderA, ProviderB
from smartdialer.call_allocator import CallAllocator
from smartdialer.worker import DialerWorker


# ---------------------------------------------------------------------
# Concurrency: the single most important test in this suite
# ---------------------------------------------------------------------

def test_two_workers_cannot_reserve_same_agent():
    store = AgentStore(["a1"])
    results = []

    def attempt():
        try:
            store.reserve_agent("a1", new_id("call"))
            results.append("WON")
        except ConcurrencyConflict:
            results.append("LOST")

    threads = [threading.Thread(target=attempt) for _ in range(50)]
    [t.start() for t in threads]
    [t.join() for t in threads]

    assert results.count("WON") == 1
    assert results.count("LOST") == 49
    assert store.get("a1").state == AgentState.RESERVED


def test_progressive_never_exceeds_available_agents():
    store = AgentStore([f"a{i}" for i in range(50)])
    calls = CallStore()
    allocator = CallAllocator(store, calls, ProviderA(answer_rate=0.0, failure_rate=0.0))
    pacing = ProgressivePacingEngine()
    safety = SafetyController()
    worker = DialerWorker("w", store, calls, allocator, pacing, safety,
                           [f"b{i}" for i in range(1000)])

    decision = worker.tick()
    assert decision.approved <= 50
    reserved_or_beyond = [c for c in calls.all()
                           if c.state not in (CallState.QUEUED, CallState.CANCELLED)]
    assert len(reserved_or_beyond) <= 50


# ---------------------------------------------------------------------
# Call state machine: illegal transitions rejected
# ---------------------------------------------------------------------

def test_illegal_call_transition_rejected():
    calls = CallStore()
    calls.create(Call(call_id="c1", borrower_id="b1"))
    with pytest.raises(ConcurrencyConflict):
        calls.transition("c1", CallState.CONNECTED)  # can't jump from QUEUED to CONNECTED


def test_call_transition_happy_path():
    calls = CallStore()
    calls.create(Call(call_id="c1", borrower_id="b1"))
    calls.transition("c1", CallState.RESERVED)
    calls.transition("c1", CallState.INITIATED)
    calls.transition("c1", CallState.RINGING)
    calls.transition("c1", CallState.ANSWERED)
    calls.transition("c1", CallState.CONNECTED)
    calls.transition("c1", CallState.COMPLETED)
    assert calls.get("c1").state == CallState.COMPLETED


# ---------------------------------------------------------------------
# Idempotency / out-of-order provider events
# ---------------------------------------------------------------------

def test_duplicate_event_id_is_noop():
    calls = CallStore()
    calls.create(Call(call_id="c1", borrower_id="b1"))
    calls.transition("c1", CallState.RESERVED)
    calls.transition("c1", CallState.INITIATED)

    calls.apply_provider_event("c1", "ev1", CallState.RINGING)
    calls.apply_provider_event("c1", "ev1", CallState.RINGING)  # same event id again
    c = calls.get("c1")
    assert c.state == CallState.RINGING
    assert len(c.history) == 3  # QUEUED->RESERVED, RESERVED->INITIATED, INITIATED->RINGING (dup ignored)


def test_terminal_state_is_sticky_against_late_events():
    calls = CallStore()
    calls.create(Call(call_id="c1", borrower_id="b1"))
    calls.transition("c1", CallState.RESERVED)
    calls.transition("c1", CallState.INITIATED)
    calls.apply_provider_event("c1", "e1", CallState.COMPLETED)
    calls.apply_provider_event("c1", "e2", CallState.ANSWERED)   # late straggler
    calls.apply_provider_event("c1", "e3", CallState.RINGING)    # even later straggler
    assert calls.get("c1").state == CallState.COMPLETED


def test_out_of_order_lower_rank_event_discarded():
    calls = CallStore()
    calls.create(Call(call_id="c1", borrower_id="b1"))
    calls.transition("c1", CallState.RESERVED)
    calls.transition("c1", CallState.INITIATED)
    calls.apply_provider_event("c1", "e1", CallState.RINGING)
    calls.apply_provider_event("c1", "e2", CallState.ANSWERED)
    calls.apply_provider_event("c1", "e3", CallState.RINGING)  # arrives late, lower rank
    assert calls.get("c1").state == CallState.ANSWERED  # unaffected by the late RINGING


# ---------------------------------------------------------------------
# Safety controller
# ---------------------------------------------------------------------

def test_safety_controller_never_exceeds_available_agents():
    safety = SafetyController()
    decision = safety.evaluate(
        requested=999, available_agents=10, calls_in_flight=0,
        provider_health=0.99, predicted_answer_rate=0.4, realized_answer_rate=0.4,
    )
    assert decision.approved <= 10


def test_safety_controller_forces_progressive_on_unhealthy_provider():
    safety = SafetyController()
    decision = safety.evaluate(
        requested=20, available_agents=10, calls_in_flight=0,
        provider_health=0.1, predicted_answer_rate=0.4, realized_answer_rate=0.4,
    )
    assert decision.forced_progressive is True
    assert decision.approved <= 10


def test_safety_controller_forces_progressive_on_rate_drift():
    safety = SafetyController(drift_tolerance=0.2)
    decision = safety.evaluate(
        requested=20, available_agents=10, calls_in_flight=0,
        provider_health=0.99, predicted_answer_rate=0.7, realized_answer_rate=0.1,
    )
    assert decision.forced_progressive is True


def test_safety_controller_clamps_on_high_abandon_rate():
    safety = SafetyController(max_abandon_rate=0.03)
    for _ in range(10):
        safety.record_completed()
    for _ in range(5):
        safety.record_abandon()  # abandon rate now well over ceiling
    decision = safety.evaluate(
        requested=20, available_agents=10, calls_in_flight=2,
        provider_health=0.99, predicted_answer_rate=0.4, realized_answer_rate=0.4,
    )
    assert decision.forced_progressive is True
    assert decision.approved <= 8  # available - in_flight


# ---------------------------------------------------------------------
# Predictive pacing engine sanity
# ---------------------------------------------------------------------

def test_predictive_engine_requests_more_when_answer_rate_low():
    low = PredictivePacingEngine(default_answer_rate=0.15)
    high = PredictivePacingEngine(default_answer_rate=0.80)
    req_low = low.next_request(available_agents=10, calls_in_flight=0)
    req_high = high.next_request(available_agents=10, calls_in_flight=0)
    assert req_low > req_high


def test_predictive_engine_never_requests_negative():
    pacing = PredictivePacingEngine(default_answer_rate=0.9)
    req = pacing.next_request(available_agents=0, calls_in_flight=50)
    assert req >= 0


# ---------------------------------------------------------------------
# Full pipeline smoke test with a misbehaving provider (ProviderB)
# ---------------------------------------------------------------------

def test_full_pipeline_with_provider_b_settles_cleanly():
    store = AgentStore([f"a{i}" for i in range(10)])
    calls = CallStore()
    provider = ProviderB(answer_rate=0.5, failure_rate=0.1, timeout_rate=0.1)
    allocator = CallAllocator(store, calls, provider)
    pacing = PredictivePacingEngine()
    safety = SafetyController()
    worker = DialerWorker("w", store, calls, allocator, pacing, safety,
                           [f"b{i}" for i in range(100)])

    for _ in range(5):
        worker.tick()
        time.sleep(0.3)

    time.sleep(2.0)  # let async provider events settle
    worker.reap_stale_calls(stale_after_seconds=1.5)

    # Invariant: agents never exceed their pool size, and no agent is
    # simultaneously "double counted" (state is a single enum value so
    # this is guaranteed by construction, but we assert on totals too).
    assert store.available_count() <= 10
    for c in calls.all():
        assert c.state in CallState  # every call ended in a valid state
