"""
Simulator / demo runner.

Run with:  python -m smartdialer.simulator
Prints a running log of pacing decisions, safety-controller decisions,
and final metrics for each scenario, plus explicit demonstrations of the
five failure cases the assignment calls out.
"""

from __future__ import annotations
import random
import time
import threading

from .models import AgentState, CallState, new_id
from .store import AgentStore, CallStore, ConcurrencyConflict
from .providers import ProviderA, ProviderB
from .call_allocator import CallAllocator
from .safety_controller import SafetyController
from .pacing.progressive import ProgressivePacingEngine
from .pacing.predictive import PredictivePacingEngine
from .worker import DialerWorker


def make_borrowers(n: int):
    return [f"borrower_{i}" for i in range(n)]


def run_scenario(name, num_agents, provider, mode, answer_rate_hint,
                  avg_talk_time, ticks=15, tick_sleep=0.4, num_borrowers=500):
    print(f"\n=== Scenario {name}: mode={mode} agents={num_agents} "
          f"provider={provider.name} answer_rate~{answer_rate_hint} talk_time~{avg_talk_time}s ===")

    agent_store = AgentStore([f"agent_{i}" for i in range(num_agents)])
    call_store = CallStore()
    safety = SafetyController()

    metrics = {"initiated": 0, "connected": 0, "completed": 0, "failed": 0, "abandoned": 0}

    def on_event(call, status):
        if status == "ANSWERED":
            pacing.record_outcome(True) if mode == "predictive" else None
        if status == "COMPLETED":
            metrics["completed"] += 1
            safety.record_completed()
        if status == "FAILED":
            metrics["failed"] += 1
            if mode == "predictive":
                pacing.record_outcome(False)

    allocator = CallAllocator(agent_store, call_store, provider, on_call_event=on_event)

    if mode == "progressive":
        pacing = ProgressivePacingEngine()
    else:
        pacing = PredictivePacingEngine()
        pacing.default_answer_rate = answer_rate_hint
        pacing.default_talk_time = avg_talk_time

    borrower_queue = make_borrowers(num_borrowers)
    worker = DialerWorker("W1", agent_store, call_store, allocator, pacing, safety,
                           borrower_queue, log=print)

    for t in range(ticks):
        decision = worker.tick(realized_answer_rate=(pacing.answer_rate()
                                if mode == "predictive" else None))
        metrics["initiated"] += decision.approved
        worker.reap_stale_calls(stale_after_seconds=3.0)
        time.sleep(tick_sleep)

    time.sleep(1.5)  # let in-flight calls settle
    print(f"--- {name} final metrics: {metrics} | agents_available={agent_store.available_count()}/{num_agents}")
    return metrics


def run_agent_dropout_demo():
    print("\n=== Failure case 3: agent availability suddenly drops ===")
    agent_store = AgentStore([f"agent_{i}" for i in range(100)])
    call_store = CallStore()
    provider = ProviderA(answer_rate=0.4)
    safety = SafetyController()
    pacing = PredictivePacingEngine()
    allocator = CallAllocator(agent_store, call_store, provider)
    worker = DialerWorker("W1", agent_store, call_store, allocator, pacing, safety,
                           make_borrowers(300), log=print)

    print(f"available before drop: {agent_store.available_count()}")
    decision = worker.tick()
    print(f"tick before drop -> approved {decision.approved}")

    dropped = agent_store.list_available()[:40]
    for aid in dropped:
        agent_store.force_offline(aid)
    print(f"40 agents forced OFFLINE. available now: {agent_store.available_count()}")

    decision = worker.tick()
    print(f"very next tick reacts immediately -> requested {decision.requested}, "
          f"approved {decision.approved} (bounded by live available_agents, no lag)")


def run_duplicate_and_out_of_order_demo():
    print("\n=== Failure case 4 & 5: duplicate + out-of-order provider events ===")
    call_store = CallStore()
    from .models import Call
    call = Call(call_id="demo_call", borrower_id="b1")
    call_store.create(call)
    call_store.transition("demo_call", CallState.RESERVED)
    call_store.transition("demo_call", CallState.INITIATED)

    print("Sending: ANSWERED, ANSWERED, ANSWERED, COMPLETED (dup ANSWERED x3)")
    call_store.apply_provider_event("demo_call", "e1", CallState.ANSWERED)
    call_store.apply_provider_event("demo_call", "e1", CallState.ANSWERED)  # exact dup event_id
    call_store.apply_provider_event("demo_call", "e2", CallState.ANSWERED)  # same status, new id -> stale rank, discarded
    call_store.apply_provider_event("demo_call", "e3", CallState.COMPLETED)
    c = call_store.get("demo_call")
    print(f"-> final state: {c.state.value}, history: {c.history}")
    assert c.state == CallState.COMPLETED

    call2 = Call(call_id="demo_call_2", borrower_id="b2")
    call_store.create(call2)
    call_store.transition("demo_call_2", CallState.RESERVED)
    call_store.transition("demo_call_2", CallState.INITIATED)
    print("\nSending: COMPLETED, then late ANSWERED, then late RINGING")
    call_store.apply_provider_event("demo_call_2", "f1", CallState.COMPLETED)
    call_store.apply_provider_event("demo_call_2", "f2", CallState.ANSWERED)  # arrives late, terminal already set
    call_store.apply_provider_event("demo_call_2", "f3", CallState.RINGING)
    c2 = call_store.get("demo_call_2")
    print(f"-> final state: {c2.state.value} (both stragglers correctly ignored)")
    assert c2.state == CallState.COMPLETED


def run_concurrent_reservation_demo():
    print("\n=== Concurrency: two workers race for the same agent ===")
    agent_store = AgentStore(["agent_0"])
    call_store = CallStore()
    results = []

    def try_reserve(worker_id):
        call = new_id("call")
        try:
            agent_store.reserve_agent("agent_0", call)
            results.append((worker_id, "WON"))
        except ConcurrencyConflict:
            results.append((worker_id, "LOST"))

    threads = [threading.Thread(target=try_reserve, args=(f"worker_{i}",)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    wins = [r for r in results if r[1] == "WON"]
    print(f"20 workers raced for 1 agent -> winners: {wins}")
    assert len(wins) == 1, "SAFETY VIOLATION: more than one worker reserved the same agent!"
    print("Exactly one winner. No double booking.")


def run_worker_crash_demo():
    print("\n=== Failure case 1: worker crash after reserve, before provider replies ===")
    agent_store = AgentStore(["agent_0"])
    call_store = CallStore()
    call = call_store.create(__import__("smartdialer.models", fromlist=["Call"]).Call(
        call_id="crash_call", borrower_id="b1", agent_id="agent_0"))
    agent_store.reserve_agent("agent_0", "crash_call")
    call_store.transition("crash_call", CallState.RESERVED)
    call_store.transition("crash_call", CallState.INITIATED)
    print("Simulated crash: worker died right after INITIATED. "
          "Call and agent sit stuck.")

    # Backdate the call's updated_at so the reaper treats it as stale.
    stuck = call_store.get("crash_call")
    stuck.updated_at -= 10

    safety = SafetyController()
    pacing = ProgressivePacingEngine()
    allocator = CallAllocator(agent_store, call_store, ProviderA())
    worker = DialerWorker("Reaper", agent_store, call_store, allocator, pacing, safety, [], log=print)
    worker.reap_stale_calls(stale_after_seconds=3.0)

    print(f"After reap: call={call_store.get('crash_call').state.value}, "
          f"agent={agent_store.get('agent_0').state.value}")


def run_provider_outage_demo():
    print("\n=== Failure case 2: provider outage mid-campaign ===")
    agent_store = AgentStore([f"agent_{i}" for i in range(20)])
    call_store = CallStore()
    provider = ProviderA(answer_rate=0.4)
    safety = SafetyController()
    pacing = PredictivePacingEngine()
    allocator = CallAllocator(agent_store, call_store, provider)
    worker = DialerWorker("W1", agent_store, call_store, allocator, pacing, safety,
                           make_borrowers(200), log=print)

    d1 = worker.tick()
    print(f"healthy provider -> approved {d1.approved}")

    provider.set_outage(True)
    print("provider now unhealthy (health() drops)")
    d2 = worker.tick()
    print(f"during outage -> requested {d2.requested}, approved {d2.approved}, "
          f"forced_progressive={d2.forced_progressive}")

    provider.set_outage(False)


if __name__ == "__main__":
    random.seed(7)

    run_concurrent_reservation_demo()
    run_duplicate_and_out_of_order_demo()
    run_worker_crash_demo()
    run_provider_outage_demo()
    run_agent_dropout_demo()

    # Scenario matrix from the assignment (scaled down for a quick demo run)
    run_scenario("A", num_agents=15, provider=ProviderA(answer_rate=0.20), mode="predictive",
                 answer_rate_hint=0.20, avg_talk_time=120, ticks=8)
    run_scenario("B", num_agents=15, provider=ProviderA(answer_rate=0.50), mode="predictive",
                 answer_rate_hint=0.50, avg_talk_time=90, ticks=8)
    run_scenario("C", num_agents=15, provider=ProviderB(answer_rate=0.70), mode="predictive",
                 answer_rate_hint=0.70, avg_talk_time=180, ticks=8)
    run_scenario("Progressive-baseline", num_agents=15, provider=ProviderB(), mode="progressive",
                 answer_rate_hint=0.35, avg_talk_time=90, ticks=8)

    print("\nAll demos complete.")
