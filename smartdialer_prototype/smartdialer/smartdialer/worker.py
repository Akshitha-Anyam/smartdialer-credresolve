"""
DialerWorker: runs the pipeline

    Campaign -> Pacing Engine -> Safety Controller -> Call Allocator -> Provider

Multiple DialerWorker instances can run concurrently against the SAME
AgentStore/CallStore/borrower queue (that's the point -- see
simulator.run_multi_worker_demo). Safety of that is entirely delegated to
the stores' atomic operations; the worker itself holds no cross-call state
that needs coordinating.

Crash recovery ("worker crashes right after reserving"):
  A reserved-but-never-progressed call/agent pair is detected by
  `reap_stale_calls`: any call sitting in RESERVED/INITIATED longer than
  `stale_after_seconds` with no provider event is assumed abandoned by a
  dead worker, is marked FAILED, and its agent is released back to
  AVAILABLE. This is intentionally a *separate, idempotent* pass (a
  "reconciler") rather than logic baked into the happy path, because it
  has to be safe to run from any worker, at any time, including after a
  restart -- there's no in-memory "worker who owns this call" to ask.
"""

from __future__ import annotations
import time
from typing import List

from .models import CallState, AgentState
from .store import AgentStore, CallStore
from .call_allocator import CallAllocator
from .safety_controller import SafetyController


class DialerWorker:
    def __init__(self, name: str, agent_store: AgentStore, call_store: CallStore,
                 allocator: CallAllocator, pacing_engine, safety: SafetyController,
                 borrower_queue: List[str], log=None):
        self.name = name
        self.agent_store = agent_store
        self.call_store = call_store
        self.allocator = allocator
        self.pacing_engine = pacing_engine
        self.safety = safety
        self.borrower_queue = borrower_queue
        self.log = log or (lambda *a: None)

    def calls_in_flight(self) -> int:
        active = {CallState.RESERVED, CallState.INITIATED, CallState.RINGING,
                  CallState.ANSWERED, CallState.CONNECTED}
        return sum(1 for c in self.call_store.all() if c.state in active)

    def tick(self, predicted_answer_rate: float = None, realized_answer_rate: float = None):
        available = self.agent_store.available_count()
        in_flight = self.calls_in_flight()

        requested = self.pacing_engine.next_request(
            available_agents=available, calls_in_flight=in_flight,
        )

        pred_rate = predicted_answer_rate
        if pred_rate is None:
            pred_rate = getattr(self.pacing_engine, "answer_rate", lambda: 0.35)()
            if callable(getattr(self.pacing_engine, "answer_rate", None)):
                pred_rate = self.pacing_engine.answer_rate()

        decision = self.safety.evaluate(
            requested=requested,
            available_agents=available,
            calls_in_flight=in_flight,
            provider_health=self.allocator.provider.health(),
            predicted_answer_rate=pred_rate if isinstance(pred_rate, float) else 0.35,
            realized_answer_rate=realized_answer_rate,
        )

        self.log(f"[{self.name}] requested={decision.requested} approved={decision.approved} "
                  f"reason={decision.reason}")

        if decision.approved > 0:
            self.allocator.allocate(decision.approved, self.borrower_queue)

        return decision

    def reap_stale_calls(self, stale_after_seconds: float = 5.0):
        now = time.time()
        for call in self.call_store.all():
            if call.state in (CallState.RESERVED, CallState.INITIATED):
                if now - call.updated_at > stale_after_seconds:
                    self.log(f"[{self.name}] reaping stale call {call.call_id} "
                              f"(stuck in {call.state.value})")
                    try:
                        self.call_store.transition(call.call_id, CallState.FAILED)
                    except Exception:
                        pass
                    if call.agent_id:
                        self.agent_store.release_to_available(call.agent_id)
