"""
Call Allocator: the only component that (a) picks which agent/borrower to
pair and (b) actually calls the provider. Pacing engines never touch this
directly, and the Safety Controller only returns a number -- it doesn't
allocate agents either. That separation is what makes "the predictive
algorithm should not have a way to switch the safety mechanism off" true
structurally, not just by convention.
"""

from __future__ import annotations
import time
from typing import List, Optional

from .models import Agent, AgentState, Call, CallState, new_id
from .store import AgentStore, CallStore, ConcurrencyConflict
from .providers import TelecomProvider, ProviderEvent


class CallAllocator:
    def __init__(self, agent_store: AgentStore, call_store: CallStore,
                 provider: TelecomProvider, on_call_event=None):
        self.agent_store = agent_store
        self.call_store = call_store
        self.provider = provider
        self.on_call_event = on_call_event  # callback(call, event_status) for metrics

    def allocate(self, approved_count: int, borrower_queue: List[str]) -> List[Call]:
        """
        Picks up to `approved_count` (agent, borrower) pairs and starts
        calls. This is where "which borrower / which agent / when reserved"
        is decided, and where "agent disappears during call setup" is
        handled (reservation itself is the guard: reserve_agent() is
        atomic, so a vanished agent simply fails to reserve or gets pulled
        OFFLINE and we skip it -- see reap_stale_calls in worker.py for the
        crash-recovery path).
        """
        started: List[Call] = []
        candidates = self.agent_store.list_available()

        for agent_id in candidates:
            if len(started) >= approved_count:
                break
            if not borrower_queue:
                break
            borrower_id = borrower_queue.pop(0)

            call = Call(call_id=new_id("call"), borrower_id=borrower_id)
            self.call_store.create(call)

            try:
                self.agent_store.reserve_agent(agent_id, call.call_id)
            except ConcurrencyConflict:
                # Someone else grabbed this agent between list_available()
                # and reserve_agent(). Not an error -- just skip and the
                # borrower goes back to the front of the queue.
                borrower_queue.insert(0, borrower_id)
                self.call_store.transition(call.call_id, CallState.CANCELLED)
                continue

            call.agent_id = agent_id
            call.provider_name = self.provider.name
            self.call_store.transition(call.call_id, CallState.RESERVED)
            self.agent_store.transition_agent(agent_id, AgentState.DIALING)
            self.call_store.transition(call.call_id, CallState.INITIATED)

            self._place_call(call, borrower_id)
            started.append(call)

        return started

    def _place_call(self, call: Call, borrower_id: str):
        def handle_event(ev: ProviderEvent):
            self._on_provider_event(call.call_id, ev)

        self.provider.place_call(call.call_id, borrower_id, handle_event)

    def _on_provider_event(self, call_id: str, ev: ProviderEvent):
        status_map = {
            "RINGING": CallState.RINGING,
            "ANSWERED": CallState.ANSWERED,
            "COMPLETED": CallState.COMPLETED,
            "FAILED": CallState.FAILED,
        }
        new_state = status_map.get(ev.status)
        if new_state is None:
            return

        call = self.call_store.apply_provider_event(call_id, ev.event_id, new_state)
        agent_id = call.agent_id

        # Drive the agent's lifecycle off the call's *actual* resulting
        # state (not off the raw event), so duplicate/out-of-order events
        # that got discarded by apply_provider_event don't also corrupt
        # the agent state machine.
        if agent_id is None:
            return

        if call.state == CallState.ANSWERED:
            try:
                self.agent_store.transition_agent(agent_id, AgentState.CONNECTED)
            except ConcurrencyConflict:
                pass
        elif call.state in (CallState.COMPLETED, CallState.FAILED, CallState.CANCELLED):
            try:
                current = self.agent_store.get(agent_id)
                if current and current.state in (AgentState.CONNECTED,):
                    self.agent_store.transition_agent(agent_id, AgentState.WRAP_UP)
                    self.agent_store.transition_agent(agent_id, AgentState.AVAILABLE)
                elif current and current.state in (AgentState.DIALING, AgentState.RESERVED):
                    self.agent_store.transition_agent(agent_id, AgentState.AVAILABLE)
            except ConcurrencyConflict:
                pass

        if self.on_call_event:
            self.on_call_event(call, ev.status)
