"""
Core domain models: Agent and Call, with explicit state machines.

Design principle: a "state machine" here isn't just an Enum — it's the Enum
PLUS a transition table that rejects illegal moves. That table is what lets
us survive duplicate / out-of-order provider events later (call_store.py).
"""

from __future__ import annotations
import enum
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional


# --------------------------------------------------------------------------
# Agent
# --------------------------------------------------------------------------

class AgentState(enum.Enum):
    OFFLINE = "OFFLINE"
    AVAILABLE = "AVAILABLE"
    RESERVED = "RESERVED"
    DIALING = "DIALING"
    CONNECTED = "CONNECTED"
    WRAP_UP = "WRAP_UP"
    PAUSED = "PAUSED"


# Legal transitions. Anything not listed here is rejected.
AGENT_TRANSITIONS = {
    AgentState.OFFLINE:   {AgentState.AVAILABLE},
    AgentState.AVAILABLE: {AgentState.RESERVED, AgentState.PAUSED, AgentState.OFFLINE},
    AgentState.RESERVED:  {AgentState.DIALING, AgentState.AVAILABLE, AgentState.OFFLINE},
    AgentState.DIALING:   {AgentState.CONNECTED, AgentState.AVAILABLE, AgentState.OFFLINE},
    AgentState.CONNECTED: {AgentState.WRAP_UP, AgentState.OFFLINE},
    AgentState.WRAP_UP:   {AgentState.AVAILABLE, AgentState.OFFLINE, AgentState.PAUSED},
    AgentState.PAUSED:    {AgentState.AVAILABLE, AgentState.OFFLINE},
}


@dataclass
class Agent:
    agent_id: str
    state: AgentState = AgentState.AVAILABLE
    version: int = 0                     # optimistic-concurrency token
    reserved_by_call: Optional[str] = None
    last_updated: float = field(default_factory=time.time)

    def can_transition(self, new_state: AgentState) -> bool:
        return new_state in AGENT_TRANSITIONS.get(self.state, set())


# --------------------------------------------------------------------------
# Call
# --------------------------------------------------------------------------

class CallState(enum.Enum):
    QUEUED = "QUEUED"
    RESERVED = "RESERVED"
    INITIATED = "INITIATED"
    RINGING = "RINGING"
    ANSWERED = "ANSWERED"
    CONNECTED = "CONNECTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


# A partial order / "rank" for call states lets us decide, when two events
# arrive out of order, which one actually represents forward progress.
# (see call_store.apply_provider_event)
CALL_STATE_RANK = {
    CallState.QUEUED: 0,
    CallState.RESERVED: 1,
    CallState.INITIATED: 2,
    CallState.RINGING: 3,
    CallState.ANSWERED: 4,
    CallState.CONNECTED: 5,
}

# Terminal states are "greater" than everything mid-flight, but among
# themselves we just keep the first one that arrives (idempotent).
TERMINAL_STATES = {CallState.COMPLETED, CallState.FAILED, CallState.CANCELLED}

CALL_TRANSITIONS = {
    CallState.QUEUED:     {CallState.RESERVED, CallState.CANCELLED},
    CallState.RESERVED:   {CallState.INITIATED, CallState.CANCELLED, CallState.FAILED},
    # ANSWERED is allowed directly from INITIATED too: some providers skip
    # (or drop) the RINGING event for fast-connecting lines. Rejecting that
    # would strand the call at INITIATED forever, which is worse than
    # accepting a slightly "skipped" state.
    CallState.INITIATED:  {CallState.RINGING, CallState.ANSWERED, CallState.FAILED, CallState.CANCELLED},
    CallState.RINGING:    {CallState.ANSWERED, CallState.FAILED, CallState.CANCELLED},
    CallState.ANSWERED:   {CallState.CONNECTED, CallState.FAILED, CallState.COMPLETED},
    CallState.CONNECTED:  {CallState.COMPLETED, CallState.FAILED},
    CallState.COMPLETED:  set(),   # terminal
    CallState.FAILED:     set(),   # terminal
    CallState.CANCELLED:  set(),   # terminal
}


@dataclass
class Call:
    call_id: str
    borrower_id: str
    agent_id: Optional[str] = None
    state: CallState = CallState.QUEUED
    version: int = 0
    provider_name: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    seen_event_ids: set = field(default_factory=set)   # for dedup
    history: list = field(default_factory=list)         # audit trail

    def can_transition(self, new_state: CallState) -> bool:
        return new_state in CALL_TRANSITIONS.get(self.state, set())


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:10]}"
