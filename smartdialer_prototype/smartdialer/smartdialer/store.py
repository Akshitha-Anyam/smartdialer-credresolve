"""
In-memory "database" for Agents and Calls.

WHY A SINGLE-PROCESS LOCK-BASED STORE (and not Redis/Postgres) FOR THIS
PROTOTYPE:
  The assignment explicitly asks us not to reach for infrastructure just
  because it sounds impressive. The *correctness problem* underneath
  "don't double-book an agent" is a compare-and-swap on a row. That's true
  whether the row lives in memory, in Postgres (SELECT ... FOR UPDATE /
  UPDATE ... WHERE version = ?), or in Redis (WATCH/MULTI, or a Lua script).
  So we implement it here as an atomic CAS guarded by a per-key lock, and
  ARCHITECTURE.md explains exactly how this maps onto Postgres row locking
  once you have multiple real processes instead of threads.

CONCURRENCY SAFETY - "two workers reserve the same agent at once":
  Each Agent record has its own threading.Lock. reserve_agent() acquires
  that lock, re-checks the state (AVAILABLE) and version, and only then
  flips it to RESERVED and bumps the version. If a second worker races in,
  it either blocks on the lock and then sees state != AVAILABLE (fails
  cleanly), or -- in the distributed/multi-process version -- its
  UPDATE ... WHERE version = X matches zero rows and it fails cleanly.
  Either way: exactly one winner, deterministically, no double booking.
"""

from __future__ import annotations
import threading
import time
from typing import Dict, List, Optional

from .models import (
    Agent, AgentState, Call, CallState, CALL_STATE_RANK, TERMINAL_STATES,
)


class ConcurrencyConflict(Exception):
    """Raised when a compare-and-swap fails: someone else won the race."""


class AgentStore:
    def __init__(self, agent_ids: List[str]):
        self._agents: Dict[str, Agent] = {aid: Agent(agent_id=aid) for aid in agent_ids}
        self._locks: Dict[str, threading.Lock] = {aid: threading.Lock() for aid in agent_ids}
        self._table_lock = threading.Lock()  # guards dict membership only

    def available_count(self) -> int:
        return sum(1 for a in self._agents.values() if a.state == AgentState.AVAILABLE)

    def get(self, agent_id: str) -> Optional[Agent]:
        return self._agents.get(agent_id)

    def list_available(self) -> List[str]:
        return [aid for aid, a in self._agents.items() if a.state == AgentState.AVAILABLE]

    def reserve_agent(self, agent_id: str, call_id: str) -> Agent:
        """Atomic: AVAILABLE -> RESERVED. Raises ConcurrencyConflict on loss."""
        lock = self._locks[agent_id]
        with lock:
            agent = self._agents[agent_id]
            if agent.state != AgentState.AVAILABLE:
                raise ConcurrencyConflict(
                    f"agent {agent_id} not AVAILABLE (is {agent.state.value})"
                )
            agent.state = AgentState.RESERVED
            agent.reserved_by_call = call_id
            agent.version += 1
            return agent

    def transition_agent(self, agent_id: str, new_state: AgentState) -> Agent:
        lock = self._locks[agent_id]
        with lock:
            agent = self._agents[agent_id]
            if not agent.can_transition(new_state):
                raise ConcurrencyConflict(
                    f"illegal agent transition {agent.state.value} -> {new_state.value}"
                )
            agent.state = new_state
            if new_state == AgentState.AVAILABLE:
                agent.reserved_by_call = None
            agent.version += 1
            return agent

    def force_offline(self, agent_id: str) -> None:
        """Used to simulate agents suddenly disappearing (logout / crash)."""
        lock = self._locks[agent_id]
        with lock:
            agent = self._agents[agent_id]
            agent.state = AgentState.OFFLINE
            agent.reserved_by_call = None
            agent.version += 1

    def release_to_available(self, agent_id: str) -> None:
        """Safe release used by cleanup/reaper when a call dies mid-flight."""
        lock = self._locks[agent_id]
        with lock:
            agent = self._agents[agent_id]
            if agent.state in (AgentState.RESERVED, AgentState.DIALING, AgentState.WRAP_UP):
                agent.state = AgentState.AVAILABLE
                agent.reserved_by_call = None
                agent.version += 1


class CallStore:
    def __init__(self):
        self._calls: Dict[str, Call] = {}
        self._locks: Dict[str, threading.Lock] = {}
        self._table_lock = threading.Lock()

    def create(self, call: Call) -> Call:
        with self._table_lock:
            self._calls[call.call_id] = call
            self._locks[call.call_id] = threading.Lock()
        return call

    def get(self, call_id: str) -> Optional[Call]:
        return self._calls.get(call_id)

    def all(self) -> List[Call]:
        return list(self._calls.values())

    def transition(self, call_id: str, new_state: CallState) -> Call:
        lock = self._locks[call_id]
        with lock:
            call = self._calls[call_id]
            if not call.can_transition(new_state):
                raise ConcurrencyConflict(
                    f"illegal call transition {call.state.value} -> {new_state.value}"
                )
            call.history.append((call.state.value, new_state.value))
            call.state = new_state
            call.version += 1
            call.updated_at = time.time()
            return call

    def apply_provider_event(self, call_id: str, event_id: str, new_state: CallState) -> Call:
        """
        The one function that has to survive a hostile telecom provider:
        duplicate events, out-of-order events, and events arriving after
        the worker that started the call has crashed (this function doesn't
        care who calls it -- a reaper/reconciler can call it too).

        Rules:
          1. Duplicate event_id -> no-op, return current state.
          2. Terminal state already reached -> ignore further events
             (first terminal state wins; we don't resurrect a COMPLETED
             call because a stray RINGING shows up late).
          3. Otherwise, only apply if new_state represents forward
             progress (higher CALL_STATE_RANK) OR is itself terminal.
             A late "RINGING" arriving after we already recorded
             "ANSWERED" is discarded, not applied.
        """
        lock = self._locks[call_id]
        with lock:
            call = self._calls[call_id]

            if event_id in call.seen_event_ids:
                return call  # duplicate, ignore

            call.seen_event_ids.add(event_id)

            if call.state in TERMINAL_STATES:
                return call  # already final, ignore stragglers

            if new_state in TERMINAL_STATES:
                call.history.append((call.state.value, new_state.value))
                call.state = new_state
                call.version += 1
                call.updated_at = time.time()
                return call

            current_rank = CALL_STATE_RANK.get(call.state, -1)
            incoming_rank = CALL_STATE_RANK.get(new_state, -1)
            if incoming_rank <= current_rank:
                return call  # out-of-order / stale, discard

            if not call.can_transition(new_state):
                return call  # not a legal hop from here, discard rather than crash

            call.history.append((call.state.value, new_state.value))
            call.state = new_state
            call.version += 1
            call.updated_at = time.time()
            return call
