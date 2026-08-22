"""
Progressive Mode: one available agent -> at most one outbound call request.

This is deliberately dumb. It asks the Safety Controller for exactly as
many calls as there are currently free agents, never more. It's the
baseline every other mode is measured against, and it's also what the
Safety Controller falls back to when it doesn't trust the predictive
engine.
"""

from __future__ import annotations


class ProgressivePacingEngine:
    name = "progressive"

    def next_request(self, available_agents: int, calls_in_flight: int, **kwargs) -> int:
        return max(0, available_agents)
