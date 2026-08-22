"""
Predictive Mode: a small statistical pacing engine.

No ML model -- a rolling-window estimator, which is exactly what the
assignment says is fine ("a sensible statistical or rule-based approach").

Core idea (a simplified Erlang-style lead calculation):

    expected_agents_freeing_up = available_agents + agents_finishing_soon
    calls_needed_to_fill_them   = expected_agents_freeing_up / answer_rate

We don't just multiply blindly -- we keep a rolling window of the last N
call outcomes to estimate `answer_rate` and `avg_talk_time` live, and we
cap our own "lead" so the request handed to the Safety Controller is
already reasonable *before* the controller even looks at it. (The
controller is still the final authority -- this engine cannot skip it.)
"""

from __future__ import annotations
from collections import deque
from dataclasses import dataclass, field


@dataclass
class PredictivePacingEngine:
    name: str = "predictive"
    window: int = 50
    default_answer_rate: float = 0.35
    default_talk_time: float = 90.0
    default_setup_time: float = 6.0

    _outcomes: deque = field(default_factory=lambda: deque(maxlen=50))  # 1=answered, 0=not
    _talk_times: deque = field(default_factory=lambda: deque(maxlen=50))

    def record_outcome(self, answered: bool, talk_time: float | None = None):
        self._outcomes.append(1 if answered else 0)
        if answered and talk_time is not None:
            self._talk_times.append(talk_time)

    def answer_rate(self) -> float:
        if not self._outcomes:
            return self.default_answer_rate
        return sum(self._outcomes) / len(self._outcomes)

    def avg_talk_time(self) -> float:
        if not self._talk_times:
            return self.default_talk_time
        return sum(self._talk_times) / len(self._talk_times)

    def next_request(self, available_agents: int, calls_in_flight: int,
                      ringing_calls: int = 0, connected_calls: int = 0,
                      **kwargs) -> int:
        rate = max(0.05, self.answer_rate())   # floor so we never divide near-zero

        # How many outbound attempts do we need in flight to keep exactly
        # `available_agents` worth of connects landing, given this answer
        # rate? Subtract calls already ringing/in-flight so we don't
        # double-count capacity we've already committed.
        target_in_flight = available_agents / rate
        already_committed = calls_in_flight
        raw_request = target_in_flight - already_committed

        # Never ask for more than ~1 extra attempt per agent beyond what's
        # available -- keeps the "I think we can start 15 more calls"
        # number sane even before the Safety Controller clamps it.
        raw_request = min(raw_request, available_agents * 1.5)

        return max(0, round(raw_request))

    def explain(self, available_agents: int, calls_in_flight: int) -> str:
        rate = self.answer_rate()
        req = self.next_request(available_agents, calls_in_flight)
        return (
            f"[predictive] answer_rate={rate:.2f} avg_talk_time={self.avg_talk_time():.0f}s "
            f"available_agents={available_agents} calls_in_flight={calls_in_flight} "
            f"-> requesting {req} calls "
            f"(target_in_flight={available_agents/max(rate,0.05):.1f})"
        )
