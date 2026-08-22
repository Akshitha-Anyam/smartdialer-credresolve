"""
Safety Controller.

    Campaign > Pacing Engine (Progressive/Predictive) > SAFETY CONTROLLER
    > Call Allocator > Telecom Provider

The pacing engine only ever *requests* N calls. It has no reference to the
call allocator or the provider, so it structurally CANNOT place a call or
bypass this controller -- there's no method to call. Enforcement is by
object graph, not by convention.

The controller applies hard, non-negotiable limits:
  1. Never request more calls than there are AVAILABLE agents right now
     (agents_in_flight already reserved/dialing/connected are subtracted).
  2. Never exceed a configurable max "lines in flight per agent" ratio
     (predictive mode is allowed to start slightly ahead of agent supply,
     e.g. ratio 1.3, to cover expected abandonment -- but never unbounded).
  3. If the provider is unhealthy (health() below threshold) or the
     realized answer rate has drifted far from what the pacing engine
     assumed, force a fallback to progressive-equivalent behavior
     (approve at most 1 call per free agent) regardless of what the
     pacing engine asked for.
  4. Track abandoned-call rate (answered but no agent available in time)
     and clamp harder if it rises -- this is the actual compliance risk.
"""

from __future__ import annotations
from dataclasses import dataclass, field
from typing import List


@dataclass
class SafetyDecision:
    requested: int
    approved: int
    reason: str
    forced_progressive: bool = False


@dataclass
class SafetyController:
    max_lines_per_agent_ratio: float = 1.3   # predictive can lead available agents by this much
    provider_health_floor: float = 0.5
    max_abandon_rate: float = 0.03           # 3% hard compliance ceiling
    drift_tolerance: float = 0.25            # predicted vs realized answer-rate drift allowed

    recent_abandon_events: int = 0
    recent_completed_calls: int = 0

    def record_abandon(self):
        self.recent_abandon_events += 1

    def record_completed(self):
        self.recent_completed_calls += 1

    def abandon_rate(self) -> float:
        total = self.recent_completed_calls + self.recent_abandon_events
        return (self.recent_abandon_events / total) if total else 0.0

    def evaluate(self, requested: int, available_agents: int, calls_in_flight: int,
                 provider_health: float, predicted_answer_rate: float,
                 realized_answer_rate: float) -> SafetyDecision:

        if requested <= 0:
            return SafetyDecision(requested, 0, "nothing requested")

        # Rule 1: absolute agent-capacity ceiling. This alone guarantees
        # progressive mode's invariant ("never more agent-bound calls than
        # available agents") holds even if pacing math is wrong.
        hard_cap = max(0, available_agents)

        forced_progressive = False
        reason_bits = []

        # Rule 3a: provider unhealthy -> collapse to progressive (<=1:1)
        if provider_health < self.provider_health_floor:
            hard_cap = min(hard_cap, available_agents)
            forced_progressive = True
            reason_bits.append(f"provider health {provider_health:.2f} < floor")

        # Rule 3b: predicted answer rate has drifted from reality -> distrust pacing engine
        if realized_answer_rate is not None:
            drift = abs(predicted_answer_rate - realized_answer_rate)
            if drift > self.drift_tolerance:
                forced_progressive = True
                reason_bits.append(
                    f"answer-rate drift {drift:.2f} > tolerance ({predicted_answer_rate:.2f} "
                    f"predicted vs {realized_answer_rate:.2f} realized)"
                )

        # Rule 4: abandonment already too high -> clamp hard, don't just warn
        if self.abandon_rate() > self.max_abandon_rate:
            forced_progressive = True
            hard_cap = min(hard_cap, max(0, available_agents - calls_in_flight))
            reason_bits.append(f"abandon rate {self.abandon_rate():.2%} over ceiling")

        if forced_progressive:
            approved = min(requested, hard_cap, available_agents)
            reason_bits.insert(0, "forced fallback to progressive-equivalent pacing")
        else:
            # Rule 2: predictive lead is allowed, but capped by ratio AND
            # by the hard agent-capacity ceiling above.
            lead_cap = int(available_agents * self.max_lines_per_agent_ratio) - calls_in_flight
            approved = max(0, min(requested, hard_cap, max(0, lead_cap)))
            reason_bits.append(f"within limits (agents={available_agents}, in_flight={calls_in_flight})")

        return SafetyDecision(
            requested=requested,
            approved=approved,
            reason="; ".join(reason_bits),
            forced_progressive=forced_progressive,
        )
