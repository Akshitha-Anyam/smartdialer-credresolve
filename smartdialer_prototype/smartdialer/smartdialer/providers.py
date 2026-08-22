"""
Telecom provider abstraction.

The dialer never talks to a "provider" directly -- only to this interface.
That's what makes it possible to swap Provider A <-> Provider B (or a real
Plivo/Twilio adapter later) without touching pacing, safety, or allocation
logic at all.
"""

from __future__ import annotations
import random
import time
import uuid
from dataclasses import dataclass
from typing import Callable, List


@dataclass
class ProviderEvent:
    event_id: str
    call_id: str
    status: str          # "RINGING" | "ANSWERED" | "COMPLETED" | "FAILED"
    ts: float


class TelecomProvider:
    """Interface every mock/real provider must implement."""

    name = "base"

    def place_call(self, call_id: str, borrower_number: str,
                    on_event: Callable[[ProviderEvent], None]) -> None:
        raise NotImplementedError

    def health(self) -> float:
        """Rough 0..1 health score used by the predictive engine / safety controller."""
        raise NotImplementedError


class ProviderA(TelecomProvider):
    """Fast, reliable, low failure rate, well-behaved event ordering."""

    name = "ProviderA"

    def __init__(self, answer_rate: float = 0.4, failure_rate: float = 0.03):
        self.answer_rate = answer_rate
        self.failure_rate = failure_rate
        self._outage = False

    def set_outage(self, on: bool) -> None:
        self._outage = on

    def health(self) -> float:
        return 0.05 if self._outage else 0.98

    def place_call(self, call_id, borrower_number, on_event):
        def run():
            if self._outage or random.random() < self.failure_rate:
                time.sleep(random.uniform(0.05, 0.15))
                on_event(ProviderEvent(uuid.uuid4().hex, call_id, "FAILED", time.time()))
                return
            time.sleep(random.uniform(0.05, 0.2))
            on_event(ProviderEvent(uuid.uuid4().hex, call_id, "RINGING", time.time()))
            time.sleep(random.uniform(0.3, 0.8))
            if random.random() < self.answer_rate:
                on_event(ProviderEvent(uuid.uuid4().hex, call_id, "ANSWERED", time.time()))
                time.sleep(random.uniform(0.5, 1.5))  # talk time (scaled down for sim)
                on_event(ProviderEvent(uuid.uuid4().hex, call_id, "COMPLETED", time.time()))
            else:
                on_event(ProviderEvent(uuid.uuid4().hex, call_id, "FAILED", time.time()))
        _spawn(run)


class ProviderB(TelecomProvider):
    """Slower, occasional timeouts, duplicate events, out-of-order events."""

    name = "ProviderB"

    def __init__(self, answer_rate: float = 0.35, failure_rate: float = 0.12,
                 timeout_rate: float = 0.08):
        self.answer_rate = answer_rate
        self.failure_rate = failure_rate
        self.timeout_rate = timeout_rate
        self._outage = False

    def set_outage(self, on: bool) -> None:
        self._outage = on

    def health(self) -> float:
        return 0.02 if self._outage else 0.75

    def place_call(self, call_id, borrower_number, on_event):
        def emit(status, delay_range=(0.02, 0.1)):
            time.sleep(random.uniform(*delay_range))
            on_event(ProviderEvent(uuid.uuid4().hex, call_id, status, time.time()))

        def run():
            if self._outage or random.random() < self.timeout_rate:
                time.sleep(random.uniform(1.0, 2.0))  # simulate hang before timing out
                on_event(ProviderEvent(uuid.uuid4().hex, call_id, "FAILED", time.time()))
                return
            if random.random() < self.failure_rate:
                emit("FAILED", (0.1, 0.4))
                return

            time.sleep(random.uniform(0.2, 0.6))
            events = ["RINGING"]
            answered = random.random() < self.answer_rate
            if answered:
                events += ["ANSWERED", "COMPLETED"]
            else:
                events += ["FAILED"]

            # Misbehave: duplicate an event, and sometimes shuffle order.
            if random.random() < 0.25:
                events.insert(1, events[0])       # duplicate first event
            if random.random() < 0.15 and len(events) > 2:
                events[0], events[1] = events[1], events[0]  # out of order

            for ev in events:
                time.sleep(random.uniform(0.1, 0.4))
                on_event(ProviderEvent(uuid.uuid4().hex, call_id, ev, time.time()))

        _spawn(run)


def _spawn(fn):
    import threading
    t = threading.Thread(target=fn, daemon=True)
    t.start()
