"""
Basic load test: not a real 10k-call/sec load generator (not needed per the
assignment), but enough to show throughput and reservation-conflict rate as
worker/agent counts scale, which is the evidence behind the "what breaks
first" answer in ARCHITECTURE.md.

Run: python -m tests.load_test
"""
import time
import threading
from smartdialer.store import AgentStore, CallStore, ConcurrencyConflict
from smartdialer.models import new_id


def load_test(num_agents: int, num_workers: int, attempts_per_worker: int):
    store = AgentStore([f"a{i}" for i in range(num_agents)])
    won = 0
    lost = 0
    lock = threading.Lock()

    def worker_fn():
        nonlocal won, lost
        for _ in range(attempts_per_worker):
            agent_id = f"a{__import__('random').randint(0, num_agents - 1)}"
            try:
                store.reserve_agent(agent_id, new_id("call"))
                with lock:
                    won += 1
                # release immediately so agents can be reused, simulating throughput
                store.transition_agent(agent_id, __import__("smartdialer.models",
                                        fromlist=["AgentState"]).AgentState.DIALING)
                store.release_to_available(agent_id)
            except ConcurrencyConflict:
                with lock:
                    lost += 1

    start = time.time()
    threads = [threading.Thread(target=worker_fn) for _ in range(num_workers)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    elapsed = time.time() - start

    total = won + lost
    print(f"agents={num_agents:>6} workers={num_workers:>4} attempts={total:>7} "
          f"won={won:>7} conflicts={lost:>7} elapsed={elapsed:.3f}s "
          f"throughput={total/elapsed:.0f} ops/s")


if __name__ == "__main__":
    for agents, workers in [(100, 8), (1000, 16), (10000, 32)]:
        load_test(agents, workers, attempts_per_worker=200)
