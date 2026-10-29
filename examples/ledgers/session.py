"""A resumable agent session whose state lives in a ledger, not in the VM.

Each step is appended to the `session` ledger. On start, the session rebuilds
its state from the latest snapshot and the entries after it, then continues.
Holding the ledger's lease makes this sandbox the only writer: a second copy,
or a stale attempt after a restart elsewhere, cannot interleave steps.

    python session.py
"""

import time

from cell_ledger import Ledger

SNAPSHOT_EVERY = 20


def restore(ledger):
    """Return `(state, next_index)` from the snapshot and the entries after it."""
    state, start = {"steps": []}, 1
    while True:
        page = ledger.read(start)
        if page.get("snapshot") is not None:
            state = page["snapshot"]["data"]
        for entry in page["entries"]:
            state["steps"].append(entry["data"])
        start = page["next"]
        if start >= page["tail"]:
            return state, start


def run(ledger, step, steps, ttl_millis=30_000):
    """Hold the lease, resume, and perform `steps` more steps."""
    ledger.acquire(ttl_millis)
    state, next_index = restore(ledger)
    for _ in range(steps):
        result = step(state)
        next_index = ledger.append(result, expect_next=next_index) + 1
        state["steps"].append(result)
        if len(state["steps"]) % SNAPSHOT_EVERY == 0:
            ledger.snapshot(next_index - 1, state)
        ledger.acquire(ttl_millis)
    return state


def main():
    def step(state):
        return {"step": len(state["steps"]) + 1, "at": time.time()}

    state = run(Ledger("session"), step, steps=5)
    print(f"session has {len(state['steps'])} steps", flush=True)


if __name__ == "__main__":
    main()
