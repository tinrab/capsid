"""A resumable agent session whose state lives in a ledger, not in the VM.

Each step is appended to the `session` ledger. On start, the session claims
the ledger, rebuilds its state from the latest snapshot and the entries after
it, then continues. The claim makes this sandbox the only writer: a second
copy, or a stale attempt after a restart elsewhere, is refused with a
conflict instead of interleaving steps.

    python session.py
"""

import json
import time

from capsidpy import Ledger

SNAPSHOT_EVERY = 20


def restore(ledger):
    """Return `(state, next_index)` from the snapshot and the entries after it."""
    state, start = {"steps": []}, 1
    while True:
        page = ledger.read(start)
        if page.trimmed is not None:
            state = json.loads(ledger.snapshot(page.trimmed.index).data)
            start = page.trimmed.index + 1
            continue
        for entry in page.entries:
            if entry.kind == "data":
                state["steps"].append(entry.json())
        start = page.next
        if start >= page.tail:
            return state, start


def run(ledger, step, steps):
    """Claim the ledger, resume, and perform `steps` more steps."""
    with ledger.holding():
        state, next_index = restore(ledger)
        for _ in range(steps):
            result = step(state)
            appended = ledger.append(json.dumps(result), expect_next=next_index)
            next_index = appended.index + 1
            state["steps"].append(result)
            if len(state["steps"]) % SNAPSHOT_EVERY == 0:
                ledger.put_snapshot(appended.index, json.dumps(state).encode())
                ledger.trim(appended.index)
    return state


def main():
    def step(state):
        return {"step": len(state["steps"]) + 1, "at": time.time()}

    state = run(Ledger("session"), step, steps=5)
    print(f"session has {len(state['steps'])} steps", flush=True)


if __name__ == "__main__":
    main()
