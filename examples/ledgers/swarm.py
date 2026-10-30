"""Agent swarm over three ledgers: tasks, claims, and results.

The coordinator appends one entry per task. Workers follow `tasks`, claim each
task by appending to `claims`, and do the work only when their claim is the
first one for that task in ledger order. Ledger order is the same for every
reader, so exactly one worker wins each task without any lock service.

    python swarm.py coordinate https://a.example https://b.example
    python swarm.py work
"""

import os
import socket
import sys
import time
import uuid

from cell_ledger import Ledger

NAMESPACE = uuid.UUID("5b0b8e64-6f4e-4f39-9a8e-6b3c1f2d7a10")


def coordinate(tasks, results, items, wait_millis=10_000, deadline=None):
    """Publish tasks once, even across restarts, and return results by task."""
    for item in items:
        # A deterministic request ID makes a restarted coordinator's append a
        # replay of the original, so no task is published twice.
        tasks.append({"item": item}, request_id=uuid.uuid5(NAMESPACE, item))
    indexes = {}
    page = tasks.read(1)
    while True:
        for entry in page["entries"]:
            indexes[entry["index"]] = entry["data"]["item"]
        if page["next"] >= page["tail"]:
            break
        page = tasks.read(page["next"])
    done, start = {}, 1
    while len(done) < len(indexes):
        if deadline is not None and time.monotonic() > deadline:
            raise TimeoutError("swarm did not finish")
        page = results.read(start, wait_millis=wait_millis)
        for entry in page["entries"]:
            task = entry["data"]["task"]
            if task in indexes:
                done[indexes[task]] = entry["data"]["result"]
        start = page["next"]
    return done


def work(tasks, claims, results, handle, name=None, idle_millis=None):
    """Claim and handle tasks until no new task arrives within `idle_millis`."""
    name = name or socket.gethostname()
    winners, start, claim_start = {}, 1, 1
    while True:
        page = tasks.read(start, wait_millis=idle_millis or 10_000)
        if not page["entries"] and idle_millis is not None:
            return
        for entry in page["entries"]:
            task = entry["index"]
            claims.append({"task": task, "worker": name})
            while task not in winners:
                claimed = claims.read(claim_start, wait_millis=1_000)
                for claim in claimed["entries"]:
                    winners.setdefault(claim["data"]["task"], claim["data"]["worker"])
                claim_start = claimed["next"]
            if winners[task] == name:
                result = handle(entry["data"]["item"])
                results.append(
                    {"task": task, "worker": name, "result": result},
                    request_id=uuid.uuid5(NAMESPACE, f"result-{task}"),
                )
        start = page["next"]


def fetch_length(url):
    """Example task: report the size of a page. Replace with an agent call."""
    import urllib.request

    with urllib.request.urlopen(url, timeout=20) as response:
        return len(response.read())


def main():
    tasks, claims, results = Ledger("tasks"), Ledger("claims"), Ledger("results")
    if sys.argv[1:2] == ["coordinate"]:
        for item, result in sorted(coordinate(tasks, results, sys.argv[2:]).items()):
            print(item, result, flush=True)
    elif sys.argv[1:2] == ["work"]:
        work(tasks, claims, results, fetch_length, name=os.environ.get("CELL_REPLICA"))
    else:
        raise SystemExit("usage: swarm.py coordinate URL... | work")


if __name__ == "__main__":
    main()
