"""Agent swarm over three ledgers: tasks, claims, and results.

The coordinator starts its workers as a child service, appends one entry per
task, and collects results. Workers follow `tasks`, claim each task by
appending to `claims`, and do the work only when their claim is the first one
for that task in ledger order. Ledger order is the same for every reader, so
exactly one worker wins each task without any lock service. The workers end
when the coordinator does.

    python swarm.py coordinate IMAGE WORKERS https://a.example https://b.example
    python swarm.py work
"""

import json
import os
import socket
import sys
import time
import uuid

import capsid
from capsid import Ledger

NAMESPACE = uuid.UUID("5b0b8e64-6f4e-4f39-9a8e-6b3c1f2d7a10")


def coordinate(tasks, results, items, wait=10, deadline=None):
    """Publish tasks once, even across restarts, and return results by task."""
    for item in items:
        # A deterministic request ID makes a restarted coordinator's append a
        # replay of the original, so no task is published twice.
        tasks.append(json.dumps({"item": item}), request_id=uuid.uuid5(NAMESPACE, item))
    indexes = {}
    page = tasks.read(1)
    while True:
        for entry in page.entries:
            if entry.kind == "data":
                indexes[entry.index] = entry.json()["item"]
        if page.next >= page.tail:
            break
        page = tasks.read(page.next)
    done, start = {}, 1
    while len(done) < len(indexes):
        if deadline is not None and time.monotonic() > deadline:
            raise TimeoutError("swarm did not finish")
        page = results.read(start, wait=wait)
        for entry in page.entries:
            if entry.kind != "data":
                continue
            task = entry.json()["task"]
            if task in indexes:
                done[indexes[task]] = entry.json()["result"]
        start = page.next
    return done


def work(tasks, claims, results, handle, name=None, idle=None):
    """Claim and handle tasks until no new task arrives within `idle` seconds."""
    name = name or socket.gethostname()
    winners, start, claim_start = {}, 1, 1
    while True:
        page = tasks.read(start, wait=idle or 10)
        if not page.entries and idle is not None:
            return
        for entry in page.entries:
            if entry.kind != "data":
                continue
            task = entry.index
            claims.append(json.dumps({"task": task, "worker": name}))
            while task not in winners:
                claimed = claims.read(claim_start, wait=1)
                for claim in claimed.entries:
                    if claim.kind == "data":
                        winners.setdefault(claim.json()["task"], claim.json()["worker"])
                claim_start = claimed.next
            if winners[task] == name:
                result = handle(entry.json()["item"])
                results.append(
                    json.dumps({"task": task, "worker": name, "result": result}),
                    request_id=uuid.uuid5(NAMESPACE, f"result-{task}"),
                )
        start = page.next


def fetch_length(url):
    """Example task: report the size of a page. Replace with an agent call."""
    import urllib.request

    with urllib.request.urlopen(url, timeout=20) as response:
        return len(response.read())


def start_workers(image, count):
    """Start the worker service as this sandbox's child, once even across retries."""
    offline = os.environ.get("SWARM_OFFLINE")
    return capsid.spawn(
        "workers",
        image=image,
        kind="service",
        replicas=count,
        argv=["python", "/app/swarm.py", "work"],
        environment={"SWARM_OFFLINE": offline} if offline else {},
        egress="none" if offline else "public",
        resources={"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        ledgers={"tasks": "read", "claims": "append", "results": "append"},
        request_id=uuid.uuid5(NAMESPACE, f"workers-{capsid.identity()['instance']}"),
    )


def main():
    tasks, claims, results = Ledger("tasks"), Ledger("claims"), Ledger("results")
    if sys.argv[1:2] == ["coordinate"]:
        image, count, items = sys.argv[2], int(sys.argv[3]), sys.argv[4:]
        workers = start_workers(image, count)
        for item, result in sorted(coordinate(tasks, results, items).items()):
            print(item, result, flush=True)
        workers.remove()
    elif sys.argv[1:2] == ["work"]:
        # Offline workers measure each item instead of fetching it.
        handle = len if os.environ.get("SWARM_OFFLINE") else fetch_length
        work(tasks, claims, results, handle, name=os.environ.get("CAPSID_REPLICA"))
    else:
        raise SystemExit("usage: swarm.py coordinate IMAGE WORKERS URL... | work")


if __name__ == "__main__":
    main()
