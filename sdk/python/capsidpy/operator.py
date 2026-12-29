"""Reconcile the objects of a kind from a sandbox of the workload it names.

A kind that says `workload = "NAME"` is reconciled by that workload's
sandboxes, through the guest API:

    import capsidpy

    def reconcile(counter, ctx):
        if counter["removing_since"] is not None:
            ctx.release("counter")
            return None
        ctx.finalize("counter")
        ctx.status({"ready": True, "observed_generation": counter["generation"]})
        return None

    capsidpy.operator("counter", reconcile)

One replica reconciles the kind at a time, and another takes over once it
stops asking. `reconcile(object, ctx)` runs for each object after it changes,
for every object when a replica takes over and every `resync_every_ms`, and
returns None or the seconds after which to run it again. It runs once at a
time for an object; one that raises runs again a second later, then after
twice as long each time, up to five minutes.
"""

import concurrent.futures
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

from capsidpy.constants import MAX_WORK_WAIT_MS
from capsidpy.errors import CapsidError, NotFound
from capsidpy.guest import Client, _client, _milliseconds, _segment

# How long a failed `reconcile` waits first, and at most.
RETRY_DELAY = 1.0
MAX_RETRY_DELAY = 300.0

# The longest one ask for work waits.
MAX_WAIT = MAX_WORK_WAIT_MS / 1000

# How long a replica that doesn't hold the kind waits before it asks again.
STANDBY_WAIT = 5.0


class Context:
    """What `reconcile` asks for, which the operator writes once it returns."""

    def __init__(self) -> None:
        self._status: Any = None
        self._set_status = False
        self._finalize: list[str] = []
        self._release: list[str] = []

    def status(self, status: Any) -> None:
        """Set the object's status."""
        self._status = status
        self._set_status = True

    def finalize(self, name: str) -> None:
        """Hold the object's removal under `name`."""
        self._finalize.append(name)

    def release(self, name: str) -> None:
        """Let go of the object's removal under `name`."""
        self._release.append(name)


def _run(
    client: Client,
    kind: str,
    reconcile: Callable[[dict[str, Any], Context], float | None],
    found: dict[str, Any],
) -> float | None:
    # As a script's handler gets it: what the object lacks is there, empty.
    found = {"status": None, "removing_since": None, "finalizers": [], **found}
    ctx = Context()
    again = reconcile(found, ctx)
    try:
        _write(client, kind, found, ctx)
    except NotFound:
        # The object went while `reconcile` ran.
        return None
    return again


def _write(client: Client, kind: str, found: dict[str, Any], ctx: Context) -> None:
    path = f"/kinds/{_segment(kind)}/objects/{found['id']}"
    if ctx._set_status and ctx._status != found.get("status"):
        body = {"status": ctx._status, "if_revision": found["revision"]}
        client.call("POST", path + "/status", body=body)
    held = set(found.get("finalizers") or [])
    changes = [(name, True) for name in ctx._finalize if name not in held]
    changes += [(name, False) for name in ctx._release if name in held]
    for name, hold in changes:
        client.call("POST", path + "/finalizer", body={"name": name, "held": hold})


def operator(
    kind: str,
    reconcile: Callable[[dict[str, Any], Context], float | None],
    *,
    workers: int = 8,
    client: Client | None = None,
    stop: threading.Event | None = None,
) -> None:
    """Reconcile the objects of `kind` up to `workers` at once, until `stop` is set."""
    client = _client(client)
    stop = stop or threading.Event()
    path = f"/kinds/{_segment(kind)}/work"
    after: int | None = None
    more = False
    resync_at: float | None = None
    # Objects by ID: when each is due, and how often it failed in a row.
    due: dict[str, tuple[dict[str, Any], float, int]] = {}
    busy: dict[str, tuple[concurrent.futures.Future, dict[str, Any], int]] = {}
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        while not stop.is_set():
            now = time.monotonic()
            for key, (future, found, failures) in list(busy.items()):
                if not future.done():
                    continue
                del busy[key]
                try:
                    again = future.result()
                except Exception as error:
                    print(
                        f"capsid: reconciling {kind}/{found['name']} failed: {error}",
                        file=sys.stderr,
                    )
                    wait = min(RETRY_DELAY * 2**failures, MAX_RETRY_DELAY)
                    due.setdefault(key, (found, now + wait, failures + 1))
                    continue
                if again is not None:
                    due.setdefault(key, (found, now + again, 0))

            everything = resync_at is None or resync_at <= now
            # A run that ends may have changed an object or asked to run
            # again soon, so the ask waits no more than a retry while one runs.
            longest = RETRY_DELAY if busy else MAX_WAIT
            waits = [at - now for key, (_, at, _) in due.items() if key not in busy]
            wait = 0.0 if more else max(0.0, min([longest, *waits]))
            claim: dict[str, Any] = {"all": everything, "wait_ms": _milliseconds(wait)}
            if after is not None:
                claim["after"] = after
            try:
                work = client.call("POST", path, body=claim)
            except (CapsidError, OSError) as error:
                if not stop.is_set():
                    print(
                        f"capsid: asking for the objects of kind {kind} failed: {error}",
                        file=sys.stderr,
                    )
                stop.wait(STANDBY_WAIT)
                continue
            if not work["held"]:
                after, resync_at = None, None
                due.clear()
                stop.wait(STANDBY_WAIT)
                continue

            if everything:
                resync_at = time.monotonic() + work["resync_every_ms"] / 1000
            after, more = work["next"], work["more"]
            now = time.monotonic()
            for found in work["objects"]:
                failures = due.get(found["id"], (None, 0, 0))[2]
                due[found["id"]] = (found, now, failures)
            for key, (found, at, failures) in list(due.items()):
                if at <= now and key not in busy:
                    del due[key]
                    future = pool.submit(_run, client, kind, reconcile, found)
                    busy[key] = (future, found, failures)
