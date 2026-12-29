"""Ledgers kept in memory, for testing code that uses them without Capsid.

`FakeLedgers` answers the guest API's ledger routes as Capsid does, for
several sandboxes at once, each through its own client:

    ledgers = capsidpy.testing.FakeLedgers(["kv"], seed=7)
    a = capsidpy.Ledger("kv", client=ledgers.client("a"))
    b = capsidpy.Ledger("kv", client=ledgers.client("b"))

With a `seed`, it also does what only a moving ledger does, at random but
the same way for the same seed: it answers a write 503 before taking it,
504 after taking it or without, takes the claim away from its holder, and
trims the entries a snapshot covers, so a reader behind gets the snapshot.
`stop(sandbox)` tells a sandbox `stopping`, as a handover does.
"""

import hashlib
import json
import random
import threading
import time
import urllib.parse
import uuid
from collections.abc import Iterable, Mapping
from typing import Any

from capsidpy.constants import (
    LEDGER_ENTRIES_TYPE,
    REQUEST_HEADER,
    SNAPSHOT_DIGEST_HEADER,
    SNAPSHOT_INDEX_HEADER,
    SNAPSHOT_OBJECTS_TYPE,
)
from capsidpy.guest import Client
from capsidpy.ledger import decode_frames, encode_frames

# The writer of the claims and releases that take a claim away.
OPERATOR = {"kind": "operator"}


class Raw:
    """A reply that is bytes rather than JSON."""

    def __init__(
        self, data: bytes, content_type: str, headers: Mapping[str, str] | None = None
    ) -> None:
        self.data = data
        self.content_type = content_type
        self.headers = dict(headers or {})


class Faults:
    """What a seeded fake does to a write, each with its chance."""

    def __init__(self, seed: int | None, chance: float) -> None:
        self.random = random.Random(seed)
        self.chance = chance if seed is not None else 0.0

    def draw(self) -> bool:
        return self.chance > 0 and self.random.random() < self.chance


class FakeLedgers:
    """The ledgers `names`, kept in memory, with the guest API's semantics.

    `chance` is how often each fault happens to a write when `seed` is set.
    """

    def __init__(
        self, names: Iterable[str], seed: int | None = None, chance: float = 0.05
    ) -> None:
        self.lock = threading.Condition()
        self.ledgers = {name: self._empty() for name in names}
        self.faults = Faults(seed, chance)
        self.lifecycles: dict[str, list[dict[str, Any]]] = {}
        self.stops: dict[str, dict[str, Any]] = {}

    @staticmethod
    def _empty() -> dict[str, Any]:
        return {
            "entries": [],
            "first": 1,
            "snapshots": [],
            "epoch": 0,
            "holder": None,
            "receipts": {},
        }

    def client(self, sandbox: str) -> "FakeClient":
        """A guest API client for `sandbox`, whose instance and attempt are
        both `sandbox`."""
        return FakeClient(self, sandbox)

    def ledger(self, name: str) -> dict[str, Any]:
        return self.ledgers[name]

    def next(self, ledger: dict[str, Any]) -> int:
        return ledger["first"] + len(ledger["entries"])

    def stop(
        self, sandbox: str, reason: str = "retire", deadline_at: int = 60_000
    ) -> None:
        """Tell `sandbox` it is stopping, as a workload with `handover_ms` does."""
        with self.lock:
            self.stops[sandbox] = {"reason": reason, "answered": False}
            self._event(sandbox, "stopping", reason=reason, deadline_at=deadline_at)

    def event(self, sandbox: str, kind: str, **fields: Any) -> None:
        """Add a lifecycle event, such as `woke` or `restored`, for `sandbox`."""
        with self.lock:
            self._event(sandbox, kind, **fields)

    def _event(self, sandbox: str, kind: str, **fields: Any) -> None:
        events = self.lifecycles.setdefault(sandbox, [])
        events.append({"sequence": len(events) + 1, "kind": kind, **fields})
        self.lock.notify_all()

    def take_claim(self, name: str) -> None:
        """Claim and release ledger `name` as the operator, so its holder's
        next write is refused."""
        with self.lock:
            self._take_claim(self.ledgers[name])

    def _take_claim(self, ledger: dict[str, Any]) -> None:
        request = str(uuid.uuid4())
        for kind in ("claim", "release"):
            ledger["epoch"] += 1
            self._add(ledger, kind, OPERATOR, request, b"")
        ledger["holder"] = None

    @staticmethod
    def error(status: int, category: str, message: str) -> tuple[int, Any]:
        return status, {"failure": category, "reason": message}

    def _conflict(self, ledger: dict[str, Any], message: str) -> tuple[int, Any]:
        return 409, {
            "failure": "conflict",
            "reason": message,
            "next": self.next(ledger),
            "epoch": ledger["epoch"],
        }

    def _fenced(
        self, ledger: dict[str, Any], writer: str, query: Mapping[str, str]
    ) -> tuple[int, Any] | None:
        if ledger["epoch"] == 0:
            return None
        if ledger["holder"] is None:
            return self._conflict(ledger, "the ledger was released; claim it first")
        if ledger["holder"] != writer:
            return self._conflict(ledger, "another writer holds the ledger")
        if query.get("epoch") != str(ledger["epoch"]):
            return self._conflict(ledger, "the write names a stale epoch")
        return None

    def _add(
        self,
        ledger: dict[str, Any],
        kind: str,
        writer: Mapping[str, Any],
        request: str,
        data: bytes,
    ) -> int:
        index = self.next(ledger)
        ledger["entries"].append(
            {
                "header": {
                    "index": index,
                    "generation": 1,
                    "epoch": ledger["epoch"],
                    "kind": kind,
                    "writer": dict(writer),
                    "request_id": request,
                    "committed_at": int(time.time() * 1000),
                    "size_bytes": len(data),
                },
                "data": data,
            }
        )
        self.lock.notify_all()
        return index

    @staticmethod
    def _writer(sandbox: str) -> dict[str, Any]:
        return {"kind": "attempt", "instance": sandbox, "attempt": sandbox}

    def _once(self, ledger, writer, request, content, write) -> tuple[int, Any]:
        """Answers a retry of `request` from its receipt, and refuses the same
        request with other content."""
        key = (writer, request)
        if key in ledger["receipts"]:
            seen, answer = ledger["receipts"][key]
            if seen != content:
                return self._conflict(
                    ledger, "the request ID was used for another write"
                )
            return 200, answer
        if self.faults.draw():
            return self.error(503, "busy", "the ledger's sequencer is starting")
        if self.faults.draw():
            return self.error(504, "timed_out", "the ledger's replicas didn't answer")
        if self.faults.draw():
            self._take_claim(ledger)
        status, answer = write()
        if status == 200:
            ledger["receipts"][key] = (content, answer)
            if self.faults.draw():
                return self.error(504, "timed_out", "the answer was lost")
        return status, answer

    def handle(
        self,
        method: str,
        name: str,
        path: list[str],
        query: Mapping[str, str],
        headers: Mapping[str, str],
        body: bytes,
        sandbox: str,
    ) -> tuple[int, Any]:
        """Answer one request to `/v1/ledgers/NAME/PATH` from `sandbox`."""
        with self.lock:
            ledger = self.ledgers.get(name)
            if ledger is None:
                return self.error(404, "not_found", "this sandbox binds no such ledger")
            request = headers.get(REQUEST_HEADER) or str(uuid.uuid4())
            action = path[0] if path else ""
            if method == "POST" and action == "entries":
                return self._append(ledger, sandbox, request, query, headers, body)
            if method == "GET" and action == "entries":
                return self._read(ledger, query)
            if method == "GET" and action == "tail":
                return 200, self._tail(ledger)
            if method == "POST" and action == "claim":
                return self._claim(ledger, sandbox, request, query)
            if method == "POST" and action == "release":
                return self._release(ledger, sandbox, request, query)
            if method == "PUT" and action == "snapshots":
                return self._put_snapshot(
                    ledger, sandbox, request, query, headers, body, int(path[1])
                )
            if method == "GET" and action == "snapshots" and len(path) == 1:
                return 200, [snapshot["ref"] for snapshot in ledger["snapshots"]]
            if method == "GET" and action == "snapshots":
                return self._snapshot(ledger, path[1])
            if method == "POST" and action == "trim":
                return self._trim(ledger, sandbox, request, query)
            return self.error(404, "not_found", "unknown ledger route")

    def _append(self, ledger, sandbox, request, query, headers, body):
        if headers.get("content-type", "").startswith(LEDGER_ENTRIES_TYPE):
            batch = decode_frames(body)
        else:
            batch = [body]

        def append():
            refused = self._fenced(ledger, sandbox, query)
            if refused:
                return refused
            expected = query.get("expect_next")
            if expected is not None and int(expected) != self.next(ledger):
                return self._conflict(ledger, "the ledger's next index moved")
            writer = self._writer(sandbox)
            indexes = [
                self._add(ledger, "data", writer, request, data) for data in batch
            ]
            self._maybe_trim(ledger)
            return 200, {
                "start": indexes[0],
                "end": indexes[-1],
                "tail": self.next(ledger),
                "epoch": ledger["epoch"],
            }

        return self._once(ledger, sandbox, request, ("append", batch), append)

    def _tail(self, ledger):
        holder = ledger["holder"]
        latest = ledger["snapshots"][-1]["ref"] if ledger["snapshots"] else None
        reply = {
            "first": ledger["first"],
            "next": self.next(ledger),
            "epoch": ledger["epoch"],
        }
        if holder is not None:
            reply["holder"] = {"writer": self._writer(holder), "state": "running"}
        if latest is not None:
            reply["snapshot"] = latest
        return reply

    def _claim(self, ledger, sandbox, request, query):
        def claim():
            expected = query.get("expect_next")
            if expected is not None and int(expected) != self.next(ledger):
                return self._conflict(ledger, "the ledger's next index moved")
            ledger["epoch"] += 1
            ledger["holder"] = sandbox
            index = self._add(ledger, "claim", self._writer(sandbox), request, b"")
            return 200, {"epoch": ledger["epoch"], "index": index}

        return self._once(ledger, sandbox, request, ("claim",), claim)

    def _release(self, ledger, sandbox, request, query):
        def release():
            refused = self._fenced(ledger, sandbox, query)
            if refused:
                return refused
            ledger["epoch"] += 1
            ledger["holder"] = None
            index = self._add(ledger, "release", self._writer(sandbox), request, b"")
            return 200, {"epoch": ledger["epoch"], "index": index}

        return self._once(ledger, sandbox, request, ("release",), release)

    def _put_snapshot(self, ledger, sandbox, request, query, headers, body, index):
        def put():
            refused = self._fenced(ledger, sandbox, query)
            if refused:
                return refused
            latest = (
                ledger["snapshots"][-1]["ref"]["index"] if ledger["snapshots"] else 0
            )
            if not latest < index < self.next(ledger):
                return self.error(
                    400, "invalid_input", "the snapshot index is out of range"
                )
            ref = {
                "index": index,
                "size_bytes": len(body),
                "digest": "sha256:" + hashlib.sha256(body).hexdigest(),
                "epoch": ledger["epoch"],
            }
            objects = headers.get("content-type", "").startswith(SNAPSHOT_OBJECTS_TYPE)
            if objects:
                ref["objects"] = True
            # Like a ledger with `keep_snapshots = 2`.
            ledger["snapshots"] = ledger["snapshots"][-1:] + [
                {"ref": ref, "data": body, "objects": objects}
            ]
            return 200, ref

        return self._once(ledger, sandbox, request, ("snapshot", index, body), put)

    def _snapshot(self, ledger, which):
        for snapshot in reversed(ledger["snapshots"]):
            if which in ("latest", str(snapshot["ref"]["index"])):
                content_type = (
                    SNAPSHOT_OBJECTS_TYPE
                    if snapshot["objects"]
                    else "application/octet-stream"
                )
                return 200, Raw(
                    snapshot["data"],
                    content_type,
                    {
                        SNAPSHOT_INDEX_HEADER: str(snapshot["ref"]["index"]),
                        SNAPSHOT_DIGEST_HEADER: snapshot["ref"]["digest"],
                    },
                )
        return self.error(404, "not_found", "the replicas hold no such snapshot")

    def _trim(self, ledger, sandbox, request, query):
        through = int(query["through"])

        def trim():
            refused = self._fenced(ledger, sandbox, query)
            if refused:
                return refused
            if (
                not ledger["snapshots"]
                or through > ledger["snapshots"][-1]["ref"]["index"]
            ):
                return self._conflict(
                    ledger, "a trim goes no further than the latest snapshot"
                )
            self._cut(ledger, min(through, ledger["snapshots"][0]["ref"]["index"]))
            return 200, {"first": ledger["first"]}

        return self._once(ledger, sandbox, request, ("trim", through), trim)

    def _maybe_trim(self, ledger):
        if ledger["snapshots"] and self.faults.draw():
            self._cut(ledger, ledger["snapshots"][0]["ref"]["index"])

    @staticmethod
    def _cut(ledger, through):
        ledger["entries"] = [
            entry for entry in ledger["entries"] if entry["header"]["index"] > through
        ]
        ledger["first"] = max(ledger["first"], through + 1)

    def _read(self, ledger, query):
        start = max(int(query.get("from", 1)), 1)
        deadline = time.monotonic() + int(query.get("wait_ms", 0)) / 1000
        while True:
            snapshot = None
            if start < ledger["first"]:
                snapshot = ledger["snapshots"][0]["ref"]
                start = snapshot["index"] + 1
            entries = [e for e in ledger["entries"] if e["header"]["index"] >= start]
            entries = entries[: int(query.get("limit", 1000))]
            remaining = deadline - time.monotonic()
            if entries or snapshot or remaining <= 0:
                break
            self.lock.wait(remaining)
        next_index = entries[-1]["header"]["index"] + 1 if entries else start
        header: dict[str, Any] = {
            "next": next_index,
            "tail": self.next(ledger),
            "entries": [entry["header"] for entry in entries],
        }
        if snapshot is not None:
            header["snapshot"] = snapshot
        frames = [json.dumps(header).encode()] + [entry["data"] for entry in entries]
        return 200, Raw(encode_frames(frames), LEDGER_ENTRIES_TYPE)

    def lifecycle(self, sandbox: str, query: Mapping[str, str]) -> tuple[int, Any]:
        after = int(query.get("after", 0))
        deadline = time.monotonic() + int(query.get("wait_ms", 0)) / 1000
        with self.lock:
            while True:
                events = [
                    event
                    for event in self.lifecycles.get(sandbox, [])
                    if event["sequence"] > after
                ]
                remaining = deadline - time.monotonic()
                if events or remaining <= 0:
                    break
                self.lock.wait(remaining)
            last = events[-1]["sequence"] if events else after
            return 200, {"events": events, "next": last}

    def answer_stop(self, sandbox: str) -> tuple[int, Any]:
        with self.lock:
            stop = self.stops.get(sandbox)
            if stop is None:
                return self.error(409, "conflict", "the sandbox is not stopping")
            stop["answered"] = True
            self.lock.notify_all()
            return 200, stop

    def handed_over(self, sandbox: str) -> bool:
        with self.lock:
            return self.stops.get(sandbox, {}).get("answered", False)

    def route(
        self,
        sandbox: str,
        method: str,
        path: str,
        query: Mapping[str, str],
        headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, Any]:
        """Answer a request to the guest API at `path`, past `/v1`."""
        parts = path.strip("/").split("/")
        if parts == ["self"]:
            return 200, {"instance": sandbox, "attempt": sandbox, "name": sandbox}
        if parts == ["self", "events"]:
            return self.lifecycle(sandbox, query)
        if parts == ["self", "stop"] and method == "POST":
            return self.answer_stop(sandbox)
        if len(parts) >= 3 and parts[0] == "ledgers":
            name = urllib.parse.unquote(parts[1])
            return self.handle(method, name, parts[2:], query, headers, body, sandbox)
        return self.error(404, "not_found", "unknown guest API route")


class FakeClient(Client):
    """A guest API client whose requests `FakeLedgers` answers in process."""

    def __init__(self, ledgers: FakeLedgers, sandbox: str) -> None:
        super().__init__(socket_path="", timeout=0)
        self.ledgers = ledgers
        self.sandbox = sandbox

    def request(
        self,
        method: str,
        path: str,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        raw: bytes | None = None,
    ) -> tuple[int, Any, bytes]:
        headers = {key.lower(): value for key, value in (headers or {}).items()}
        payload = raw if raw is not None else b""
        if body is not None:
            payload = json.dumps(body).encode()
        query = {key: str(value) for key, value in (query or {}).items()}
        status, reply = self.ledgers.route(
            self.sandbox, method, path, query, headers, payload
        )
        if isinstance(reply, Raw):
            return (
                status,
                {"content-type": reply.content_type, **reply.headers},
                reply.data,
            )
        return status, {"content-type": "application/json"}, json.dumps(reply).encode()
