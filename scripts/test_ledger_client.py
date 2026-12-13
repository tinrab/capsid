#!/usr/bin/env python3
"""Check the guest client and examples against an in-memory local Capsid socket."""

import hashlib
import http.server
import json
import socketserver
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
import uuid
from pathlib import Path

from acceptance_suite import REPO

sys.path.insert(0, str(REPO / "examples/ledgers"))
sys.path.insert(0, str(REPO / "sdk/python"))

import session  # noqa: E402
import swarm  # noqa: E402

import capsid  # noqa: E402
import capsid.ledger  # noqa: E402

ENTRIES = "application/x-capsid-entries"


class Raw:
    """A reply that is bytes rather than JSON."""

    def __init__(self, data, content_type, headers=None):
        self.data = data
        self.content_type = content_type
        self.headers = headers or {}


class Writer(capsid.Client):
    """A client that names the sandbox it stands for, as the worker would."""

    def __init__(self, socket_path, name):
        super().__init__(socket_path)
        self.name = name

    def request(self, method, path, query=None, body=None, headers=None, raw=None):
        headers = dict(headers or {}, **{"x-writer": self.name})
        return super().request(method, path, query, body, headers, raw)


class FakeLedgers:
    """The guest-visible semantics of the worker gateway and the ledger's sequencer."""

    def __init__(self, names):
        self.lock = threading.Condition()
        self.ledgers = {name: self.empty() for name in names}
        # Requests to refuse with 503 before they reach the ledger, by request ID.
        self.busy = {}
        self.children = {}
        self.events = [
            {"sequence": 1, "kind": "workload", "name": "web"},
            {"sequence": 2, "kind": "instance", "name": "web-0"},
            {"sequence": 3, "kind": "workload", "name": "web"},
        ]
        self.ready = 1

    @staticmethod
    def empty():
        return {
            "entries": [],
            "first": 1,
            "snapshot": None,
            "epoch": 0,
            "holder": None,
            "receipts": {},
        }

    def error(self, status, category, message):
        return status, {"error": message, "category": category}

    def conflict(self, ledger, message):
        return 409, {
            "error": message,
            "category": "conflict",
            "next": self.next(ledger),
            "epoch": ledger["epoch"],
        }

    def next(self, ledger):
        return ledger["first"] + len(ledger["entries"])

    def fenced(self, ledger, writer, query):
        """A write's refusal when the ledger is claimed by another or at another epoch."""
        if ledger["epoch"] == 0:
            return None
        if ledger["holder"] is None:
            return self.conflict(ledger, "the ledger was released; claim it first")
        if ledger["holder"] != writer:
            return self.conflict(ledger, "another writer holds the ledger")
        if query.get("epoch") != str(ledger["epoch"]):
            return self.conflict(ledger, "the write names a stale epoch")
        return None

    def add(self, ledger, kind, writer, request, data):
        index = self.next(ledger)
        ledger["entries"].append(
            {
                "header": {
                    "index": index,
                    "generation": 1,
                    "epoch": ledger["epoch"],
                    "kind": kind,
                    "writer": {
                        "kind": "attempt",
                        "instance": writer,
                        "attempt": writer,
                    },
                    "request": request,
                    "committed_ms": int(time.time() * 1000),
                    "size_bytes": len(data),
                },
                "data": data,
            }
        )
        self.lock.notify_all()
        return index

    def once(self, ledger, writer, request, content, write):
        """Answers a retry of `request` from its receipt, and refuses the same
        request with other content."""
        key = (writer, request)
        if key in ledger["receipts"]:
            seen, answer = ledger["receipts"][key]
            if seen != content:
                return self.conflict(
                    ledger, "the request ID was used for another write"
                )
            return 200, answer
        status, answer = write()
        if status == 200:
            ledger["receipts"][key] = (content, answer)
        return status, answer

    def handle(self, method, name, path, query, headers, body):
        with self.lock:
            ledger = self.ledgers.get(name)
            if ledger is None:
                return self.error(404, "not_found", "this sandbox binds no such ledger")
            request = headers.get("x-capsid-request-id") or str(uuid.uuid4())
            writer = headers.get("x-writer", "sandbox")
            if self.busy.get(request, 0) > 0:
                self.busy[request] -= 1
                return self.error(503, "busy", "the ledger's sequencer is starting")
            action = path[0]
            if method == "POST" and action == "entries":
                if headers.get("content-type", "").startswith(ENTRIES):
                    batch = capsid.ledger.decode_frames(body)
                else:
                    batch = [body]

                def append():
                    refused = self.fenced(ledger, writer, query)
                    if refused:
                        return refused
                    expected = query.get("expect_next")
                    if expected is not None and int(expected) != self.next(ledger):
                        return self.conflict(ledger, "the ledger's next index moved")
                    indexes = [
                        self.add(ledger, "data", writer, request, data)
                        for data in batch
                    ]
                    return 200, {
                        "start": indexes[0],
                        "end": indexes[-1],
                        "tail": self.next(ledger),
                        "epoch": ledger["epoch"],
                    }

                return self.once(ledger, writer, request, ("append", batch), append)
            if method == "GET" and action == "entries":
                return self.read(ledger, query)
            if method == "GET" and action == "tail":
                holder = ledger["holder"]
                return 200, {
                    "first": ledger["first"],
                    "next": self.next(ledger),
                    "epoch": ledger["epoch"],
                    "holder": None
                    if holder is None
                    else {"instance": holder, "attempt": holder, "state": "running"},
                    "snapshot": ledger["snapshot"] and ledger["snapshot"]["ref"],
                }
            if method == "POST" and action == "claim":

                def claim():
                    expected = query.get("expect_next")
                    if expected is not None and int(expected) != self.next(ledger):
                        return self.conflict(ledger, "the ledger's next index moved")
                    ledger["epoch"] += 1
                    ledger["holder"] = writer
                    index = self.add(ledger, "claim", writer, request, b"")
                    return 200, {"epoch": ledger["epoch"], "index": index}

                return self.once(ledger, writer, request, ("claim",), claim)
            if method == "POST" and action == "release":

                def release():
                    refused = self.fenced(ledger, writer, query)
                    if refused:
                        return refused
                    ledger["epoch"] += 1
                    ledger["holder"] = None
                    index = self.add(ledger, "release", writer, request, b"")
                    return 200, {"epoch": ledger["epoch"], "index": index}

                return self.once(ledger, writer, request, ("release",), release)
            if method == "PUT" and action == "snapshots":
                index = int(path[1])

                def put():
                    refused = self.fenced(ledger, writer, query)
                    if refused:
                        return refused
                    latest = (
                        ledger["snapshot"]["ref"]["index"] if ledger["snapshot"] else 0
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
                    ledger["snapshot"] = {"ref": ref, "data": body}
                    return 200, ref

                return self.once(
                    ledger, writer, request, ("snapshot", index, body), put
                )
            if method == "GET" and action == "snapshots":
                snapshot = ledger["snapshot"]
                if snapshot is None or path[1] not in (
                    "latest",
                    str(snapshot["ref"]["index"]),
                ):
                    return self.error(
                        404, "not_found", "the replicas hold no such snapshot"
                    )
                return 200, Raw(
                    snapshot["data"],
                    "application/octet-stream",
                    {
                        "x-capsid-snapshot-index": str(snapshot["ref"]["index"]),
                        "x-capsid-snapshot-digest": snapshot["ref"]["digest"],
                    },
                )
            if method == "POST" and action == "trim":
                through = int(query["through"])

                def trim():
                    refused = self.fenced(ledger, writer, query)
                    if refused:
                        return refused
                    latest = (
                        ledger["snapshot"]["ref"]["index"] if ledger["snapshot"] else 0
                    )
                    if through > latest:
                        return self.conflict(
                            ledger, "a trim goes no further than the latest snapshot"
                        )
                    ledger["entries"] = [
                        e for e in ledger["entries"] if e["header"]["index"] > through
                    ]
                    ledger["first"] = max(ledger["first"], through + 1)
                    return 200, {"first": ledger["first"]}

                return self.once(ledger, writer, request, ("trim", through), trim)
            return self.error(404, "not_found", "unknown local Capsid endpoint")

    def read(self, ledger, query):
        start = max(int(query.get("from", 1)), 1)
        deadline = time.monotonic() + int(query.get("wait_ms", 0)) / 1000
        while True:
            snapshot = None
            if start < ledger["first"]:
                snapshot, start = ledger["snapshot"]["ref"], ledger["first"]
            entries = [e for e in ledger["entries"] if e["header"]["index"] >= start]
            entries = entries[: int(query.get("limit", 1000))]
            remaining = deadline - time.monotonic()
            if entries or snapshot or remaining <= 0:
                break
            self.lock.wait(remaining)
        next_index = entries[-1]["header"]["index"] + 1 if entries else start
        header = {
            "next": next_index,
            "tail": self.next(ledger),
            "entries": [entry["header"] for entry in entries],
        }
        if snapshot is not None:
            header["snapshot"] = snapshot
        frames = [json.dumps(header).encode()] + [entry["data"] for entry in entries]
        return 200, Raw(capsid.ledger.encode_frames(frames), ENTRIES)

    def event_page(self, query):
        """Events past `after`, of the requested kinds; an empty page waits."""
        after = int(query.get("after", 0))
        kinds = set(query["kinds"].split(",")) if "kinds" in query else None
        deadline = time.monotonic() + int(query.get("wait_ms", 0)) / 1000
        with self.lock:
            while True:
                events = [
                    event
                    for event in self.events
                    if event["sequence"] > after
                    and (kinds is None or event["kind"] in kinds)
                ]
                remaining = deadline - time.monotonic()
                if events or remaining <= 0:
                    break
                self.lock.wait(remaining)
            last = self.events[-1]["sequence"] if self.events else 0
            return 200, {"events": events, "next": max(after, last), "truncated": False}

    def service(self, name, query):
        """`db` with two ordinals; waits while the version is still `after`."""
        if name != "db":
            return self.error(404, "not_found", "private service not found")
        deadline = time.monotonic() + int(query.get("wait_ms", 0)) / 1000
        with self.lock:
            while (
                query.get("after") == f"v{self.ready}"
                and deadline - time.monotonic() > 0
            ):
                self.lock.wait(deadline - time.monotonic())
            ordinals = [
                {"ordinal": n, "address": f"198.19.0.{n + 2}", "ready": n < self.ready}
                for n in range(2)
            ]
            return 200, {
                "name": "db",
                "address": "198.19.0.1",
                "ports": [5432],
                "ready": self.ready,
                "ordinals": ordinals,
                "version": f"v{self.ready}",
            }

    def child(self, method, path, headers, body):
        """Children as the host reports them: a spawned job finishes at once."""
        with self.lock:
            if method == "POST" and not path:
                request = headers.get("x-capsid-request-id")
                existing = self.children.get(body["name"])
                if existing and existing["request"] != request:
                    return self.error(409, "conflict", "child already exists")
                if existing:
                    return 200, existing
                self.children[body["name"]] = {
                    "request": request,
                    "definition": body,
                    "job": {"state": {"kind": "finished"}},
                }
                return 200, self.children[body["name"]]
            if method == "GET" and not path:
                return 200, list(self.children.values())
            child = self.children.get(path[0]) if path else None
            if child is None:
                return self.error(404, "not_found", "no such child")
            if path[1:] == ["logs"]:
                return 200, {"text": "crawled\n", "offset": 0, "next_offset": 8}
            if method == "DELETE":
                del self.children[path[0]]
            return 200, child


def serve(state, path):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def address_string(self):
            return "guest"

        def dispatch(self):
            target = urllib.parse.urlsplit(self.path)
            query = dict(urllib.parse.parse_qsl(target.query))
            parts = target.path.strip("/").split("/")
            length = int(self.headers.get("content-length", 0))
            data = self.rfile.read(length) if length else b""
            ledger = len(parts) in (4, 5) and parts[1] == "ledgers"
            body = data if ledger else json.loads(data) if data else None
            headers = {key.lower(): value for key, value in self.headers.items()}
            if parts[:1] != ["v1"]:
                status, reply = state.error(404, "not_found", "unknown endpoint")
            elif parts[1:] == ["self"]:
                status, reply = 200, {"instance": "parent", "name": "coordinator"}
            elif parts[1:] == ["brokers"]:
                url = "http://172.30.0.1:3128/broker/anthropic"
                status, reply = 200, [{"name": "anthropic", "url": url}]
            elif parts[1:] == ["events"]:
                status, reply = state.event_page(query)
            elif len(parts) == 3 and parts[1] == "services":
                status, reply = state.service(parts[2], query)
            elif parts[1:2] == ["children"]:
                status, reply = state.child(self.command, parts[2:], headers, body)
            elif ledger:
                status, reply = state.handle(
                    self.command, parts[2], parts[3:], query, headers, body
                )
            else:
                status, reply = state.error(404, "not_found", "unknown endpoint")
            if isinstance(reply, Raw):
                payload, content_type, extra = (
                    reply.data,
                    reply.content_type,
                    reply.headers,
                )
            else:
                payload, content_type, extra = (
                    json.dumps(reply).encode(),
                    "application/json",
                    {},
                )
            self.send_response(status)
            self.send_header("content-type", content_type)
            for name, value in extra.items():
                self.send_header(name, value)
            self.send_header("content-length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_PUT = do_DELETE = dispatch

    class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
        daemon_threads = True

    server = Server(str(path), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class LedgerClientTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.socket = Path(self.directory.name) / "capsid.sock"
        self.state = FakeLedgers(["tasks", "claims", "results", "session"])
        self.server = serve(self.state, self.socket)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.directory.cleanup()

    def ledger(self, name, writer="sandbox"):
        return capsid.Ledger(name, client=Writer(str(self.socket), writer))

    def test_append_is_idempotent_ordered_and_categorized(self):
        tasks = self.ledger("tasks")
        request = str(uuid.uuid4())
        first = tasks.append(b"a", "b", request_id=request)
        self.assertEqual((first.start, first.end), (1, 2))
        self.assertEqual(tasks.append(b"a", "b", request_id=request), first)
        with self.assertRaises(capsid.Conflict):
            tasks.append(b"other", request_id=request)
        self.assertEqual(tasks.append(b"c", expect_next=3).start, 3)
        with self.assertRaises(capsid.Conflict) as error:
            tasks.append(b"d", expect_next=3)
        self.assertEqual(error.exception.next, 4)
        with self.assertRaises(capsid.CapsidError) as error:
            self.ledger("unbound").read()
        self.assertEqual(error.exception.status, 404)
        page = tasks.read()
        self.assertEqual([entry.index for entry in page.entries], [1, 2, 3])
        self.assertEqual([entry.data for entry in page.entries], [b"a", b"b", b"c"])
        self.assertEqual(page.tail, 4)

    def test_a_write_is_retried_with_its_request_id_while_the_ledger_is_busy(self):
        tasks = self.ledger("tasks")
        request = str(uuid.uuid4())
        self.state.busy[request] = 2
        self.assertEqual(tasks.append(b"once", request_id=request).start, 1)
        self.assertEqual(tasks.tail().next, 2)

    def test_swarm_handles_each_task_exactly_once(self):
        items = [f"item-{index}" for index in range(12)]
        handled, guard = [], threading.Lock()

        def handle(item):
            with guard:
                handled.append(item)
            return len(item)

        workers = [
            threading.Thread(
                target=swarm.work,
                args=(
                    self.ledger("tasks"),
                    self.ledger("claims"),
                    self.ledger("results"),
                    handle,
                ),
                kwargs={"name": f"worker-{index}", "idle": 1},
            )
            for index in range(3)
        ]
        for worker in workers:
            worker.start()
        deadline = time.monotonic() + 30
        results = swarm.coordinate(
            self.ledger("tasks"), self.ledger("results"), items, 0.5, deadline
        )
        # A restarted coordinator republishes nothing and sees the same results.
        again = swarm.coordinate(
            self.ledger("tasks"), self.ledger("results"), items, 0.5, deadline
        )
        for worker in workers:
            worker.join(timeout=30)
        self.assertEqual(results, {item: len(item) for item in items})
        self.assertEqual(again, results)
        self.assertEqual(sorted(handled), sorted(items))
        self.assertEqual(self.ledger("tasks").read().tail, len(items) + 1)

    def test_session_resumes_from_snapshot_and_entries(self):
        def step(state):
            return {"step": len(state["steps"]) + 1}

        first = session.run(self.ledger("session"), step, steps=25)
        self.assertEqual(len(first["steps"]), 25)
        self.assertIsNotNone(self.state.ledgers["session"]["snapshot"])
        self.assertGreater(self.state.ledgers["session"]["first"], 1)
        resumed = session.run(self.ledger("session", "restarted"), step, steps=3)
        self.assertEqual(
            [entry["step"] for entry in resumed["steps"]], list(range(1, 29))
        )

    def test_a_claim_fences_other_writers_and_older_epochs(self):
        holder = self.ledger("session", "holder")
        self.assertEqual(holder.claim(), 1)
        holder.append(b"by holder")
        other = self.ledger("session", "other")
        with self.assertRaises(capsid.Conflict):
            other.append(b"by other")
        stale = holder.epoch
        self.assertEqual(other.claim(expect_next=3), 2)
        holder.epoch = stale
        with self.assertRaises(capsid.Conflict) as error:
            holder.append(b"late")
        self.assertEqual(error.exception.epoch, 2)
        other.append(b"by other")
        other.release()
        # A released ledger takes no unclaimed writes.
        with self.assertRaises(capsid.Conflict):
            self.ledger("session", "third").append(b"unclaimed")
        tail = other.tail()
        self.assertIsNone(tail.holder)
        self.assertEqual(tail.epoch, 3)
        kinds = [entry.kind for entry in other.read().entries]
        self.assertEqual(kinds, ["claim", "data", "claim", "data", "release"])

    def test_holding_releases_on_exit(self):
        holder = self.ledger("session", "holder")
        with holder.holding() as epoch:
            self.assertEqual(epoch, 1)
            holder.append(b"by holder")
            self.assertEqual(holder.tail().holder["instance"], "holder")
        self.assertIsNone(holder.epoch)
        self.assertIsNone(holder.tail().holder)

    def test_a_snapshot_lets_the_ledger_trim_and_a_read_from_below_names_it(self):
        tasks = self.ledger("tasks")
        tasks.append(b"1", b"2", b"3")
        with self.assertRaises(capsid.CapsidError):
            tasks.put_snapshot(4, b"ahead")
        stored = tasks.put_snapshot(2, b"state through 2")
        self.assertEqual(stored.size_bytes, 15)
        with self.assertRaises(capsid.Conflict):
            tasks.trim(3)
        self.assertEqual(tasks.trim(2), 3)
        page = tasks.read(1)
        self.assertEqual(page.snapshot.index, 2)
        self.assertEqual([entry.data for entry in page.entries], [b"3"])
        snapshot = tasks.snapshot()
        self.assertEqual((snapshot.index, snapshot.data), (2, b"state through 2"))
        self.assertEqual(snapshot.digest, stored.digest)

    def test_a_replica_applies_entries_once_and_rebuilds_from_a_snapshot(self):
        def apply(db, entry):
            value = entry.json()
            if value.get("fail"):
                raise RuntimeError("apply failed")
            db.execute(
                "INSERT INTO kv VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = ?",
                (value["key"], value["value"], value["value"]),
            )

        directory = Path(self.directory.name)
        first = capsid.LedgerReplica(
            self.ledger("tasks"), str(directory / "a.db"), apply
        )
        first.db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT)")
        first.propose(json.dumps({"key": "a", "value": "1"}))
        first.propose(json.dumps({"key": "b", "value": "2"}))
        self.assertEqual(first.last_applied, 2)
        # A page that fails halfway applies nothing, not even its index.
        self.ledger("tasks").append(
            json.dumps({"key": "c", "value": "3"}), json.dumps({"fail": True})
        )
        with self.assertRaises(RuntimeError):
            first.catch_up()
        self.assertEqual(first.last_applied, 2)
        self.assertIsNone(
            first.db.execute("SELECT value FROM kv WHERE key = 'c'").fetchone()
        )
        tasks = self.ledger("tasks")
        stored = first.snapshot()
        self.assertEqual(stored.index, 2)
        tasks.trim(2)
        tasks.append(json.dumps({"key": "a", "value": "4"}))
        second = capsid.LedgerReplica(
            self.ledger("tasks"), str(directory / "b.db"), lambda db, entry: None
        )
        # The empty replica installs the snapshot, then would apply the suffix.
        second.catch_up()
        self.assertEqual(second.last_applied, 2)
        rows = dict(second.db.execute("SELECT key, value FROM kv").fetchall())
        self.assertEqual(rows, {"a": "1", "b": "2"})
        for replica in (first, second):
            replica.close()

    def test_identity_and_children_use_the_versioned_protocol(self):
        client = capsid.Client(str(self.socket))
        self.assertEqual(capsid.identity(client)["instance"], "parent")
        self.assertEqual(
            capsid.broker("anthropic", client),
            "http://172.30.0.1:3128/broker/anthropic",
        )
        with self.assertRaises(capsid.CapsidError) as error:
            capsid.broker("missing", client)
        self.assertEqual(error.exception.category, "not_found")
        request = uuid.uuid4()
        child = capsid.spawn(
            "crawler",
            image="crawler:1",
            argv=["python", "crawl.py"],
            ledgers={"results": "append"},
            request_id=request,
            client=client,
        )
        # A retry with the same request ID returns the same child.
        capsid.spawn("crawler", image="crawler:1", request_id=request, client=client)
        definition = self.state.children["crawler"]["definition"]
        self.assertEqual(
            definition["ledgers"], [{"name": "results", "access": "append"}]
        )
        self.assertEqual(child.wait()["job"]["state"]["kind"], "finished")
        self.assertEqual(child.logs()["text"], "crawled\n")
        self.assertEqual(len(capsid.children(client)), 1)
        child.remove()
        self.assertEqual(capsid.children(client), [])
        with self.assertRaises(capsid.CapsidError) as error:
            child.inspect()
        self.assertEqual(error.exception.status, 404)

    def test_events_follow_the_stream_and_narrow_by_kind(self):
        client = capsid.Client(str(self.socket))
        stream = capsid.events(["workload"], wait=1, client=client)
        self.assertEqual([next(stream)["sequence"] for _ in range(2)], [1, 3])
        with self.state.lock:
            self.state.events.append({"sequence": 4, "kind": "workload", "name": "db"})
            self.state.lock.notify_all()
        self.assertEqual(next(stream)["name"], "db")
        resumed = capsid.events(after=3, wait=1, client=client)
        self.assertEqual(next(resumed)["sequence"], 4)

    def test_a_service_reports_ready_ordinals_and_follows_changes(self):
        client = capsid.Client(str(self.socket))
        db = capsid.service("db", client)
        self.assertEqual((db.ready, db.ports, db.version), (1, [5432], "v1"))
        self.assertEqual([o["ready"] for o in db.ordinals], [True, False])
        changes = db.follow(wait=1)

        def recover():
            time.sleep(0.2)
            with self.state.lock:
                self.state.ready = 2
                self.state.lock.notify_all()

        threading.Thread(target=recover, daemon=True).start()
        changed = next(changes)
        self.assertEqual(changed.ready, 2)
        self.assertTrue(all(o["ready"] for o in changed.ordinals))
        with self.assertRaises(capsid.CapsidError) as error:
            capsid.service("cache", client)
        self.assertEqual(error.exception.status, 404)


if __name__ == "__main__":
    unittest.main()
