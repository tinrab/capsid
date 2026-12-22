#!/usr/bin/env python3
"""Check the guest client and examples against an in-memory local Capsid socket."""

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

import capsid.ledger  # noqa: E402
import capsid.testing  # noqa: E402
import session  # noqa: E402
import swarm  # noqa: E402

ENTRIES = capsid.constants.LEDGER_ENTRIES_TYPE


class Writer(capsid.Client):
    """A client that names the sandbox it stands for, as the worker would."""

    def __init__(self, socket_path, name):
        super().__init__(socket_path)
        self.name = name

    def request(self, method, path, query=None, body=None, headers=None, raw=None):
        headers = dict(headers or {}, **{"x-writer": self.name})
        return super().request(method, path, query, body, headers, raw)


class FakeGuest(capsid.testing.FakeLedgers):
    """The guest API of the worker gateway: ledgers, events, services, and children."""

    def __init__(self, names):
        super().__init__(names)
        # Requests to refuse with 503 before they reach the ledger, by request ID.
        self.busy = {}
        self.children = {}
        self.events = [
            {"sequence": 1, "kind": "workload", "name": "web"},
            {"sequence": 2, "kind": "instance", "name": "web-0"},
            {"sequence": 3, "kind": "workload", "name": "web"},
        ]
        self.ready = 1

    def handle(self, method, name, path, query, headers, body, sandbox):
        request = headers.get("x-capsid-request-id")
        with self.lock:
            if self.busy.get(request, 0) > 0:
                self.busy[request] -= 1
                return self.error(503, "busy", "the ledger's sequencer is starting")
        return super().handle(method, name, path, query, headers, body, sandbox)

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
                writer = headers.get("x-writer", "sandbox")
                status, reply = state.handle(
                    self.command, parts[2], parts[3:], query, headers, body, writer
                )
            else:
                status, reply = state.error(404, "not_found", "unknown endpoint")
            if isinstance(reply, capsid.testing.Raw):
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
        self.state = FakeGuest(["tasks", "claims", "results", "session"])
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
        self.assertEqual(error.exception.details["next"], 4)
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
        self.assertNotEqual(self.state.ledger("session")["snapshots"], [])
        self.assertGreater(self.state.ledger("session")["first"], 1)
        resumed = session.run(self.ledger("session", "restarted"), step, steps=3)
        self.assertEqual(
            [entry["step"] for entry in resumed["steps"]], list(range(1, 29))
        )

    def test_a_claim_fences_other_writers_and_older_epochs(self):
        holder = self.ledger("session", "holder")
        self.assertEqual(holder.claim(), capsid.Claimed(epoch=1, index=1))
        holder.append(b"by holder")
        other = self.ledger("session", "other")
        with self.assertRaises(capsid.Conflict):
            other.append(b"by other")
        stale = holder.epoch
        self.assertEqual(other.claim(expect_next=3).epoch, 2)
        holder.epoch = stale
        with self.assertRaises(capsid.Conflict) as error:
            holder.append(b"late")
        self.assertEqual(error.exception.details["epoch"], 2)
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
            self.assertEqual(holder.tail().holder["writer"]["instance"], "holder")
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
        self.assertEqual(tasks.trim(2).first, 3)
        page = tasks.read(1)
        self.assertEqual(page.snapshot.index, 2)
        self.assertEqual([entry.data for entry in page.entries], [b"3"])
        snapshot = tasks.snapshot()
        self.assertEqual((snapshot.index, snapshot.data), (2, b"state through 2"))
        self.assertEqual(snapshot.digest, stored.digest)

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
