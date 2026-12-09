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

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "examples/ledgers"))
sys.path.insert(0, str(REPO / "sdk/python"))

import session  # noqa: E402
import swarm  # noqa: E402

import capsid  # noqa: E402


class FakeLedgers:
    """The guest-visible semantics of the worker gateway and controller."""

    def __init__(self, names):
        self.lock = threading.Condition()
        self.ledgers = {
            name: {"entries": [], "first": 1, "snapshot": None, "lease": None}
            for name in names
        }
        self.receipts = {}
        self.children = {}
        self.events = [
            {"sequence": 1, "kind": "workload", "name": "web"},
            {"sequence": 2, "kind": "instance", "name": "web-0"},
            {"sequence": 3, "kind": "workload", "name": "web"},
        ]
        self.ready = 1

    def error(self, status, category, message):
        return status, {"error": message, "category": category}

    def held(self, ledger):
        lease = ledger["lease"]
        return lease if lease and lease["expires"] > time.monotonic() else None

    def check_lease(self, ledger, token):
        lease = self.held(ledger)
        if lease and lease["token"] != token:
            return self.error(409, "conflict", "ledger lease is held by another writer")
        if not lease and token:
            return self.error(409, "conflict", "ledger lease expired")
        return None

    def next(self, ledger):
        return ledger["first"] + len(ledger["entries"])

    def handle(self, method, name, action, query, headers, body):
        with self.lock:
            ledger = self.ledgers.get(name)
            if ledger is None:
                return self.error(404, "not_found", "this sandbox binds no such ledger")
            request = headers.get("x-capsid-request-id") or str(uuid.uuid4())
            token = headers.get("x-capsid-lease")
            if method == "POST" and action == "entries":
                key = (name, request)
                if key in self.receipts:
                    return 200, {"index": self.receipts[key]}
                rejected = self.check_lease(ledger, token)
                if rejected:
                    return rejected
                expected = query.get("expect_next")
                if expected is not None and int(expected) != self.next(ledger):
                    return self.error(409, "conflict", "ledger next index moved")
                index = self.next(ledger)
                ledger["entries"].append({"index": index, "data": body})
                self.receipts[key] = index
                self.lock.notify_all()
                return 200, {"index": index}
            if method == "GET" and action == "entries":
                start = max(int(query.get("from", 1)), 1)
                deadline = time.monotonic() + int(query.get("wait_ms", 0)) / 1000
                while True:
                    snapshot = None
                    if start < ledger["first"]:
                        snapshot, start = ledger["snapshot"], ledger["first"]
                    entries = [e for e in ledger["entries"] if e["index"] >= start]
                    entries = entries[: int(query.get("limit", 256))]
                    remaining = deadline - time.monotonic()
                    if entries or snapshot or remaining <= 0:
                        break
                    self.lock.wait(remaining)
                next_index = entries[-1]["index"] + 1 if entries else start
                return 200, {
                    "snapshot": snapshot,
                    "entries": entries,
                    "next": next_index,
                    "tail": self.next(ledger),
                }
            if method == "POST" and action == "snapshot":
                rejected = self.check_lease(ledger, token)
                if rejected:
                    return rejected
                index = int(query["index"])
                if index < 1 or index >= self.next(ledger):
                    return self.error(
                        409, "conflict", "snapshot index is not committed"
                    )
                ledger["entries"] = [e for e in ledger["entries"] if e["index"] > index]
                ledger["first"] = max(ledger["first"], index + 1)
                ledger["snapshot"] = {"index": index, "data": body}
                return 200, {"index": index}
            if method == "POST" and action == "lease":
                holder = headers.get("x-holder", "sandbox")
                lease = self.held(ledger)
                if lease and lease["holder"] != holder:
                    return self.error(
                        409, "conflict", "ledger lease is held by another writer"
                    )
                if query.get("release") == "true":
                    ledger["lease"] = None
                    return 200, None
                ttl = int(query.get("ttl_ms", 30_000)) / 1000
                ledger["lease"] = {
                    "holder": holder,
                    "token": lease["token"] if lease else str(uuid.uuid4()),
                    "expires": time.monotonic() + ttl,
                }
                return 200, {"token": ledger["lease"]["token"]}
            return self.error(404, "not_found", "unknown local Capsid endpoint")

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
            body = json.loads(self.rfile.read(length)) if length else None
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
            elif len(parts) == 4 and parts[1] == "ledgers":
                status, reply = state.handle(
                    self.command, parts[2], parts[3], query, headers, body
                )
            else:
                status, reply = state.error(404, "not_found", "unknown endpoint")
            payload = json.dumps(reply).encode()
            self.send_response(status)
            self.send_header("content-length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_DELETE = dispatch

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

    def ledger(self, name):
        return capsid.Ledger(name, socket_path=str(self.socket))

    def test_append_is_idempotent_ordered_and_categorized(self):
        tasks = self.ledger("tasks")
        request = uuid.uuid4()
        self.assertEqual(tasks.append({"a": 1}, request_id=request), 1)
        self.assertEqual(tasks.append({"a": 1}, request_id=request), 1)
        self.assertEqual(tasks.append({"b": 2}, expect_next=2), 2)
        with self.assertRaises(capsid.CapsidError) as error:
            tasks.append({"c": 3}, expect_next=2)
        self.assertEqual(error.exception.category, "conflict")
        with self.assertRaises(capsid.CapsidError) as error:
            self.ledger("unbound").read()
        self.assertEqual(error.exception.status, 404)
        page = tasks.read()
        self.assertEqual([entry["index"] for entry in page["entries"]], [1, 2])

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
        self.assertEqual(self.ledger("tasks").read()["tail"], len(items) + 1)

    def test_session_resumes_from_snapshot_and_entries(self):
        def step(state):
            return {"step": len(state["steps"]) + 1}

        first = session.run(self.ledger("session"), step, steps=25)
        self.assertEqual(len(first["steps"]), 25)
        self.assertIsNotNone(self.state.ledgers["session"]["snapshot"])
        resumed = session.run(self.ledger("session"), step, steps=3)
        self.assertEqual(
            [entry["step"] for entry in resumed["steps"]], list(range(1, 29))
        )

    def test_lease_excludes_other_writers(self):
        holder = self.ledger("session")
        holder.acquire(10)
        holder.append({"by": "holder"})
        other = self.ledger("session")
        with self.assertRaises(capsid.CapsidError):
            other.append({"by": "other"})
        holder.release()
        other.append({"by": "other"})

    def test_held_lease_renews_past_its_lifetime_and_releases_on_exit(self):
        holder = self.ledger("session")
        with holder.hold(ttl=0.3):
            time.sleep(1)
            holder.append({"by": "holder"})
            with self.assertRaises(capsid.CapsidError):
                self.ledger("session").append({"by": "other"})
        self.assertIsNone(holder.lease_token)
        self.ledger("session").append({"by": "other"})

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
