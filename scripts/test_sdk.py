#!/usr/bin/env python3
"""Check the Python SDK against a fake Capsid that runs calls as local processes.

`Daemon` serves the function API on a Unix socket, and starts the real runner
for each call with a guest socket of its own, so the host code and the runner
run end to end without a daemon. The fake `capsid` binary hands out that socket
for `capsid api`, keeps its state in `FAKE_CAPSID_STATE`, and copies pushed
bundles there.
"""

import base64
import contextlib
import hashlib
import http.client
import http.server
import io
import json
import os
import shutil
import socket
import socketserver
import sqlite3
import stat
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import tomllib
import unittest
import urllib.parse
import uuid
from functools import partial
from pathlib import Path
from unittest import mock

from acceptance_http import unused_port
from repository import REPO

SDK = REPO / "sdk/python"
sys.path.insert(0, str(SDK))

import capsidpy  # noqa: E402
from capsidpy import app as app_module  # noqa: E402
from capsidpy import endpoint, options  # noqa: E402

TASKS = """
import os
import time

import capsidpy

app = capsidpy.App("tests")


class Point:
    def __init__(self, x, y):
        self.x, self.y = x, y


@app.function()
def add(left, right):
    print(f"adding {left} and {right}")
    return left + right


@app.function()
def fail(message):
    raise ValueError(message)


@app.function()
def size(data):
    return len(data)


@app.function(retries=2)
def flaky(counter, failures):
    count = int(open(counter).read()) + 1 if os.path.exists(counter) else 1
    open(counter, "w").write(str(count))
    if count <= failures:
        raise RuntimeError(f"failure {count}")
    return count


@app.function(timeout=0.5)
def slow():
    time.sleep(3)


@app.function()
def total(sizes):
    return add.remote(sum(size.map([b"x" * count for count in sizes])), 100)


@app.function()
def large(mib):
    return bytes(mib << 20)


@app.function()
def point(x, y):
    return Point(x, y)


@app.function()
def unsent():
    os._exit(3)
"""

PACKAGES = """
import capsidpy

base = capsidpy.Image("base:1").pip("pkg-b==2")
app = capsidpy.App("packages", image=base)


@app.function(image=base.run("make model", gpu="any", secrets={"TOKEN": "hub"}))
def version():
    return "installed"


@app.function()
def plain():
    return "plain"


tools = capsidpy.Image.from_dockerfile(
    "tools", "tools", target="run", args={"A": "1"}, secrets={"token": "hub"}
)


@app.function(image=tools.pip("pkg-c==3"))
def built():
    return "built"
"""

CLASSES = """
import asyncio
import os
import time

import capsidpy

app = capsidpy.App("classes")


@app.cls(calls_per_sandbox=4, datasets={"/models": capsidpy.Dataset("weights", 3)})
class Model:
    size: str = capsidpy.parameter(default="7b")
    layers: int = capsidpy.parameter(default=2)

    @capsidpy.enter
    async def load(self):
        self.loaded = [self.size, self.layers]

    @capsidpy.method
    def describe(self, word, end=""):
        return [*self.loaded, word + end]

    @capsidpy.method
    async def later(self, word):
        await asyncio.sleep(0.01)
        return word

    def hidden(self):
        return "hidden"

    @capsidpy.method
    def wait(self, seconds):
        time.sleep(seconds)
        return "waited"

    @capsidpy.method
    async def wait_async(self, seconds):
        await asyncio.sleep(seconds)
        return "waited"

    @capsidpy.method
    def spin(self):
        while True:
            time.sleep(0.01)

    @capsidpy.method
    def count(self, number):
        for value in range(number):
            yield value
        yield {1, 2}

    @capsidpy.method
    async def count_async(self, number):
        for value in range(number):
            await asyncio.sleep(0.001)
            yield "x" * value

    @capsidpy.exit
    def close(self):
        print("closed", flush=True)


@app.cls(batch=4)
class Pairs:
    @capsidpy.method
    def double(self, numbers):
        return [[number * 2, len(numbers)] for number in numbers]

    @capsidpy.method
    def triple(self, numbers):
        return [[number * 3, len(numbers)] for number in numbers]


@app.function(batch=4, batch_wait=0.2)
def halves(numbers):
    print(f"batch of {len(numbers)}", flush=True)
    if 13 in numbers:
        raise ValueError("13 is bad")
    return [
        ValueError(f"{number} is odd") if number % 2 else number // 2
        for number in numbers
    ]


@app.cls()
class Broken:
    @capsidpy.enter
    def load(self):
        raise OSError("no weights here")

    @capsidpy.method
    def run(self):
        return 1
"""

SCRIPT = """
import capsidpy

app = capsidpy.App("script")


class Pair:
    def __init__(self, left, right):
        self.left, self.right = left, right


@app.function()
def swap(pair):
    return Pair(pair.right, pair.left)


if __name__ == "__main__":
    with app.run():
        swapped = swap.remote(Pair(1, 2))
        assert type(swapped) is Pair, type(swapped)
        print(swapped.left, swapped.right)
"""


STEPS = """
import os

import capsidpy

app = capsidpy.App("steps")


@app.function()
def order(counter):
    def charge():
        count = int(open(counter).read()) + 1 if os.path.exists(counter) else 1
        open(counter, "w").write(str(count))
        return {"charged": count}

    charged = capsidpy.step("charge", charge)
    capsidpy.sleep(0.3)
    try:
        capsidpy.step("broken", lambda: 1 / 0)
    except ZeroDivisionError:
        pass
    approved = capsidpy.receive("approval", timeout=30)
    return [charged, approved, capsidpy.step("broken", lambda: "fixed")]


@app.function()
def impatient():
    try:
        capsidpy.receive("never", timeout=0.3)
    except capsidpy.TimedOut:
        return "gave up"


@app.function(batch=2)
def batched(items):
    return [capsidpy.step("x", lambda: 1) for _ in items]
"""

ROOMS = """
import asyncio

import capsidpy

app = capsidpy.App("rooms", durables=["chat-rooms"])


@app.durable(storage_mib=16, idle=30)
class Room:
    def __init__(self):
        self.storage.sql("CREATE TABLE IF NOT EXISTS messages (who TEXT, text BLOB)")

    def post(self, who, text):
        self.storage.sql("INSERT INTO messages VALUES (?, ?)", who, text.encode())
        self.storage.put("last", who)
        return {"key": self.key, "count": self.count()}

    def count(self):
        return self.storage.sql("SELECT count(*) AS n FROM messages")[0]["n"]

    def history(self):
        rows = self.storage.sql("SELECT who, text FROM messages")
        return [[row["who"], row["text"].decode()] for row in rows]

    def remind(self, at):
        capsidpy.alarm.set(at)
        return capsidpy.alarm.get()

    def alarm(self):
        self.storage.put("alarmed", True)

    async def loop(self):
        kept, self.kept = getattr(self, "kept", None), asyncio.get_running_loop()
        return kept is self.kept

    def fail(self):
        raise KeyError("no such room")

    def _hidden(self):
        return "hidden"


@app.function()
def visit(key):
    return Room.get(key).post.remote("fn", "hello")
"""


def fake(argv):
    state = Path(os.environ["FAKE_CAPSID_STATE"])
    assert argv[0] == "--json", argv
    argv = argv[1:]
    with (state / "calls.jsonl").open("a") as calls:
        calls.write(json.dumps(argv) + "\n")
    command, rest = argv[0], argv[1:]
    if command == "api":
        print(state / "api.sock", flush=True)
        sys.stdin.read()
        return 0
    if command == "bundle" and rest[0] == "import":
        return import_bundle(state, Path(rest[1]))
    if command == "build":
        (state / "build.json").write_text(json.dumps(rest))
        print("#1 building", file=sys.stderr)
        print(json.dumps({"name": "tools", "number": 2, "image": "sha256:tools"}))
        return 0
    if command == "image" and rest[0] == "build-steps":
        options = dict(zip(rest[1::2], rest[2::2], strict=True))
        steps = tomllib.loads(Path(options["--steps"]).read_text()).get("steps", [])
        name = options["--base"]
        if steps:
            key = hashlib.sha256(json.dumps([name, steps]).encode()).hexdigest()
            name = f"sha256:{key}"
        with (state / "steps.jsonl").open("a") as built:
            built.write(json.dumps({"base": options["--base"], "steps": steps}) + "\n")
        print(json.dumps({"image": name, "built": len(steps), "kept": 0}))
        return 0
    if command == "deploy":
        definition = tomllib.loads(Path(rest[0]).read_text())
        services = state / "services"
        services.mkdir(exist_ok=True)
        (services / definition["name"]).write_text(json.dumps(definition))
        print("{}")
        return 0
    if command == "workload":
        service = state / "services" / rest[1]
        if rest[0] == "rm":
            service.unlink()
        else:
            print(json.dumps({"revision": {"spec": json.loads(service.read_text())}}))
        return 0
    if command == "route":
        routes = state / "routes"
        routes.mkdir(exist_ok=True)
        if rest[0] == "rm":
            (routes / rest[1]).unlink()
        elif rest[0] == "put":
            target = {"kind": "service", "service": rest[rest.index("--service") + 1]}
            route = {"name": rest[1], "url": f"http://{rest[1]}.example"}
            route["spec"] = {"target": target}
            (routes / rest[1]).write_text(json.dumps(route))
            print(json.dumps(route))
        else:
            print(json.dumps([json.loads(p.read_text()) for p in routes.iterdir()]))
        return 0
    if command == "sleep":
        time.sleep(5)
        return 0
    if command == "inspect":
        print(json.dumps({"name": rest[0], "observed": {"kind": "running"}}))
        return 0
    if command == "exec":
        print(json.dumps({"kind": "exit", "outcome": {"kind": "code", "value": 0}}))
        return 0
    if command == "rm" and rest[0] == "missing":
        failure = {"failure": "not_found", "reason": "instance missing not found"}
        print(json.dumps(failure), file=sys.stderr)
        return 3
    if command in ("run", "rm", "stop"):
        return 0
    print(f"capsid: fake has no {command}", file=sys.stderr)
    return 2


def import_bundle(state, source):
    digest = hashlib.sha256()
    for path in sorted(source.rglob("*")):
        relative = path.relative_to(source).as_posix()
        mode = stat.S_IMODE(path.stat().st_mode)
        content = path.read_bytes() if path.is_file() else b""
        digest.update(f"{relative}\0{mode:o}\0{len(content)}\0".encode() + content)
    identity = digest.hexdigest()
    target = state / "bundles" / identity
    if not target.exists():
        shutil.copytree(source, target)
    print(json.dumps({"id": f"sha256:{identity}", "size_bytes": 0}))
    return 0


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, path, answer, forward=None):
        super().__init__(str(path), Handler)
        self.answer = answer
        # Sends a request to a durable on to the port that serves it.
        self.forward = forward
        # Shutting a server down waits for its next poll.
        threading.Thread(target=self.serve_forever, args=(0.01,), daemon=True).start()


class Handler(http.server.BaseHTTPRequestHandler):
    def address_string(self):
        return "local"

    def log_message(self, *_):
        pass

    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(length)
        if self.server.forward is not None and "/durables/" in self.path:
            status, headers, data = self.server.forward(self.headers, raw)
        else:
            body = json.loads(raw or b"null")
            path = urllib.parse.unquote(self.path.removeprefix("/v1/"))
            status, reply = self.server.answer(self.command, path, body)
            data = b"" if status == 204 else json.dumps(reply).encode()
            headers = {}
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_PUT = do_DELETE = do_POST


def missing(what):
    return 404, {"failure": "not_found", "reason": f"no {what}"}


class Daemon:
    """The function API, with a process for each attempt at a call."""

    def __init__(self, state):
        self.state = state
        self.functions = {}
        self.removed = {}
        self.calls = {}
        self.attempts = []
        self.refusals = 0
        self.parts = {}
        # What calls recorded, by call, kind, and name; messages by call and name.
        self.steps = {}
        self.messages = {}
        self.waiting = {}
        self.classes = {}
        self.removed_classes = []
        self.durable_port = None
        # Objects of kinds by kind and name, and what changed them, in order.
        self.objects = {}
        self.object_changes = []
        # The files of sandboxes, by path, for the `fs` route.
        self.files = {}
        self.modes = {}
        self.changed = threading.Condition()
        self.server = Server(state / "api.sock", self.answer, self.forward)

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def forward(self, headers, body):
        """A durable's call, sent to the port of the sandbox that serves its key."""
        connection = http.client.HTTPConnection(
            "127.0.0.1", self.durable_port, timeout=10
        )
        try:
            sent = {
                name: value for name, value in headers.items() if name.lower() != "host"
            }
            connection.request("POST", "/", body=body, headers=sent)
            response = connection.getresponse()
            data = response.read()
            kept = {
                name: value
                for name, value in response.getheaders()
                if name.lower()
                not in ("content-length", "connection", "date", "server")
            }
            return response.status, kept, data
        finally:
            connection.close()

    def file_operation(self, operation):
        """The `fs` route over a dictionary of paths, with listings a page of one."""
        files, path, op = self.files, operation.get("path"), operation["op"]
        done = 200, {"kind": "done"}

        def entry(path):
            name = path.rsplit("/", 1)[1]
            mode = self.modes.get(path, 0o644)
            return {
                "name": name,
                "kind": "file",
                "size": len(files[path]),
                "mode": mode,
            }

        if op == "write":
            if path not in files and not operation["create"]:
                return missing("file")
            current = b"" if operation["truncate"] else files.get(path, b"")
            data, offset = base64.b64decode(operation["data"]), operation["offset"]
            current = current.ljust(offset, b"\0")
            files[path] = current[:offset] + data + current[offset + len(data) :]
            return done
        if op == "remove" and path not in files and operation["missing_ok"]:
            return done
        if op in ("read", "stat", "set", "remove") and path not in files:
            return missing("file")
        if op == "read":
            start, whole = operation["offset"], files[path]
            data = whole[start : start + operation["length"]]
            end = start + len(data) >= len(whole)
            return 200, {
                "kind": "read",
                "data": base64.b64encode(data).decode(),
                "end": end,
            }
        if op == "stat":
            return 200, {"kind": "stat", "entry": entry(path)}
        if op == "list":
            names = sorted(
                key.rsplit("/", 1)[1]
                for key in files
                if key.rsplit("/", 1)[0] == path.rstrip("/")
            )
            after = operation.get("after")
            names = [name for name in names if after is None or name > after]
            reply = {
                "kind": "listed",
                "entries": [entry(f"{path}/{n}") for n in names[:1]],
            }
            if len(names) > 1:
                reply["next"] = names[0]
            return 200, reply
        if op == "set":
            self.modes[path] = operation["mode"]
        if op == "remove":
            del files[path]
        if op == "rename":
            files[operation["to"]] = files.pop(operation["from"])
        return done

    def durable_class(self, method, parts, body):
        if len(parts) == 1:
            self.classes[body["spec"]["name"]] = body["spec"]
            return 200, body["spec"]
        name = parts[1]
        if name not in self.classes:
            return missing("durable class")
        if len(parts) == 2:
            if method == "POST":
                self.classes[name] = body["spec"]
            return 200, {"spec": self.classes[name]}
        if parts[2] == "remove":
            self.removed_classes.append(self.classes.pop(name))
        elif parts[2] == "durables":
            return 200, []
        return 200, {"spec": body and body.get("spec")}

    def answer(self, method, path, body):
        with self.changed:
            if self.refusals:
                self.refusals -= 1
                return 503, {"failure": "busy", "reason": "no controller leads"}
        parts = path.split("/")
        if path == "runtimes":
            return 200, ["firecracker"]
        if parts[0] == "kinds":
            return self.custom_object(method, parts, body)
        if parts[0].startswith("events"):
            return self.object_events(parts[0])
        if parts[0] == "instances" and parts[-1] == "fs":
            return self.file_operation(body["operation"])
        if parts[0] == "durable-classes":
            return self.durable_class(method, parts, body)
        if path == "functions":
            name = body["spec"]["name"]
            self.functions[name] = {"id": str(uuid.uuid4()), **body}
            return 200, {"name": name}
        if parts[0] == "calls":
            call = self.calls.get(parts[1])
            return (200, call["record"]) if call else missing("call")
        if len(parts) == 2:
            return missing("function")
        _, target, action = parts
        if action == "answers":
            return 200, self.answers(body)
        if action == "stream":
            return 200, self.stream(body)
        if action == "parts":
            return 200, self.keep(body)
        if action == "result":
            outcome = self.calls[body["call"]]["outcome"]
            digest = outcome["value"]["parts"][body["index"]]
            return 200, {"data": self.parts[digest]}
        if action == "cancel":
            for call in body["calls"]:
                self.finish(call, {"kind": "cancelled"})
            return 200, None
        if action == "messages":
            with self.changed:
                key = (body["call"], body["name"])
                if (
                    key in self.messages
                    or (body["call"], "message", body["name"]) in self.steps
                ):
                    return 409, {"failure": "conflict", "reason": "a message is there"}
                self.messages[key] = body["value"]
                self.changed.notify_all()
            return 200, None
        function = self.functions.get(target)
        if function is None:
            return missing("function")
        if action == "remove":
            self.removed[target] = self.functions.pop(target)
        if action == "calls":
            return 200, self.submit(function, body)
        return 200, {"name": target}

    def keep(self, body):
        digest = hashlib.sha256(body["data"].encode()).hexdigest()
        self.parts[digest] = body["data"]
        return {"digest": digest}

    def stream(self, body):
        with self.changed:
            call = self.calls[body["call"]]
            call["confirmed"] = body["offset"]
            self.changed.notify_all()
            self.changed.wait_for(
                lambda: len(call["written"]) > body["offset"] or call["outcome"],
                body["wait_ms"] / 1000,
            )
            # Parts are cut anywhere.
            data = call["written"][body["offset"] : body["offset"] + 7]
            page = {"offset": body["offset"] + len(data), "attempt": "1"}
            page["data"] = base64.b64encode(data).decode()
            if not data and call["outcome"]:
                page["ended"] = {"call": body["call"], "outcome": call["outcome"]}
            return page

    def write(self, call, body):
        with self.changed:
            call = self.calls[call]
            call["written"] += base64.b64decode(body["data"])
            self.changed.notify_all()
            done = not body["ends"] or self.changed.wait_for(
                lambda: call["confirmed"] == len(call["written"]), 5
            )
            return {"offset": len(call["written"]), "done": bool(done)}

    def submit(self, function, body):
        for new in body["calls"]:
            record = {"id": new["id"], "function": function["id"]}
            self.calls[new["id"]] = {
                "record": record,
                "outcome": None,
                "written": b"",
                "confirmed": 0,
                **body,
            }
            threading.Thread(
                target=self.run, args=(function["spec"], new), daemon=True
            ).start()
        return {"function": function["id"], "revision": 1, "window": 3}

    def finish(self, call, outcome):
        with self.changed:
            if self.calls[call]["outcome"] is None:
                self.calls[call]["outcome"] = outcome
                self.changed.notify_all()

    def custom_object(self, method, parts, body):
        """The objects of one kind, with an event for each change."""
        kind, name = parts[1], parts[3] if len(parts) > 3 else None
        if name is None:
            return 200, [
                record
                for (owner, _), record in sorted(self.objects.items())
                if owner == kind
            ]
        current = self.objects.get((kind, name))
        if method == "GET":
            return (200, current) if current else missing("object")
        if parts[-1] == "remove":
            if current is None:
                return missing("object")
            del self.objects[(kind, name)]
            self.object_changes.append((kind, name, "removed"))
            return 200, current
        if body.get("if_revision") not in (None, (current or {}).get("revision")):
            return 409, {"failure": "conflict", "reason": "someone wrote first"}
        revision = (current or {}).get("revision", 0) + 1
        record = {
            "kind_name": kind,
            "name": name,
            "spec": body["spec"],
            "revision": revision,
        }
        self.objects[(kind, name)] = record
        self.object_changes.append((kind, name, "updated" if current else "created"))
        return 200, record

    def object_events(self, target):
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(target).query)
        after = int(query.get("after", ["0"])[0])
        events = [
            {"sequence": sequence, "name": f"{kind}/{name}", "change": change}
            for sequence, (kind, name, change) in enumerate(self.object_changes, 1)
            if sequence > after
        ]
        return 200, {
            "events": events,
            "next": len(self.object_changes),
            "truncated": False,
        }

    def answers(self, body):
        with self.changed:
            for call in body["received"]:
                self.calls.pop(call, None)

            def ended():
                return [
                    call
                    for call in body["calls"]
                    if call not in self.calls or self.calls[call]["outcome"]
                ]

            if body["calls"]:
                self.changed.wait_for(ended, body["wait_ms"] / 1000)
            return [
                {"call": call, "outcome": self.calls.get(call, {}).get("outcome")}
                for call in ended()
            ]

    def run(self, spec, new):
        outcome, failures = None, 0
        while failures <= spec["retries"]:
            outcome, final = self.attempt(spec, new, failures + 1)
            if outcome == "suspended":
                self.sleep(new["id"])
                continue
            failures += 1
            if final:
                break
        self.finish(new["id"], outcome)

    def sleep(self, call):
        """Wait until a suspended call is due."""
        with self.changed:
            kind, name, until = self.waiting[call]
            self.changed.wait_for(
                lambda: kind == "message" and (call, name) in self.messages,
                max(0, until - time.time()),
            )

    def step(self, call, kind, name, body):
        """What a call's attempt reads or records under a name."""
        key = (call, kind, name)
        now = time.time()
        with self.changed:
            found = self.steps.get(key)
            if kind == "steps":
                if body is not None and found is None:
                    self.steps[key] = body
                    return 200, None
                return 200, found
            if kind == "sleeps":
                until = found or now + body["ms"] / 1000
                self.steps[key] = until
                if now < until:
                    self.waiting[call] = ("sleep", name, until)
                return 200, {"until": round(until * 1000), "done": now >= until}
            if found is not None and found[0] != "receiving":
                return 200, found[1]
            until = found[1] if found else now + body["timeout_ms"] / 1000
            if (call, name) in self.messages:
                value = self.messages.pop((call, name))
                receipt = {"kind": "message", "value": value}
            elif now >= until:
                receipt = {"kind": "timed_out"}
            else:
                self.steps[key] = ("receiving", until)
                self.waiting[call] = ("message", name, until)
                return 200, {"kind": "waiting", "until": round(until * 1000)}
            self.steps[key] = ("ended", receipt)
            return 200, receipt

    def attempt(self, spec, new, number):
        directory = Path(tempfile.mkdtemp(dir=self.state))
        self.attempts.append(spec["name"])
        told = []

        def answer(method, path, body):
            if path == "self":
                return 200, {}
            if path.startswith(f"calls/{new['id']}/") and path.count("/") == 3:
                _, _, kind, name = path.split("/")
                if kind in ("steps", "sleeps", "messages"):
                    return self.step(new["id"], kind, name, body)
            if path == "calls/next":
                if told:
                    return 200, "stop"
                told.append(None)
                work = {"call": new["id"], "attempt": number, "input": new["input"]}
                work["stream"] = new.get("stream", False)
                return 200, {"call": {**work, "timeout_ms": spec["timeout_ms"]}}
            if path == f"calls/{new['id']}/stream":
                return 200, self.write(new["id"], body)
            if path.startswith(f"calls/{new['id']}/input/"):
                digest = new["input"]["parts"][int(path.split("/")[-1])]
                return 200, {"data": self.parts[digest]}
            if path == "call-parts":
                return 200, self.keep(body)
            if path == f"calls/{new['id']}":
                told.append(body)
                return 200, None
            called = path.split("/")[1]
            allowed = called in spec["functions"] or path.endswith(
                ("/answers", "/cancel", "/messages")
            )
            return self.answer(method, path, body) if allowed else missing("function")

        server = Server(directory / "s", answer, self.forward)
        [mount] = spec["bundles"]
        code = self.state / "bundles" / mount["bundle"].removeprefix("sha256:")
        environment = {
            name: value.replace(mount["target"], str(code))
            for name, value in spec["environment"].items()
        }
        if new.get("parameters"):
            environment["CAPSID_PARAMETERS"] = json.dumps(new["parameters"])
        environment |= {
            "PATH": os.environ["PATH"],
            "CAPSID_SOCKET": str(directory / "s"),
            # One that a test left running writes nothing while the test ends.
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        try:
            process = subprocess.run(
                [sys.executable, *spec["argv"][1:]],
                cwd=code,
                env=environment,
                capture_output=True,
                timeout=spec["timeout_ms"] / 1000 if spec["timeout_ms"] < 1000 else 60,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return {"kind": "timed_out", "timeout_ms": spec["timeout_ms"]}, False
        finally:
            server.shutdown()
            server.server_close()
        if len(told) < 2:
            reason = f"its sandbox exited with {process.returncode}"
            return {"kind": "failed", "reason": reason}, False
        report = told[1]
        if report["verdict"] == "suspended":
            return "suspended", False
        if report["verdict"] == "returned":
            return {"kind": "returned", "value": report["payload"]}, True
        raised = {"kind": "raised", "error": report["payload"]}
        return raised, report["verdict"] == "fatal"


class Agent:
    """The storage that a durable sandbox's guest agent serves, in one SQLite database."""

    def __init__(self, path):
        self.database = sqlite3.connect(":memory:", check_same_thread=False)
        self.kv = {}
        self.alarm = None
        self.lock = threading.Lock()
        self.server = Server(path, self.answer)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.database.close()

    def answer(self, method, path, body):
        with self.lock:
            if path == "storage/sql":
                return 200, {"results": [self.run(item) for item in body["statements"]]}
            if path == "alarm":
                if method == "GET":
                    return 200, {"time": self.alarm}
                self.alarm = body["time"] if method == "PUT" else None
                return 204, None
            key = path.removeprefix("storage/kv/")
            if method == "GET":
                return (200, self.kv[key]) if key in self.kv else missing("key")
            if method == "PUT":
                self.kv[key] = body
                return 204, None
            return 200, {"deleted": self.kv.pop(key, None) is not None}

    def run(self, statement):
        def value(item):
            if isinstance(item, dict):
                return base64.b64decode(item["blob"])
            return item

        def shown(item):
            if isinstance(item, bytes):
                return {"blob": base64.b64encode(item).decode()}
            return item

        cursor = self.database.execute(
            statement["sql"], [value(item) for item in statement.get("params", [])]
        )
        columns = [column[0] for column in cursor.description or []]
        rows = [[shown(item) for item in row] for row in cursor.fetchall()]
        self.database.commit()
        return {"columns": columns, "rows": rows}


def end_api(cli):
    if cli._api is not None:
        cli._api.stdin.close()
        cli._api.stdout.close()
        cli._api.wait()


class Sdk(unittest.TestCase):
    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix="capsid-sdk-"))
        self.state = self.directory / "state"
        self.state.mkdir()
        self.daemon = Daemon(self.state)
        binary = self.directory / "capsid"
        binary.write_text(
            f'#!/bin/sh\nexec "{sys.executable}" "{Path(__file__).resolve()}" '
            'fake-capsid "$@"\n'
        )
        binary.chmod(0o755)
        self.project = self.directory / "project"
        self.project.mkdir()
        self.environment = {**os.environ, "CAPSID": str(binary)}
        self.environment["FAKE_CAPSID_STATE"] = str(self.state)
        self.saved = dict(os.environ)
        os.environ.update(self.environment)
        sys.path.insert(0, str(self.project))
        self.cli = capsidpy.Cli()
        capsidpy.Cli._default = self.cli

    def tearDown(self):
        end_api(self.cli)
        self.daemon.close()
        sys.path.remove(str(self.project))
        for module in ("tasks", "packages", "classes", "steps", "rooms"):
            sys.modules.pop(module, None)
        os.environ.clear()
        os.environ.update(self.saved)
        shutil.rmtree(self.directory)

    def module(self, name, source):
        (self.project / f"{name}.py").write_text(textwrap.dedent(source))
        return __import__(name)

    def commands(self):
        lines = (self.state / "calls.jsonl").read_text().splitlines()
        return [json.loads(line) for line in lines]

    def test_objects_of_a_kind_are_applied_read_and_watched(self):
        databases = capsidpy.objects("postgres")
        created = databases.apply("main", {"version": "16"})
        self.assertEqual(created["revision"], 1)
        databases.apply("main", {"version": "17"}, if_revision=1)
        with self.assertRaises(capsidpy.Conflict):
            databases.apply("main", {"version": "16"}, if_revision=1)
        capsidpy.objects("cache").apply("main", {})
        self.assertEqual(databases.get("main")["spec"], {"version": "17"})
        self.assertEqual([record["name"] for record in databases.list()], ["main"])
        databases.remove("main")
        with self.assertRaises(capsidpy.NotFound):
            databases.get("main")
        changes = databases.watch()
        seen = [(next(changes)["change"]) for _ in range(3)]
        self.assertEqual(seen, ["created", "updated", "removed"])

    def test_in_a_sandbox_api_calls_go_through_the_guest_api(self):
        asked = []

        def answer(method, path, body):
            asked.append((method, path))
            return 200, {"name": "main", "spec": {}}

        guest = Server(self.directory / "guest.sock", answer)
        try:
            os.environ["CAPSID_SOCKET"] = str(self.directory / "guest.sock")
            capsidpy.objects("postgres", cli=capsidpy.Cli()).get("main")
            # Credentials lead elsewhere, from an argument or the environment.
            named = capsidpy.Cli(credentials="credentials.json")
            self.addCleanup(end_api, named)
            self.assertEqual(capsidpy.objects("cache", cli=named).list(), [])
            with mock.patch.dict(os.environ, CAPSID_CREDENTIALS="credentials.json"):
                self.assertEqual(capsidpy.objects("cache").list(), [])
                client = capsidpy.call._client(None)
                self.assertIs(client, self.cli.client())
        finally:
            guest.shutdown()
            guest.server_close()
        self.assertEqual(asked, [("GET", "api/kinds/postgres/objects/main")])

    def test_an_operator_reconciles_the_objects_of_its_kind(self):
        counter = {
            "id": "a",
            "name": "one",
            "spec": {"count": 3},
            "revision": 4,
            "finalizers": [],
            "removing_since": None,
        }
        asked = []
        written = []
        stop = threading.Event()

        def answer(method, path, body):
            if path == "kinds/counter/work":
                asked.append(body)
                if len(asked) > 1:
                    stop.wait(0.05)
                objects = [counter] if len(asked) == 1 else []
                work = {"held": True, "objects": objects, "next": 7, "more": False}
                return 200, work | {"resync_every_ms": 600_000}
            written.append((path, body))
            if len(written) == 2:
                stop.set()
            return 200, counter

        def reconcile(found, ctx):
            ctx.finalize("counter")
            ctx.status({"count": found["spec"]["count"]})

        guest = Server(self.directory / "guest.sock", answer)
        client = capsidpy.Client(str(self.directory / "guest.sock"))
        try:
            capsidpy.operator("counter", reconcile, client=client, stop=stop)
        finally:
            guest.shutdown()
            guest.server_close()
        objects = "kinds/counter/objects/a"
        self.assertEqual(
            written,
            [
                (f"{objects}/status", {"status": {"count": 3}, "if_revision": 4}),
                (f"{objects}/finalizer", {"name": "counter", "held": True}),
            ],
        )
        self.assertTrue(asked[0]["all"])
        self.assertEqual(asked[1]["after"], 7)

    def test_an_operator_tries_again_when_its_own_code_finds_nothing(self):
        found = {"id": "a", "name": "one", "spec": {}, "revision": 1}
        asked, runs = [], []
        stop = threading.Event()

        def answer(method, path, body):
            asked.append(path)
            objects = [found] if len(asked) == 1 else []
            work = {"held": True, "objects": objects, "next": 1, "more": False}
            return 200, work | {"resync_every_ms": 600_000}

        def reconcile(found, ctx):
            runs.append(found["name"])
            if len(runs) == 2:
                stop.set()
            raise capsidpy.NotFound("no such child")

        guest = Server(self.directory / "guest.sock", answer)
        self.addCleanup(guest.server_close)
        self.addCleanup(guest.shutdown)
        client = capsidpy.Client(str(self.directory / "guest.sock"))
        with mock.patch.object(sys.modules["capsidpy.operator"], "RETRY_DELAY", 0.01):
            with contextlib.redirect_stderr(io.StringIO()) as said:
                capsidpy.operator("counter", reconcile, client=client, stop=stop)
        self.assertEqual(runs, ["one", "one"])
        self.assertIn("reconciling counter/one failed", said.getvalue())

    def test_failures_raise_the_class_of_their_category(self):
        with self.assertRaises(capsidpy.NotFound) as missing:
            self.cli.output("rm", "missing")
        self.assertEqual(missing.exception.reason, "instance missing not found")
        self.assertIsNone(missing.exception.status)
        refused = capsidpy.errors.from_body(
            b'{"failure": "conflict", "reason": "stale", "next": 4}', 409
        )
        self.assertIsInstance(refused, capsidpy.Conflict)
        self.assertEqual((refused.status, refused.details), (409, {"next": 4}))
        proxied = capsidpy.errors.from_body(b"bad gateway", 503)
        self.assertIsInstance(proxied, capsidpy.Busy)
        self.assertEqual(proxied.reason, "bad gateway")
        self.assertIsInstance(
            capsidpy.errors.from_body(b'{"failure": "new_one", "reason": "?"}'),
            capsidpy.Internal,
        )

    def test_a_sandbox_asks_for_a_standby(self):
        create = partial(capsidpy.Sandbox.create, "base", cli=self.cli)
        create()
        create(standby="asleep")
        create(standby="always", standby_every=300)
        plain, asleep, always = (
            command for command in self.commands() if command[0] == "run"
        )
        self.assertNotIn("--standby", plain)
        self.assertEqual(asleep[asleep.index("--standby") + 1], "asleep")
        self.assertNotIn("--standby-every", asleep)
        start = always.index("--standby")
        self.assertEqual(
            always[start : start + 4],
            ["--standby", "always", "--standby-every", "300000ms"],
        )

    def test_a_sandboxs_files_are_read_and_written_in_pieces(self):
        box = capsidpy.Sandbox(self.cli, "box", workdir="/root")
        data = bytes(range(256)) * (5 * 1024)
        box.fs.write("blob", data)
        self.assertEqual(box.fs.read("/root/blob"), data)
        self.assertEqual(box.fs.read("blob", offset=256, length=3), bytes([0, 1, 2]))
        box.fs.write("blob", "tail", append=True)
        self.assertEqual(box.fs.stat("blob")["size"], len(data) + 4)
        box.fs.chmod("blob", 0o600)
        self.assertEqual(box.fs.stat("blob")["mode"], 0o600)
        box.fs.write("notes", "one")
        box.fs.write("notes", "x")
        self.assertEqual(box.fs.read("notes"), b"x")
        names = [entry["name"] for entry in box.fs.list()]
        self.assertEqual(names, ["blob", "notes"])
        box.fs.rename("notes", "/root/kept")
        with self.assertRaises(capsidpy.NotFound):
            box.fs.read("notes")
        box.fs.remove("blob")
        box.fs.remove("blob", missing_ok=True)
        with self.assertRaises(capsidpy.NotFound):
            box.fs.remove("blob")

    def test_a_remote_call_returns_the_value_and_the_function_goes(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            self.assertEqual(tasks.add.remote(2, 3), 5)
            name = tasks.add.deployed_name
            self.assertRegex(name, "^tests-add-[0-9a-f]{8}$")
            self.assertIn(name, self.daemon.functions)
        self.assertEqual(tasks.add(2, 3), 5)
        self.assertEqual(self.daemon.functions, {})
        spec = self.daemon.removed[name]["spec"]
        self.assertTrue(self.daemon.removed[name]["lease_ms"])
        self.assertEqual(spec["image"], options.DEFAULT_IMAGE)
        self.assertEqual(spec["environment"]["CAPSID_FUNCTION"], "tasks:add")
        # The result of `remote` is gone once its caller has it.
        self.assertEqual(self.daemon.calls, {})
        commands = [command[:2] for command in self.commands()]
        self.assertEqual(commands[2], ["image", "build-steps"])
        self.assertEqual(
            [command[0] for command in commands], ["bundle", "api", "image"]
        )

    def test_a_remote_exception_is_raised_with_its_remote_traceback(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run(), self.assertRaises(ValueError) as raised:
            tasks.fail.remote("broken input")
        self.assertEqual(str(raised.exception), "broken input")
        notes = "".join(getattr(raised.exception, "__notes__", []))
        self.assertIn("raise ValueError(message)", notes)

    def test_arguments_and_results_have_a_limit(self):
        tasks = self.module("tasks", TASKS)
        data = os.urandom(512 * 1024)
        with tasks.app.run():
            self.assertEqual(tasks.size.remote(data), len(data))
            # Larger ones travel in parts.
            data = os.urandom(5 << 19)
            self.assertEqual(tasks.size.remote(data), len(data))
            self.assertEqual(len(self.daemon.parts), 3)
            self.assertEqual(tasks.large.remote(3), bytes(3 << 20))
            with self.assertRaisesRegex(ValueError, "at most 100 MiB"):
                tasks.size.remote(bytes(101 << 20))
            with self.assertRaisesRegex(ValueError, "at most 100 MiB"):
                tasks.large.remote(101)

    def test_a_failed_call_runs_again_up_to_its_retries(self):
        tasks = self.module("tasks", TASKS)
        counter = self.directory / "counter"
        with tasks.app.run():
            self.assertEqual(tasks.flaky.remote(str(counter), 2), 3)
            counter.unlink()
            with self.assertRaises(RuntimeError):
                tasks.flaky.remote(str(counter), 3)
        self.assertEqual(len(self.daemon.attempts), 6)

    def test_ends_without_a_value_say_why(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            with self.assertRaisesRegex(capsidpy.TimedOut, "longer than 0.5 s"):
                tasks.slow.remote()
            with self.assertRaises(capsidpy.RemoteError) as raised:
                tasks.unsent.remote()
        self.assertEqual(raised.exception.kind, "capsidpy.Failed")
        self.assertIn("exited with 3", str(raised.exception))

    def test_a_different_python_minor_version_is_refused_without_retries(self):
        tasks = self.module("tasks", TASKS)
        saved = app_module.PYTHON
        app_module.PYTHON = "3.0"
        try:
            with tasks.app.run(), self.assertRaises(capsidpy.RemoteError) as raised:
                tasks.flaky.remote(str(self.directory / "counter"), 0)
        finally:
            app_module.PYTHON = saved
        self.assertEqual(raised.exception.kind, "capsidpy.VersionMismatch")
        self.assertEqual(len(self.daemon.attempts), 1)

    def test_spawn_map_and_classes_from_the_module(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            call = tasks.add.spawn(4, 5)
            self.assertEqual(call.get(), 9)
            self.assertEqual(call.get(), 9)
            again = capsidpy.Call(call.id)
            self.assertEqual(again.get(timeout=5), 9)
            self.assertTrue(again.done())
            sizes = tasks.size.map(b"x" * count for count in range(10))
            self.assertEqual(list(sizes), list(range(10)))
            unordered = tasks.size.map([b"a", b"bb", b"ccc"], order=False)
            self.assertEqual(sorted(unordered), [1, 2, 3])
            self.assertEqual(list(tasks.size.map([])), [])
            point = tasks.point.remote(1, 2)
            self.assertEqual((type(point), point.x, point.y), (tasks.Point, 1, 2))
        self.assertEqual(list(self.daemon.calls), [call.id])

    def test_a_map_ends_at_the_first_exception_or_yields_it(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            results = list(tasks.size.map([b"a", 3, b"bb"], return_exceptions=True))
            self.assertEqual([results[0], results[2]], [1, 2])
            self.assertIsInstance(results[1], TypeError)
            with self.assertRaises(TypeError):
                list(tasks.size.map([3, *[b"a"] * 8]))
        outcomes = [call["outcome"]["kind"] for call in self.daemon.calls.values()]
        self.assertNotIn(None, outcomes)

    def test_cancel_and_a_timeout_of_the_caller(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            call = tasks.slow.spawn()
            with self.assertRaisesRegex(capsidpy.TimedOut, "still going"):
                call.get(timeout=0.05)
            call.cancel()
            with self.assertRaises(capsidpy.RemoteError) as raised:
                call.get()
        self.assertEqual(raised.exception.kind, "capsidpy.Cancelled")

    def test_functions_call_functions_from_their_sandbox(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            self.assertEqual(tasks.total.remote([1, 2, 3]), 106)

    def test_requests_go_again_while_no_controller_leads(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            self.daemon.refusals = 2
            self.assertEqual(tasks.add.remote(1, 2), 3)

    def test_deployed_functions_are_called_by_name(self):
        tasks = self.module("tasks", TASKS)
        with self.assertRaisesRegex(RuntimeError, "deploy the app first"):
            tasks.add.remote(1, 2)
        tasks.app.deploy()
        self.assertNotIn("lease_ms", self.daemon.functions["tests-add"])
        found = capsidpy.Function.lookup("tests", "add")
        self.assertEqual(found.remote(20, 3), 23)
        with self.assertRaises(TypeError):
            found(1, 2)
        with self.assertRaises(capsidpy.CapsidError):
            capsidpy.Function.lookup("tests", "absent").remote()

    def test_json_calls_come_back_as_json(self):
        tasks = self.module("tasks", TASKS)
        tasks.app.deploy()
        arguments = json.dumps({"args": [1], "kwargs": {"right": 2}}).encode()
        payload = {"format": "json", "data": base64.b64encode(arguments).decode()}
        call = str(uuid.uuid4())
        body = {"calls": [{"id": call, "input": payload}]}
        self.cli.client().call("POST", "/functions/tests-add/calls", body=body)
        self.assertEqual(capsidpy.Call(call).get(), 3)
        value = self.daemon.calls[call]["outcome"]["value"]
        self.assertEqual(
            (value["format"], base64.b64decode(value["data"])), ("json", b"3")
        )

    def test_plain_results_are_json_and_others_keep_their_type(self):
        from capsidpy.remote import _value
        from capsidpy.runner import _returned

        deep = []
        deep.append(deep)
        plain = [None, True, 1.5, "é", {"a": [1, {"b": "c"}]}]
        for value in (plain, (1, 2), {1: 2}, float("inf"), "\ud800", b"bytes"):
            payload = _returned("pickle", value)
            self.assertEqual(payload["format"], "json" if value is plain else "pickle")
            self.assertEqual(_value(payload), value)
        self.assertEqual(_returned("pickle", deep)["format"], "pickle")

    def test_options_reach_the_function_and_schedules_only_stay(self):
        app = capsidpy.App("nightly", labels={"pool": "batch"}, cli=self.cli)
        other = capsidpy.Function.lookup("other", "helper")
        app.calls = (other,)
        module = self.module("tasks", TASKS)
        app.function(
            schedule="0 3 * * *",
            timezone="Europe/Paris",
            reuse=True,
            calls_per_sandbox=4,
            warm=1,
            secrets={"KEY": "api-key"},
        )(module.add.function)
        with app.run():
            [temporary] = self.daemon.functions.values()
            self.assertNotIn("schedule", temporary["spec"])
        app.deploy()
        spec = self.daemon.functions["nightly-add"]["spec"]
        self.assertEqual(
            spec["schedule"],
            {"cron": "0 3 * * *", "timezone": "Europe/Paris", "concurrency": "skip"},
        )
        self.assertEqual(spec["functions"], ["nightly-add", "other-helper"])
        self.assertEqual(spec["placement"], {"labels": {"pool": "batch"}})
        self.assertEqual(spec["secrets"], {"environment": {"KEY": "api-key"}})
        self.assertEqual(
            (spec["reuse"], spec["calls_per_sandbox"], spec["warm"]), (True, 4, 1)
        )
        self.assertEqual(spec["environment"]["CAPSID_CALLS"], "4")
        with self.assertRaises(ValueError):
            app.function(timezone="UTC")
        with self.assertRaisesRegex(TypeError, "no option 'cpu'"):
            app.function(cpu=2)
        with self.assertRaisesRegex(TypeError, "no option 'gpu'"):
            app.durable(gpu="any")

    def test_an_endpoint_is_a_service_that_may_call_the_functions(self):
        module = self.module("tasks", TASKS)
        declared = module.app.endpoint(
            port=9000, min=0, max=3, concurrency=8, env={"QUOTED": 'a "b"'}
        )(module.add.function)
        module.app._prepare()
        definition = tomllib.loads(declared._definition())
        self.assertIsInstance(declared, endpoint.Endpoint)
        self.assertEqual(definition["kind"], "service")
        self.assertEqual(definition["exposed_ports"], [9000])
        scaled = definition["autoscale"]
        self.assertEqual((scaled["min_replicas"], scaled["max_replicas"]), (0, 3))
        self.assertEqual(scaled["source"]["concurrency_per_replica"], 8)
        self.assertNotIn("--access", declared._route())
        with self.assertRaises(ValueError):
            module.app.endpoint(min=2, max=1)
        self.assertEqual(definition["environment"]["QUOTED"], 'a "b"')
        self.assertIn("tests-size", definition["functions"])

    def test_a_temporary_endpoint_leaves_the_deployed_one_alone(self):
        module = self.module("tasks", TASKS)
        serve = module.app.endpoint(min=0, public=True, env={"FACE": "\U0001f642"})(
            module.add.function
        )
        urls = module.app.deploy()
        self.assertEqual(serve.workload, "tests-add")
        # Its routes start as those of `tests` do.
        other = capsidpy.App("tests-admin")
        other.endpoint(min=0, public=True)(module.size.function)
        other.deploy()
        with module.app.run():
            self.assertRegex(serve.workload, "^tests-add-[0-9a-f]{8}$")
            self.assertEqual(capsidpy.App.lookup("tests"), urls)
        self.assertEqual(capsidpy.App.lookup("tests"), urls)
        self.assertEqual(urls, {"add": "http://tests-add.example"})
        [service] = (self.state / "services").glob("tests-add*")
        environment = json.loads(service.read_text())["environment"]
        self.assertEqual(environment["FACE"], "\U0001f642")

    def test_a_command_that_takes_too_long_is_a_failure_of_capsid(self):
        with self.assertRaisesRegex(capsidpy.TimedOut, "took over 0.05 s"):
            self.cli.output("sleep", timeout=0.05)

    def test_a_reply_that_breaks_off_is_a_dropped_connection(self):
        path = self.directory / "broken.sock"
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(str(path))
        listener.listen()
        self.addCleanup(listener.close)

        def answer():
            for reply in (
                b"",
                *[b"HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\nhalf"] * 3,
            ):
                connection, _ = listener.accept()
                connection.recv(4096)
                connection.sendall(reply)
                connection.close()

        threading.Thread(target=answer, daemon=True).start()
        client = capsidpy.Client(str(path))
        for _ in range(2):
            with self.assertRaises(ConnectionError):
                client.call("GET", "/self")
        with self.assertRaises(ConnectionError):
            capsidpy.Bucket("b", client=client).get("key")
        with self.assertRaises(ConnectionError):
            capsidpy.Bucket("b", client=client).download(
                "key", str(self.directory / "file")
            )

    def test_a_lookup_in_a_sandbox_keeps_the_cli_it_was_given(self):
        os.environ["CAPSID_SOCKET"] = str(self.directory / "guest.sock")
        for found in (capsidpy.Function, capsidpy.Class):
            self.assertIs(found.lookup("a", "b", cli=self.cli)._cli, self.cli)
            self.assertIsNone(found.lookup("a", "b")._cli)
        tasks = self.module("tasks", TASKS)
        tasks.app._cli = self.cli
        self.assertIsNone(tasks.add._cli)

    def test_unchanged_code_keeps_its_bundle_and_skips_unwanted_files(self):
        tasks = self.module("tasks", TASKS)
        (self.project / ".venv").mkdir()
        (self.project / ".venv/lib.py").write_text("x = 1\n")
        (self.project / "data.bin").write_bytes(b"0" * (bundle_limit() + 1))
        with self.assertWarns(UserWarning), tasks.app.run():
            first = tasks.app._code
        with self.assertWarns(UserWarning), tasks.app.run():
            self.assertEqual(tasks.app._code, first)
        stored = self.state / "bundles" / first.removeprefix("sha256:")
        self.assertTrue((stored / "tasks.py").exists())
        self.assertTrue((stored / ".capsid-sdk/capsidpy/runner.py").exists())
        self.assertFalse((stored / ".venv").exists())
        self.assertFalse((stored / "data.bin").exists())

    def test_an_image_hands_its_steps_to_the_cli(self):
        packages = self.module("packages", PACKAGES)
        with packages.app.run():
            self.assertEqual(packages.version.remote(), "installed")
            self.assertEqual(packages.plain.remote(), "plain")
            self.assertEqual(packages.built.remote(), "built")
            specs = {spec["spec"]["image"] for spec in self.daemon.functions.values()}
        lines = (self.state / "steps.jsonl").read_text().splitlines()
        builds = [json.loads(line) for line in lines]
        self.assertEqual(
            {build["base"] for build in builds}, {"base:1", "sha256:tools"}
        )
        self.assertEqual(
            json.loads((self.state / "build.json").read_text()),
            [
                *("--tag", "tools", "--egress", "public", "--target", "run"),
                *("--build-arg", "A=1", "--secret", "token=hub", "tools"),
            ],
        )
        self.assertEqual(len({json.dumps(build["steps"]) for build in builds}), 3)
        self.assertEqual(len(specs), 3)
        self.assertTrue(all(spec.startswith("sha256:") for spec in specs))
        longest = max(builds, key=lambda build: len(build["steps"]))["steps"]
        self.assertTrue(longest[0]["run"].endswith(" pkg-b==2"))
        self.assertEqual(longest[0]["egress"], "public")
        self.assertEqual(longest[1]["run"], "make model")
        self.assertEqual(longest[1]["gpu"], "any")
        self.assertEqual(longest[1]["secrets"], {"TOKEN": "hub"})

    def test_an_object_has_its_parameters_and_only_marked_methods(self):
        classes = self.module("classes", CLASSES)
        with classes.app.run():
            model = classes.Model()
            self.assertEqual(model.describe.remote("a", end="b"), ["7b", 2, "ab"])
            large = classes.Model(size="70b", layers=8)
            self.assertEqual(large.describe.remote("a"), ["70b", 8, "a"])
            self.assertEqual(list(model.later.map(["x", "y"])), ["x", "y"])
            [spec] = [
                deployed["spec"]
                for name, deployed in self.daemon.functions.items()
                if "model" in name
            ]
        self.assertTrue(spec["reuse"])
        self.assertEqual(spec["runtime"], "firecracker")
        self.assertEqual(
            spec["datasets"],
            [{"dataset": "weights", "target": "/models", "version": 3}],
        )
        # Spelling out a default asks for the same sandboxes.
        self.assertEqual(classes.Model(size="7b")._given, {})
        with self.assertRaises(AttributeError):
            model.hidden  # noqa: B018
        with self.assertRaises(TypeError):
            classes.Model(color="red")

    def runner(self, name, calls, *, together=1, grace=2, timeout=60, batch=""):
        """A runner that gets `calls`, each a method and its arguments."""
        from capsidpy.remote import _input

        classes = self.module("classes", CLASSES)
        work = [
            {
                "call": str(index),
                "attempt": 1,
                "timeout_ms": round(timeout * 1000),
                "input": _input(args, {}, method),
            }
            for index, (method, *args) in enumerate(calls)
        ]
        reports, ended = {}, threading.Event()

        def answer(method, path, body):
            if path == "self":
                return 200, {}
            if path == "calls/next":
                if work:
                    return 200, {"call": work.pop(0)}
                if len(reports) == len(calls):
                    return 200, "stop"
                ended.wait(0.05)
                return 200, "wait"
            reports[path.removeprefix("calls/")] = body
            return 200, None

        server = Server(self.directory / "guest", answer)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        process = subprocess.Popen(
            [sys.executable, "-m", "capsidpy.runner"],
            cwd=self.project,
            env={
                "PATH": os.environ["PATH"],
                "PYTHONPATH": f"{SDK}:{self.project}",
                "CAPSID_SOCKET": str(self.directory / "guest"),
                "CAPSID_FUNCTION": f"{classes.__name__}:{name}",
                "CAPSID_CALLS": str(together),
                "CAPSID_STOP_GRACE": str(grace),
                "CAPSID_BATCH": batch,
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(process.kill)
        return process, work, reports

    def test_a_call_that_takes_too_long_ends_alone(self):
        for together in (1, 4):
            with self.subTest(together=together):
                calls = [("wait_async", 30), ("spin",), ("wait", 0.1)]
                if together == 1:
                    calls.append(("wait", 30))
                process, _, reports = self.runner(
                    "Model", calls, together=together, timeout=0.5
                )
                output, errors = process.communicate(timeout=20)
                self.assertEqual(process.returncode, 0, errors)
                self.assertEqual(output, "closed\n")
                verdicts = [reports[str(n)]["verdict"] for n in range(len(calls))]
                expected = ["timed_out", "timed_out", "returned", "timed_out"]
                self.assertEqual(verdicts, expected[: len(calls)])
                shutil.rmtree(self.project / "__pycache__", ignore_errors=True)
                sys.modules.pop("classes")
                (self.directory / "guest").unlink()

    def test_a_sandbox_that_stops_finishes_or_gives_back_its_calls(self):
        for together in (1, 2):
            with self.subTest(together=together):
                calls = [("wait", 30), ("wait", 0.8)][:together]
                process, work, reports = self.runner(
                    "Model", calls, together=together, grace=3
                )
                deadline = time.monotonic() + 20
                while work and time.monotonic() < deadline:
                    time.sleep(0.01)
                time.sleep(0.3)
                process.terminate()
                started = time.monotonic()
                output, errors = process.communicate(timeout=20)
                self.assertLess(time.monotonic() - started, 3, errors)
                self.assertEqual((process.returncode, output), (0, "closed\n"), errors)
                self.assertEqual(reports["0"], {"verdict": "handed_back"})
                if together == 2:
                    self.assertEqual(reports["1"]["verdict"], "returned")
                sys.modules.pop("classes")
                (self.directory / "guest").unlink()

    def test_a_generator_streams_or_returns_a_list(self):
        classes = self.module("classes", CLASSES)
        with classes.app.run():
            model = classes.Model()
            self.assertEqual(list(model.count.stream(3)), [0, 1, 2, {1, 2}])
            self.assertEqual(model.count.remote(2), [0, 1, {1, 2}])
            self.assertEqual(list(model.count_async.stream(3)), ["", "x", "xx"])
            self.assertEqual(list(model.describe.stream("a")), [["7b", 2, "a"]])
            with self.assertRaises(TypeError):
                list(model.describe.stream())

    def test_a_batch_has_one_result_for_each_call(self):
        calls = [(None, number) for number in (2, 3, 4, 6, 8, 13, 10)]
        process, _, reports = self.runner("halves", calls, together=8, batch="4:0.2")
        output, errors = process.communicate(timeout=20)
        self.assertEqual(process.returncode, 0, errors)
        verdicts = [reports[str(n)]["verdict"] for n in range(len(calls))]
        expected = ["returned"] * 7
        expected[1] = expected[5] = "raised"
        self.assertEqual(verdicts, expected)
        self.assertEqual(
            base64.b64decode(reports["6"]["payload"]["data"]), b"5", reports["6"]
        )
        sizes = [int(line.split()[-1]) for line in output.splitlines()]
        # The second batch has the bad call, so its calls run again alone.
        self.assertEqual(sizes, [4, 3, 1, 1, 1])

    def test_a_batch_is_for_one_method(self):
        calls = [("double", 1), ("triple", 1), ("double", 2), ("triple", 2)]
        process, _, reports = self.runner("Pairs", calls, together=4, batch="4:1")
        _, errors = process.communicate(timeout=20)
        values = [
            json.loads(base64.b64decode(reports[str(n)]["payload"]["data"]))
            for n in range(4)
        ]
        self.assertEqual(values, [[2, 2], [3, 2], [4, 2], [6, 2]], errors)

    def test_a_failed_setup_is_reported_with_its_traceback(self):
        process, _, reports = self.runner("Broken", [("run",)])
        _, errors = process.communicate(timeout=20)
        self.assertEqual(process.returncode, 1)
        self.assertIn("no weights here", errors)
        self.assertIn("in load", reports["setup-failed"]["error"])
        self.assertNotIn("0", reports)

    def test_steps_run_once_and_a_call_waits_without_its_sandbox(self):
        steps = self.module("steps", STEPS)
        counter = self.directory / "counter"
        with steps.app.run():
            call = steps.order.spawn(str(counter))
            deadline = time.monotonic() + 30
            while self.daemon.waiting.get(call.id, ("",))[0] != "message":
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.05)
            call.send("approval", {"ok": True})
            self.assertEqual(
                call.get(timeout=30), [{"charged": 1}, {"ok": True}, "fixed"]
            )
            name = steps.order.deployed_name
            self.assertEqual(steps.impatient.remote(), "gave up")
            with self.assertRaisesRegex(RuntimeError, "no batches"):
                steps.batched.remote(1)
        # A sleep and a wait each ended an attempt, and the step ran once.
        self.assertEqual(counter.read_text(), "1")
        self.assertEqual(self.daemon.attempts.count(name), 3)

    def test_a_durable_class_runs_the_apps_code_and_goes_with_a_temporary_app(self):
        rooms = self.module("rooms", ROOMS)
        with rooms.app.run():
            name = rooms.Room.deployed_name
            spec = self.daemon.classes[name]
            [function] = [
                deployed["spec"]
                for deployed in self.daemon.functions.values()
                if "visit" in deployed["spec"]["name"]
            ]
        self.assertRegex(name, "^rooms-room-[0-9a-f]{8}$")
        self.assertTrue(spec["serial"])
        self.assertEqual((spec["storage_mib"], spec["idle_ms"]), (16, 30_000))
        self.assertEqual(spec["argv"], options.RUNNER)
        self.assertEqual(spec["environment"]["CAPSID_DURABLE"], "1")
        self.assertEqual(spec["environment"]["CAPSID_FUNCTION"], "rooms:Room")
        self.assertEqual(spec["readiness"]["path"], "/__capsid/ready")
        self.assertEqual(spec["bundles"], function["bundles"])
        # The app's own classes, and those it names.
        listed = ["chat-rooms", name]
        self.assertEqual((function["durables"], spec["durables"]), (listed, listed))
        self.assertEqual(
            [removed["name"] for removed in self.daemon.removed_classes], [name]
        )

    def test_a_durable_serves_its_methods_with_its_storage_and_alarm(self):
        rooms = self.module("rooms", ROOMS)
        agent = Agent(self.directory / "agent")
        self.addCleanup(agent.close)
        port = unused_port()
        process = subprocess.Popen(
            [sys.executable, "-m", "capsidpy.runner"],
            cwd=self.project,
            env={
                "PATH": os.environ["PATH"],
                "PYTHONPATH": f"{SDK}:{self.project}",
                "CAPSID_SOCKET": str(self.directory / "agent"),
                "CAPSID_FUNCTION": "rooms:Room",
                "CAPSID_DURABLE": "1",
                "CAPSID_DURABLE_KEY": "kitchen",
                "CAPSID_DURABLE_PORT": str(port),
            },
        )
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        self.daemon.durable_port = port
        deadline = time.monotonic() + 30
        while True:
            try:
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    connection.request("GET", "/__capsid/ready")
                    if connection.getresponse().status == 200:
                        break
                finally:
                    connection.close()
            except OSError:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.05)

        room = capsidpy.Durable("rooms-room", "kitchen", cli=self.cli)
        self.assertEqual(room.post.remote("ana", "hi"), {"key": "kitchen", "count": 1})
        self.assertEqual(room.history.remote(), [["ana", "hi"]])
        self.assertEqual(agent.kv["last"], "ana")
        with self.assertRaises(capsidpy.RemoteError) as raised:
            room.fail.remote()
        self.assertEqual(raised.exception.kind, "builtins.KeyError")
        self.assertIn("raise KeyError", raised.exception.remote_traceback)
        with self.assertRaises(capsidpy.CapsidError) as refused:
            room.missing.remote()
        self.assertEqual(refused.exception.status, 404)
        with self.assertRaises(AttributeError):
            room._hidden  # noqa: B018
        self.assertEqual(room.remind.remote(1234.5), 1234.5)
        # What an async method keeps works in the next call.
        self.assertEqual([room.loop.remote() for _ in range(2)], [False, True])

        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        connection.request("POST", "/__capsid/alarm", body=b"")
        self.assertEqual(connection.getresponse().status, 200)
        connection.close()
        self.assertIs(agent.kv["alarmed"], True)

        # A function of the app calls the durable from its sandbox.
        with rooms.app.run():
            self.assertEqual(
                rooms.visit.remote("kitchen"), {"key": "kitchen", "count": 2}
            )

    def test_a_script_exchanges_its_own_classes_with_remote_calls(self):
        script = self.project / "script.py"
        script.write_text(SCRIPT)
        environment = {**self.environment, "PYTHONPATH": str(SDK)}
        result = subprocess.run(
            [sys.executable, str(script)],
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip().splitlines()[-1], "2 1")


def bundle_limit():
    return capsidpy.bundle.MAX_FILE_BYTES


if __name__ == "__main__":
    if sys.argv[1:2] == ["fake-capsid"]:
        sys.exit(fake(sys.argv[2:]))
    unittest.main()
