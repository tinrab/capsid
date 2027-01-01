"""A key-value store whose replicas keep their data in memory and in a ledger.

The ledger is an ordered log that Capsid stores on several workers. One replica
at a time, the holder, appends the writes, and every replica that has a copy
applies them in the same order. A replica forwards what it can't do itself to the
holder.

    GET /kv/KEY      the value, or 404
    PUT /kv/KEY      stores the body
    POST /kv/KEY     adds the body to the value, as a line
    DELETE /kv/KEY

503 says that nothing was done, and 504 that nobody knows.
"""

import http.client
import http.server
import json
import os
import signal
import socket
import sys
import urllib.parse

import capsidpy

NAME = os.environ.get("STORE_NAME", "store")
PORT = 8080
# Less than the clients of the store wait.
TIMEOUT = 1.5
# Marks a request that another replica forwarded, which isn't forwarded again.
FORWARDED = "x-store-forwarded"


class Items:
    """A copy of the data: what the entries of the ledger add up to."""

    def __init__(self) -> None:
        self.index = 0
        self.values: dict[str, str] = {}

    def applied(self) -> int:
        return self.index

    def apply(self, entries: list[capsidpy.Entry], index: int) -> None:
        for entry in entries:
            change = entry.json()
            key, value = change["key"], change["value"]
            if change["op"] == "put":
                self.values[key] = value
            elif change["op"] == "add":
                self.values[key] = self.values.get(key, "") + value
            else:
                self.values.pop(key, None)
        self.index = index

    def snapshot(self) -> bytes:
        items = [{"key": key, "value": value} for key, value in self.values.items()]
        return json.dumps({"items": items}).encode()

    def restore(self, snapshot: capsidpy.Snapshot) -> None:
        items = json.loads(snapshot.data)["items"]
        self.values = {item["key"]: item["value"] for item in items}
        self.index = snapshot.index


replica = capsidpy.Replica(capsidpy.Ledger(NAME), lambda shard, parent: Items())


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/health":
            return self.reply(200, "ok")
        if not self.path.startswith("/kv/"):
            return self.reply(404)
        shard = self.copy()
        if shard is None:
            return self.forward()
        try:
            shard.barrier(TIMEOUT)
        except (capsidpy.CapsidError, OSError) as error:
            return self.reply(503, str(error))
        value = shard.state.values.get(self.key())
        self.reply(404) if value is None else self.reply(200, value)

    def do_PUT(self) -> None:
        self.write("put")

    def do_POST(self) -> None:
        self.write("add")

    def do_DELETE(self) -> None:
        self.write("delete")

    def write(self, op: str) -> None:
        sent = self.rfile.read(int(self.headers.get("content-length", "0"))).decode()
        conditional = self.headers.get("if-match") or self.headers.get("if-none-match")
        if conditional or not self.path.startswith("/kv/"):
            return self.reply(501, "this store can't do that")
        shard = self.copy()
        if shard is None:
            return self.forward(sent)
        value = f"{sent}\n" if op == "add" else sent
        try:
            shard.propose(json.dumps({"op": op, "key": self.key(), "value": value}))
        except capsidpy.NotHolder:
            return self.forward(sent)
        except capsidpy.UnknownOutcome as error:
            return self.reply(504, str(error))
        except (capsidpy.CapsidError, OSError) as error:
            return self.reply(503, str(error))
        self.reply(204)

    def copy(self) -> capsidpy.ReplicaShard[Items] | None:
        shard = replica.shards.get(0)
        return shard if shard and shard.ready else None

    def key(self) -> str:
        return urllib.parse.unquote(self.path.removeprefix("/kv/"))

    def forward(self, sent: str = "") -> None:
        """Has the holder answer."""
        if self.headers.get(FORWARDED):
            return self.reply(503, "the holder changes, try again")
        holder = http.client.HTTPConnection(f"holder.{NAME}", PORT, timeout=TIMEOUT)
        try:
            holder.request(self.command, self.path, sent, {FORWARDED: "1"})
            answer = holder.getresponse()
            self.reply(answer.status, answer.read().decode())
        except (ConnectionRefusedError, socket.gaierror) as error:
            self.reply(503, f"no replica is the holder: {error}")
        except (http.client.HTTPException, OSError) as error:
            self.reply(504, f"nobody knows whether this was done: {error}")
        finally:
            holder.close()

    def reply(self, status: int, text: str = "") -> None:
        body = text.encode()
        self.send_response(status)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_: object) -> None:
        pass


signal.signal(signal.SIGTERM, lambda *_: sys.exit())
with replica:
    http.server.ThreadingHTTPServer(("", PORT), Handler).serve_forever()
