"""An HTTP SQL service whose replicas copy one SQLite database page by page.

Capsid says which replica holds the one shard of the `sql` ledger, or of
`SQL_LEDGER`. That one runs each write as a transaction and appends the pages it
changed; the others write those pages into their own copy, and forward a write to
the holder, whose address is in the data of its claim. A write answers with its
entry's index, and a query that passes it back waits until the replica has
applied it, so a client reads its own writes from any replica. The database lives
in the sandbox's own disk; a replica that starts elsewhere rebuilds it from the
latest snapshot and the entries after it.

A write that answers 503 didn't go in, and one that answers 504 may have. A
client that sends either again with the same `request` runs it once: each
transaction writes its request's ID and its index to the table `_requests`.

    POST /exec    {"statements": [[SQL, PARAMETERS], ...], "request": ID}
                                                  -> {"index": N}
    POST /query   {"sql": SQL, "parameters": [...], "index": N}
                                                  -> {"rows": [...], "index": N}
    GET /role     holder or follower
    POST /crash   ends the process at once
"""

import http.client
import http.server
import json
import os
import signal
import socket
import sqlite3
import sys

import capsidpy

PORT = 8080
LEDGER = os.environ.get("SQL_LEDGER", "sql")
DATA = os.environ.get("SQL_DATA", "/var/lib/sql")
SNAPSHOT_EVERY = int(os.environ.get("SQL_SNAPSHOT_EVERY", "1000"))
# Marks a write another replica forwarded, which isn't forwarded again.
FORWARDED = "x-sql-forwarded"
REQUESTS = 10_000

os.makedirs(DATA, exist_ok=True)
replica = capsidpy.Replica(
    capsidpy.Ledger(LEDGER),
    lambda shard, parent: capsidpy.SQLiteState(os.path.join(DATA, "app.sqlite")),
    data=capsidpy.identity()["address"],
    snapshot_every=SNAPSHOT_EVERY,
)


def database() -> capsidpy.ReplicaShard:
    shard = replica.shards.get(0)
    if shard is None or not shard.ready:
        raise capsidpy.Busy("this replica doesn't have the database yet")
    return shard


def execute(statements: list, request: str | None) -> int:
    """Run the statements as the holder and return their entry's index, or the
    one that `request` got before."""
    shard = database()
    with shard.state.transaction(shard) as write:
        if request is not None:
            write.execute(
                "CREATE TABLE IF NOT EXISTS _requests"
                " (id TEXT PRIMARY KEY, entry INTEGER) WITHOUT ROWID"
            )
            earlier = write.execute(
                "SELECT entry FROM _requests WHERE id = ?", (request,)
            ).fetchone()
            if earlier:
                return earlier[0]
        for sql, parameters in statements:
            write.execute(sql, parameters)
        if request is not None:
            # The entry is the next one, or the append is refused.
            write.execute(
                "INSERT INTO _requests VALUES (?, ?)", (request, write.index + 1)
            )
            write.execute(
                "DELETE FROM _requests WHERE entry < ?", (write.index - REQUESTS,)
            )
    return write.index


def query(sql: str, parameters: list, index: int) -> dict:
    shard = database()
    shard.wait_for(index)
    rows = shard.state.query(sql, parameters)
    return {"rows": rows, "index": shard.state.applied()}


def forward(address: str, body: bytes) -> tuple[int, bytes]:
    connection = http.client.HTTPConnection(address, PORT, timeout=60)
    try:
        connection.request("POST", "/exec", body, {FORWARDED: "1"})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


class Handler(http.server.BaseHTTPRequestHandler):
    def reply(self, status: int, value=None) -> None:
        body = b"" if value is None else json.dumps(value).encode()
        self.send_response(status)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/health":
            # Capsid hears from the replica whether it has the database.
            return self.reply(200)
        if self.path == "/role":
            shard = replica.shards.get(0)
            return self.reply(200, "holder" if shard and shard.holding else "follower")
        self.reply(404)

    def do_POST(self) -> None:
        if self.path == "/crash":
            os._exit(1)
        body = self.rfile.read(int(self.headers.get("content-length", "0")))
        request = json.loads(body or b"{}")
        try:
            if self.path == "/query":
                parameters = request.get("parameters", [])
                index = request.get("index", 0)
                return self.reply(200, query(request["sql"], parameters, index))
            if self.path != "/exec":
                return self.reply(404)
            index = execute(request["statements"], request.get("request"))
            return self.reply(200, {"index": index})
        except capsidpy.NotHolder as error:
            holder = error.holder
        except capsidpy.Busy as error:
            return self.reply(503, {"failure": "busy", "reason": error.reason})
        except capsidpy.TimedOut as error:
            return self.reply(504, {"failure": "timed_out", "reason": error.reason})
        except (sqlite3.Error, capsidpy.InvalidInput) as error:
            return self.reply(400, {"failure": "invalid_input", "reason": str(error)})
        if holder is None or self.headers.get(FORWARDED):
            # The claim moves; the client tries again.
            return self.reply(503, {"failure": "busy", "reason": "no holder now"})
        try:
            status, answer = forward(holder["data"], body)
        except (ConnectionRefusedError, socket.gaierror):
            return self.reply(503, {"failure": "busy", "reason": "no holder now"})
        except (OSError, http.client.HTTPException) as error:
            return self.reply(504, {"failure": "timed_out", "reason": str(error)})
        self.reply(status, json.loads(answer or b"null"))

    def log_message(self, *arguments) -> None:
        pass


signal.signal(signal.SIGTERM, lambda *_: sys.exit())
with replica:
    http.server.ThreadingHTTPServer(("", PORT), Handler).serve_forever()
