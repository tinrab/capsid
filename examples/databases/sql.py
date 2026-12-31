"""An HTTP SQL service whose replicas copy one SQLite database page by page.

The replica that holds the `sql` ledger's claim, or `SQL_LEDGER`'s, runs each write as a
transaction and appends the pages it changed; the others write those pages
into their own copy. Another replica forwards a write to the holder through
the private network's holder name, `holder.sql`. A write answers with its
entry's index, and a query that passes it back waits until the replica has
applied it, so a client reads its own writes from any replica. The database
lives in the sandbox's own disk; a replica that starts elsewhere rebuilds it
from the latest snapshot and the entries after it.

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
import socket
import sqlite3
import threading

import capsidpy

PORT = 8080
LEDGER = os.environ.get("SQL_LEDGER", "sql")
HOLDER = os.environ.get("SQL_HOLDER", "holder.sql")
DATA = os.environ.get("SQL_DATA", "/var/lib/sql")
SNAPSHOT_EVERY = int(os.environ.get("SQL_SNAPSHOT_EVERY", "1000"))
# Marks a write another replica forwarded, which isn't forwarded again.
FORWARDED = "x-sql-forwarded"
REQUESTS = 10_000

os.makedirs(DATA, exist_ok=True)
state = capsidpy.SQLiteState(os.path.join(DATA, "app.sqlite"))
replica = capsidpy.Replica(
    capsidpy.Ledger(LEDGER), state, snapshot_every=SNAPSHOT_EVERY
).start()
# A replica is ready once it holds every write acknowledged before it began.
ready = threading.Event()
threading.Thread(
    target=lambda: (replica.barrier(timeout=300), ready.set()), daemon=True
).start()


def execute(statements: list, request: str | None) -> int:
    """Run the statements as the holder and return their entry's index, or the
    one that `request` got before."""
    with state.transaction(replica) as write:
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


def forward(body: bytes) -> tuple[int, bytes]:
    connection = http.client.HTTPConnection(HOLDER, PORT, timeout=60)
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
            return self.reply(200 if ready.is_set() else 503)
        if self.path == "/role":
            return self.reply(200, "holder" if replica.holding else "follower")
        self.reply(404)

    def do_POST(self) -> None:
        if self.path == "/crash":
            os._exit(1)
        body = self.rfile.read(int(self.headers.get("content-length", "0")))
        request = json.loads(body or b"{}")
        if self.path == "/query":
            replica.wait_for(request.get("index", 0))
            try:
                rows = state.query(request["sql"], request.get("parameters", []))
            except sqlite3.Error as error:
                return self.reply(
                    400, {"failure": "invalid_input", "reason": str(error)}
                )
            return self.reply(200, {"rows": rows, "index": state.applied()})
        if self.path != "/exec":
            return self.reply(404)
        try:
            index = execute(request["statements"], request.get("request"))
            return self.reply(200, {"index": index})
        except capsidpy.NotHolder:
            pass
        except capsidpy.Busy as error:
            return self.reply(503, {"failure": "busy", "reason": error.reason})
        except capsidpy.UnknownOutcome as error:
            return self.reply(504, {"failure": "timed_out", "reason": error.reason})
        except sqlite3.Error as error:
            return self.reply(400, {"failure": "invalid_input", "reason": str(error)})
        if self.headers.get(FORWARDED):
            # The holder moved after the name led here; the client tries again.
            return self.reply(503, {"failure": "busy", "reason": "not the holder"})
        try:
            status, answer = forward(body)
        except (ConnectionRefusedError, socket.gaierror):
            return self.reply(503, {"failure": "busy", "reason": "no holder now"})
        except (OSError, http.client.HTTPException) as error:
            return self.reply(504, {"failure": "timed_out", "reason": str(error)})
        self.reply(status, json.loads(answer or b"null"))

    def log_message(self, *arguments) -> None:
        pass


http.server.ThreadingHTTPServer(("", PORT), Handler).serve_forever()
