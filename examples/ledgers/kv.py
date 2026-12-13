"""A key-value store whose replicas follow one ledger into SQLite.

Every replica takes writes. A write goes into the `kv-requests` ledger, which
no one claims, and the replica answers once its own copy has applied it. The
replica that holds the claim on the `kv` ledger reads the requests in order and
appends each to `kv`, which every replica applies through `LedgerReplica`. When
the holder stops, another replica claims `kv` with `expect_next`, so only one
of several racing replicas wins, and goes on from the request after the last
one `kv` holds. The holder stores a snapshot every 1,000 entries and trims
`kv`, so a replica with an empty volume starts from the snapshot.

    python kv.py serve              the replica, on port 8080
    python kv.py put KEY VALUE      a write through the replica in this sandbox
    python kv.py get KEY            a read that waits for every write before it
    python kv.py dump               every key, after every write before it
    python kv.py fill PREFIX COUNT  COUNT writes of PREFIX0, PREFIX1, and on
    python kv.py role               whether this replica holds the claim
    python kv.py crash              ends the replica's process at once
    python kv.py wipe               deletes the replica's database
"""

import contextlib
import http.server
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import capsid

PORT = 8080
DATABASE = os.path.join(os.environ.get("KV_DATA", "/data"), "kv.sqlite")
SNAPSHOT_EVERY = int(os.environ.get("KV_SNAPSHOT_EVERY", "1000"))
# How long a write waits for this replica to apply it.
WRITE_TIMEOUT = 30
# How often a replica that doesn't hold the claim looks at the holder.
FOLLOW_INTERVAL = 1


def apply(db: sqlite3.Connection, entry: capsid.Entry) -> None:
    write = entry.json()
    db.execute(
        "INSERT INTO kv (key, value) VALUES (?, ?)"
        " ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        (write["key"], write["value"]),
    )
    db.execute(
        "INSERT OR REPLACE INTO requests (id, request) VALUES (?, ?)",
        (write["id"], write["request"]),
    )


class Store:
    def __init__(self) -> None:
        self.requests = capsid.Ledger("kv-requests")
        self.log = capsid.Ledger("kv")
        self.replica = capsid.LedgerReplica(self.log, DATABASE, apply)
        self.holding = False
        # This attempt holds the claim when its process restarted after a
        # crash, and claims again.
        self.me = {
            key: value
            for key, value in capsid.identity().items()
            if key in ("instance", "attempt")
        }
        with self.replica.lock:
            self.replica.db.execute(
                "CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            self.replica.db.execute(
                "CREATE TABLE IF NOT EXISTS requests"
                " (id TEXT PRIMARY KEY, request INTEGER NOT NULL)"
            )

    def query(self, sql: str, *arguments) -> list:
        with self.replica.lock:
            return self.replica.db.execute(sql, arguments).fetchall()

    def applied(self, write: str) -> bool:
        return bool(self.query("SELECT 1 FROM requests WHERE id = ?", write))

    def put(self, key: str, value: str) -> bool:
        write = str(uuid.uuid4())
        self.requests.append(json.dumps({"id": write, "key": key, "value": value}))
        deadline = time.monotonic() + WRITE_TIMEOUT
        while time.monotonic() < deadline:
            if self.applied(write):
                return True
            time.sleep(0.05)
        return False

    def dump(self) -> dict[str, str]:
        self.replica.barrier()
        return dict(self.query("SELECT key, value FROM kv ORDER BY key"))

    def get(self, key: str, fresh: bool) -> str | None:
        if fresh:
            self.replica.barrier()
        rows = self.query("SELECT value FROM kv WHERE key = ?", key)
        return rows[0][0] if rows else None

    def lead(self) -> None:
        """Take the claim when no running replica holds it, then commit the
        requests in order until another replica takes it."""
        while True:
            tail = self.log.tail(linearizable=True)
            holder = tail.holder
            writer = (holder or {}).get("writer", {})
            mine = all(writer.get(key) == value for key, value in self.me.items())
            if holder is not None and holder.get("state") != "stopped" and not mine:
                time.sleep(FOLLOW_INTERVAL)
                continue
            try:
                self.log.claim(expect_next=tail.next)
            except capsid.Conflict:
                continue
            self.holding = True
            try:
                self.commit()
            except capsid.Conflict:
                # A newer claim fenced this replica.
                pass
            finally:
                self.holding = False

    def commit(self) -> None:
        self.replica.barrier()
        rows = self.query("SELECT MAX(request) FROM requests")
        start = (rows[0][0] or 0) + 1
        snapshot_at = self.replica.last_applied
        for item in self.requests.follow(start):
            if not isinstance(item, capsid.Entry) or item.kind != "data":
                continue
            write = item.json()
            if self.applied(write["id"]):
                continue
            # The request's index makes the append idempotent across retries
            # of this holder's attempt.
            self.log.append(
                json.dumps({**write, "request": item.index}),
                request_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"kv/{item.index}")),
            )
            if self.replica.last_applied - snapshot_at >= SNAPSHOT_EVERY:
                stored = self.replica.snapshot()
                self.log.trim(stored.index)
                snapshot_at = stored.index


class Handler(http.server.BaseHTTPRequestHandler):
    store: Store

    def reply(self, status: int, body: bytes = b"") -> None:
        self.send_response(status)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def key(self) -> str:
        return urllib.parse.unquote(urllib.parse.urlparse(self.path).path.strip("/"))

    def do_GET(self) -> None:
        url = urllib.parse.urlparse(self.path)
        if url.path == "/health":
            return self.reply(200, b"ok")
        if url.path == "/role":
            return self.reply(200, b"holder" if self.store.holding else b"follower")
        if url.path == "/":
            return self.reply(200, json.dumps(self.store.dump()).encode())
        fresh = "fresh" in urllib.parse.parse_qs(url.query, keep_blank_values=True)
        value = self.store.get(self.key(), fresh)
        if value is None:
            return self.reply(404)
        self.reply(200, value.encode())

    def do_POST(self) -> None:
        if self.path == "/crash":
            os._exit(1)
        self.reply(404)

    def do_PUT(self) -> None:
        length = int(self.headers.get("content-length", "0"))
        value = self.rfile.read(length).decode()
        if self.store.put(self.key(), value):
            self.reply(204)
        else:
            self.reply(504, b"the write is not applied yet")

    def log_message(self, *arguments) -> None:
        pass


def forever(work, name: str) -> None:
    """Run `work` again after it fails, such as while the ledger moves."""
    while True:
        try:
            work()
        except (capsid.CapsidError, OSError) as error:
            print(f"{name}: {error}", file=sys.stderr, flush=True)
            time.sleep(FOLLOW_INTERVAL)


def serve() -> None:
    store = Store()
    threading.Thread(
        target=forever, args=(store.replica.run, "apply"), daemon=True
    ).start()
    threading.Thread(target=forever, args=(store.lead, "lead"), daemon=True).start()
    Handler.store = store
    server = http.server.ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"replica {os.environ.get('CAPSID_REPLICA_ORDINAL', '?')} serves", flush=True)
    server.serve_forever()


def call(method: str, path: str, body: bytes | None = None) -> tuple[int, str]:
    request = urllib.request.Request(
        f"http://127.0.0.1:{PORT}{path}", data=body, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=WRITE_TIMEOUT + 5) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def main() -> int:
    command, *arguments = sys.argv[1:] or ["serve"]
    if command == "serve":
        serve()
        return 0
    if command == "put":
        key, value = arguments
        status, body = call("PUT", f"/{urllib.parse.quote(key)}", value.encode())
    elif command == "get":
        (key,) = arguments
        status, body = call("GET", f"/{urllib.parse.quote(key)}?fresh")
    elif command == "dump":
        status, body = call("GET", "/")
    elif command == "fill":
        prefix, count = arguments
        for number in range(int(count)):
            status, body = call(
                "PUT", f"/{prefix}{number}", f"{prefix}{number}".encode()
            )
            if status >= 300:
                break
    elif command == "role":
        status, body = call("GET", "/role")
    elif command == "crash":
        status, body = call("POST", "/crash")
    elif command == "wipe":
        for suffix in ("", "-journal", "-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                os.unlink(DATABASE + suffix)
        return 0
    else:
        print(f"unknown command {command}", file=sys.stderr)
        return 2
    print(body)
    return 0 if status < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
