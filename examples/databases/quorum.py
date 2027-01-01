"""A key-value store without a leader, whose three replicas each have every key.

A write is done once two replicas have it on their disks. A read asks all three
and waits for two, so at least one of them has the newest value. Any two replicas
can therefore serve every key, and none of them has to take over from another.

Each value has a version: a count, and something random to tell two writers
apart. A read that finds two versions first writes the newer one back to two
replicas, since a later read may ask the two that lack it. There is no write that
depends on the value before it, because replicas that only store the newer of two
values can't agree on an order.

The copy of a replica is on a volume that may start empty, since its claim has
`rebuild`. Such a replica has to get everything from both others before it
answers, or two of the three would forget what the third one remembers. The
others also count no answer that it gave before, when it still had its old disk:
each volume has a number, its `life`, and the answers of every replica say which
lives it knows.

    GET /kv/KEY      the value, or 404
    PUT /kv/KEY      stores the body
    DELETE /kv/KEY

503 says that nothing was done, and 504 that the write may still be found later.
`capsid check run quorum:8080` tests it with these requests.
"""

import concurrent.futures
import http.client
import http.server
import json
import os
import sqlite3
import threading
import time
import urllib.parse
import uuid
from typing import Any

import capsidpy

NAME = os.environ.get("QUORUM_NAME", "quorum")
PORT = int(os.environ.get("QUORUM_PORT", "8080"))
REPLICAS = range(3)
MAJORITY = 2

# A request has two rounds, which fit into the two seconds that its client waits.
ROUND_TIMEOUT = 0.8
RETRY_INTERVAL = 0.5

PAGE = 500

me = capsidpy.identity()
NUMBER: int = me["ordinal"]
VOLUME: dict[str, Any] = me["volumes"][0]

# A value that is NULL is that of a key that was deleted. The life of this replica
# is in `lives` once it has a whole copy.
SCHEMA = """
CREATE TABLE IF NOT EXISTS items (key TEXT PRIMARY KEY, version TEXT, value TEXT);
CREATE TABLE IF NOT EXISTS lives (replica INTEGER PRIMARY KEY, life INTEGER);
"""

PUT_ITEM = """
INSERT INTO items VALUES (:key, :version, :value) ON CONFLICT DO UPDATE
SET version = excluded.version, value = excluded.value
WHERE excluded.version > items.version
"""

PUT_LIFE = """
INSERT INTO lives VALUES (?, ?) ON CONFLICT DO UPDATE SET life = excluded.life
WHERE excluded.life > lives.life
"""


class Unreachable(Exception):
    """Fewer than two replicas gave an answer that counts."""


class Copy:
    """What this replica has, in an SQLite database on its volume."""

    def __init__(self) -> None:
        path = os.path.join(VOLUME["path"], "copy.sqlite")
        self.db = sqlite3.connect(path, autocommit=True, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        self.db.execute("PRAGMA journal_mode = wal")
        # A commit returns once it is on the disk.
        self.db.execute("PRAGMA synchronous = full")
        self.db.executescript(SCHEMA)

    def lives(self) -> dict[int, int]:
        return dict(self.db.execute("SELECT replica, life FROM lives").fetchall())

    def get(self, key: str) -> dict[str, Any]:
        row = self.db.execute("SELECT * FROM items WHERE key = ?", (key,)).fetchone()
        return dict(row) if row else {"key": key, "version": "", "value": None}

    def put(self, key: str, version: str, value: str | None) -> dict[str, Any]:
        item = {"key": key, "version": version, "value": value}
        self.db.execute(PUT_ITEM, item)
        return {}

    def page(self, replica: int, life: int, after: str) -> dict[str, Any]:
        """The next items for a replica that starts again with an empty volume."""
        # What this one answers from here on says that the earlier life is over.
        self.db.execute(PUT_LIFE, (replica, life))
        query = "SELECT * FROM items WHERE key > ? ORDER BY key LIMIT ?"
        return {"items": [dict(row) for row in self.db.execute(query, (after, PAGE))]}

    def answer(self, operation: str, body: dict[str, Any]) -> dict[str, Any]:
        """Does what a replica asks, and says who answers."""
        operations = {"get": self.get, "put": self.put, "page": self.page}
        with self.lock:
            try:
                done = operations[operation](**body)
                lives = self.lives()
            except sqlite3.Error as error:
                if error.sqlite_errorcode == sqlite3.SQLITE_FULL:
                    raise OSError("the volume is full") from error
                # After a failed sync, nobody knows what the disk has. The next
                # attempt reads it again.
                print(f"the volume fails: {error}", flush=True)
                os._exit(1)
        return {
            **done,
            "replica": NUMBER,
            "life": lives[NUMBER],
            "lives": [*lives.items()],
        }


copy = Copy()
pool = concurrent.futures.ThreadPoolExecutor(max_workers=128)


def call(replica: int, operation: str, body: dict[str, Any]) -> dict[str, Any]:
    """Asks one replica, which can be this one."""
    if replica == NUMBER:
        return copy.answer(operation, body)
    host = f"{replica}.{NAME}"
    connection = http.client.HTTPConnection(host, PORT, timeout=ROUND_TIMEOUT)
    try:
        connection.request("POST", f"/copy/{operation}", json.dumps(body))
        response = connection.getresponse()
        if response.status != 200:
            raise OSError(f"replica {replica} answers {response.status}")
        return json.load(response)
    finally:
        connection.close()


def counts(answer: dict[str, Any], answers: list[dict[str, Any]]) -> bool:
    """Whether none of `answers` knows a later life of the replica."""
    return all(
        dict(other["lives"]).get(answer["replica"], 0) <= answer["life"]
        for other in answers
    )


def ask(operation: str, **body: object) -> list[dict[str, Any]]:
    """Asks all replicas at once, and returns the first answers of two."""
    calls = [pool.submit(call, replica, operation, body) for replica in REPLICAS]
    answers = []
    try:
        for done in concurrent.futures.as_completed(calls, timeout=ROUND_TIMEOUT):
            try:
                answers.append(done.result())
            except (OSError, http.client.HTTPException, ValueError):
                continue
            counted = [answer for answer in answers if counts(answer, answers)]
            if len(counted) >= MAJORITY:
                return counted
    except TimeoutError:
        pass
    raise Unreachable("fewer than two replicas answer")


def read(key: str) -> str | None:
    answers = ask("get", key=key)
    newest = max(answers, key=lambda answer: answer["version"])
    if any(answer["version"] != newest["version"] for answer in answers):
        ask("put", key=key, version=newest["version"], value=newest["value"])
    return newest["value"]


def next_version(key: str) -> str:
    newest = max(answer["version"] for answer in ask("get", key=key))
    count = int(newest.partition(".")[0] or "0", 16) + 1
    return f"{count:016x}.{uuid.uuid4().hex}"


def fill(life: int) -> None:
    """Gets what this replica's last volume had, and more, from both others."""
    for replica in REPLICAS:
        after = ""
        while replica != NUMBER:
            body = {"replica": NUMBER, "life": life, "after": after}
            try:
                items = call(replica, "page", body)["items"]
            except (OSError, http.client.HTTPException, ValueError):
                # It may be starting. Without it, a write could be missing.
                time.sleep(RETRY_INTERVAL)
                continue
            if not items:
                break
            copy.db.execute("BEGIN")
            copy.db.executemany(PUT_ITEM, items)
            copy.db.execute("COMMIT")
            after = items[-1]["key"]


class Handler(http.server.BaseHTTPRequestHandler):
    def reply(self, status: int, text: str = "") -> None:
        body = text.encode()
        self.send_response(status)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def key(self) -> str | None:
        """The key that the request names, if it asks for nothing more."""
        path = urllib.parse.urlsplit(self.path).path
        conditional = self.headers.get("if-match") or self.headers.get("if-none-match")
        if not path.startswith("/kv/") or conditional:
            self.reply(501, "this store only has GET, PUT, and DELETE of a key")
            return None
        return urllib.parse.unquote(path.removeprefix("/kv/"))

    def body(self) -> str:
        return self.rfile.read(int(self.headers.get("content-length", "0"))).decode()

    def do_GET(self) -> None:
        if self.path == "/health":
            self.reply(200, "ok")
        elif (key := self.key()) is not None:
            try:
                value = read(key)
            except Unreachable as error:
                self.reply(503, str(error))
            else:
                self.reply(404) if value is None else self.reply(200, value)

    def write(self, value: str | None) -> None:
        if (key := self.key()) is None:
            return
        try:
            version = next_version(key)
        except Unreachable as error:
            self.reply(503, str(error))
            return
        try:
            ask("put", key=key, version=version, value=value)
        except Unreachable as error:
            # One may have it, and a read may still find it there.
            self.reply(504, str(error))
        else:
            self.reply(204)

    def do_PUT(self) -> None:
        self.write(self.body())

    def do_DELETE(self) -> None:
        self.write(None)

    def do_POST(self) -> None:
        """A request of another replica."""
        operation = self.path.removeprefix("/copy/")
        if operation == self.path:
            self.reply(501, "this store only has GET, PUT, and DELETE of a key")
            return
        try:
            answer = copy.answer(operation, json.loads(self.body()))
        except OSError as error:
            self.reply(503, str(error))
        else:
            self.reply(200, json.dumps(answer))

    def log_message(self, *_: object) -> None:
        pass


# The first volume of a replica has life 0, and nothing is missing on it.
if NUMBER not in copy.lives():
    if VOLUME["replaced"]:
        fill(VOLUME["replaced"])
    copy.db.execute(PUT_LIFE, (NUMBER, VOLUME["replaced"]))
http.server.ThreadingHTTPServer(("", PORT), Handler).serve_forever()
