"""Full-text search over the values of a key-value store.

It is a named reader of the store's ledger, `SEARCH_LEDGER`: it reads the entries
of every shard, as the replicas of the store do, and keeps the words of each value
in a SQLite database, with its position in each shard. Both change in one
transaction, so after a crash the index has all entries through its positions and
none after them. An index that is lost starts from the snapshots of the shards.

The index is some milliseconds behind the store. The ledger keeps the entries
that it hasn't read, up to `hold_mib` in each shard. If there are more, the index
takes the latest snapshot in the place of all that it has of that shard, since a
snapshot doesn't say which keys were removed.

It can follow `store.py`, whose ledger has one shard, and `kv.ts`, which has more.

    GET /search?q=WORDS&limit=N   the keys with all these words, best first
    GET /kv/KEY                   the value, as the index has it
    POST /crash                   ends the process at once

`capsid check run store:8080 --follower search:8080` compares it with the store.
"""

import contextlib
import http.server
import json
import os
import signal
import sqlite3
import threading
import urllib.parse
from collections.abc import Iterator

import capsidpy

PORT = int(os.environ.get("SEARCH_PORT", "8080"))
LEDGER = os.environ.get("SEARCH_LEDGER", "store")
FILE = os.environ.get("SEARCH_FILE", "/var/lib/search/index.sqlite")
MAX_LIMIT = 100

SCHEMA = """
CREATE TABLE IF NOT EXISTS docs (
    id INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE, value TEXT NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS words
    USING fts5(value, content = 'docs', content_rowid = 'id');
CREATE TRIGGER IF NOT EXISTS added AFTER INSERT ON docs BEGIN
    INSERT INTO words (rowid, value) VALUES (new.id, new.value);
END;
CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON docs BEGIN
    INSERT INTO words (words, rowid, value) VALUES ('delete', old.id, old.value);
END;
CREATE TRIGGER IF NOT EXISTS changed AFTER UPDATE ON docs BEGIN
    INSERT INTO words (words, rowid, value) VALUES ('delete', old.id, old.value);
    INSERT INTO words (rowid, value) VALUES (new.id, new.value);
END;
CREATE TABLE IF NOT EXISTS positions (shard INTEGER PRIMARY KEY, position INTEGER);
"""

# What an entry of the store does, with its key and value.
CHANGES = {
    "put": "INSERT INTO docs (key, value) VALUES (:key, :value) "
    "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
    "add": "INSERT INTO docs (key, value) VALUES (:key, :value) "
    "ON CONFLICT (key) DO UPDATE SET value = docs.value || excluded.value",
    "delete": "DELETE FROM docs WHERE key = :key",
}


class Index:
    """The view of the ledger's reader, which one thread writes to."""

    def __init__(self, path: str) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.db = sqlite3.connect(path, autocommit=True, check_same_thread=False)
        self.lock = threading.Lock()
        self.db.execute("PRAGMA journal_mode = wal")
        self.db.execute("PRAGMA synchronous = normal")
        self.db.executescript(SCHEMA)

    def rows(self, query: str, *values: object) -> list[tuple]:
        with self.lock:
            return self.db.execute(query, values).fetchall()

    def positions(self) -> dict[int, int]:
        return dict(self.rows("SELECT shard, position FROM positions"))

    @contextlib.contextmanager
    def moving(self, shard: capsidpy.ListedShard, index: int) -> Iterator[None]:
        """Has a change of the index and the shard's position in one transaction."""
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield
                self.db.execute(
                    "INSERT OR REPLACE INTO positions VALUES (?, ?)",
                    (shard.shard, index),
                )
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def apply(
        self, shard: capsidpy.ListedShard, entries: list[capsidpy.Entry], index: int
    ) -> None:
        with self.moving(shard, index):
            for entry in entries:
                change = entry.json()
                values = {name: change[name] for name in ("key", "value")}
                self.db.execute(CHANGES[change["op"]], values)

    def restore(self, shard: capsidpy.ListedShard, snapshot: capsidpy.Snapshot) -> None:
        # A store with more than one shard says in the note of each which keys it has.
        keys = json.loads(shard.note) if shard.note else {"from": "", "to": None}
        items = json.loads(snapshot.data)["items"]
        with self.moving(shard, snapshot.index):
            self.db.execute(
                "DELETE FROM docs WHERE key >= :from AND (:to IS NULL OR key < :to)",
                keys,
            )
            self.db.executemany(CHANGES["put"], items)


index = Index(FILE)


def search(words: str, limit: int) -> list[dict[str, str]]:
    # Each word in quotes, since an FTS5 query has a syntax of its own.
    quoted = " ".join(f'"{word}"' for word in words.replace('"', " ").split())
    if not quoted:
        return []
    found = index.rows(
        "SELECT key, snippet(words, 0, '[', ']', '…', 12) FROM words "
        "JOIN docs ON docs.id = words.rowid WHERE words MATCH ? ORDER BY rank LIMIT ?",
        quoted,
        min(limit, MAX_LIMIT),
    )
    return [{"key": key, "text": text} for key, text in found]


class Handler(http.server.BaseHTTPRequestHandler):
    def reply(self, status: int, text: str = "") -> None:
        body = text.encode()
        self.send_response(status)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        url = urllib.parse.urlsplit(self.path)
        query = dict(urllib.parse.parse_qsl(url.query))
        if url.path == "/health":
            self.reply(200, "ok")
        elif url.path == "/search":
            found = search(query.get("q", ""), int(query.get("limit", "10")))
            self.reply(200, json.dumps(found, ensure_ascii=False))
        elif url.path.startswith("/kv/"):
            key = urllib.parse.unquote(url.path.removeprefix("/kv/"))
            rows = index.rows("SELECT value FROM docs WHERE key = ?", key)
            self.reply(200, rows[0][0]) if rows else self.reply(404)
        else:
            self.reply(404, "there is only /search")

    def do_POST(self) -> None:
        if self.path == "/crash":
            os._exit(1)
        self.reply(404)

    def log_message(self, *_: object) -> None:
        pass


reader = capsidpy.Reader(capsidpy.Ledger(LEDGER), index).start()
server = http.server.ThreadingHTTPServer(("", PORT), Handler)


def stop(*_: object) -> None:
    threading.Thread(target=server.shutdown).start()


signal.signal(signal.SIGTERM, stop)
server.serve_forever()
reader.close()
