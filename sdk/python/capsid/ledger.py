"""Ledgers from inside a sandbox, and a replica of an application's state.

A ledger is a log of byte entries kept on up to three workers. An append is
acknowledged once a majority of them wrote it to disk. A sandbox that claims
the ledger becomes its only writer until it releases it or another claims it;
every later write carries the claim's epoch.

    tasks = capsid.Ledger("tasks")
    tasks.append(b"first", b"second")
    for entry in tasks.follow():
        print(entry.index, entry.data)
"""

import contextlib
import json
import os
import signal
import sqlite3
import tempfile
import threading
import time
import urllib.parse
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from capsid.errors import CapsidError, TimedOut, from_body
from capsid.guest import Client, _bytes, _milliseconds

ENTRIES = "application/x-capsid-entries"
REQUEST_HEADER = "x-capsid-request-id"
SNAPSHOT_INDEX_HEADER = "x-capsid-snapshot-index"
SNAPSHOT_DIGEST_HEADER = "x-capsid-snapshot-digest"

# A snapshot that is a JSON list of bucket objects, which the ledger keeps
# from being overwritten or deleted while it keeps the snapshot.
SNAPSHOT_OBJECTS = "application/x-capsid-snapshot-objects"

# How long a write is sent again under its request ID after a 503, a 504, or
# a dropped connection; the ledger recognizes a retry for 60 s.
RETRY_FOR = 30.0
RETRY_INTERVAL = 0.5

# The longest a read waits for entries.
MAX_WAIT = 30.0


class UnknownOutcome(TimedOut):
    """A write whose retries ran out: the ledger may or may not hold it."""


@dataclass(frozen=True)
class Appended:
    start: int
    end: int
    tail: int
    epoch: int


@dataclass(frozen=True)
class SnapshotRef:
    index: int
    size_bytes: int
    digest: str
    epoch: int
    holder: dict[str, Any] | None = None
    objects: bool = False


@dataclass(frozen=True)
class Entry:
    index: int
    generation: int
    epoch: int
    kind: str
    writer: dict[str, Any]
    request: str
    committed_ms: int
    size_bytes: int
    data: bytes

    def text(self) -> str:
        return self.data.decode()

    def json(self) -> Any:
        return json.loads(self.data)


@dataclass(frozen=True)
class Page:
    next: int
    tail: int
    snapshot: SnapshotRef | None
    entries: list[Entry]


@dataclass(frozen=True)
class Tail:
    first: int
    next: int
    epoch: int
    holder: dict[str, Any] | None
    snapshot: SnapshotRef | None


@dataclass(frozen=True)
class Snapshot:
    index: int
    digest: str
    data: bytes
    objects: bool = False


def encode_frames(frames: list[bytes]) -> bytes:
    return b"".join(len(frame).to_bytes(4, "big") + frame for frame in frames)


def decode_frames(data: bytes) -> list[bytes]:
    frames, offset = [], 0
    while offset < len(data):
        if offset + 4 > len(data):
            raise ValueError("a frame's length is cut short")
        length = int.from_bytes(data[offset : offset + 4], "big")
        offset += 4
        if offset + length > len(data):
            raise ValueError("a frame is cut short")
        frames.append(data[offset : offset + length])
        offset += length
    return frames


def _snapshot(value: dict[str, Any] | None) -> SnapshotRef | None:
    if value is None:
        return None
    return SnapshotRef(
        index=value["index"],
        size_bytes=value["size_bytes"],
        digest=value["digest"],
        epoch=value["epoch"],
        holder=value.get("holder"),
        objects=value.get("objects", False),
    )


def _query(**values: Any) -> dict[str, Any]:
    return {name: value for name, value in values.items() if value is not None}


class Ledger:
    """One ledger bound to this sandbox, selected by its binding name.

    After `claim`, the ledger keeps the epoch and sends it with every write.
    """

    def __init__(
        self,
        name: str,
        client: Client | None = None,
        socket_path: str | None = None,
        timeout: float = 45,
    ) -> None:
        self.name = name
        self.client = client or Client(socket_path, timeout)
        self.epoch: int | None = None

    def _path(self, path: str) -> str:
        return f"/ledgers/{urllib.parse.quote(self.name)}{path}"

    def _write(
        self,
        method: str,
        path: str,
        query: dict[str, Any],
        raw: bytes,
        content_type: str,
        request_id: str | None,
    ) -> Any:
        """Send a write, and again under the same request ID while the ledger
        is busy or the connection drops, for up to `RETRY_FOR` seconds."""
        headers = {
            REQUEST_HEADER: str(request_id or uuid.uuid4()),
            "content-type": content_type,
        }
        deadline = time.monotonic() + RETRY_FOR
        while True:
            try:
                status, _, data = self.client.request(
                    method, self._path(path), query, None, headers, raw
                )
            except OSError as error:
                if time.monotonic() >= deadline:
                    raise UnknownOutcome(f"the connection failed: {error}") from error
            else:
                if 200 <= status < 300:
                    return json.loads(data or b"null")
                if status not in (503, 504):
                    raise from_body(data, status)
                if time.monotonic() >= deadline:
                    refused = from_body(data, status)
                    raise UnknownOutcome(refused.reason, status=status)
            time.sleep(RETRY_INTERVAL)

    def append(
        self,
        *entries: bytes | str,
        expect_next: int | None = None,
        request_id: str | None = None,
    ) -> Appended:
        """Append the entries as one batch, at consecutive indexes.

        Strings are stored as UTF-8. With `expect_next`, the batch must start
        at that index. Passing the same `request_id` again within 60 s, from
        any attempt of this sandbox, answers the first append.
        """
        if not entries:
            raise ValueError("an append holds at least one entry")
        query = _query(expect_next=expect_next, epoch=self.epoch)
        body = encode_frames([_bytes(entry) for entry in entries])
        reply = self._write("POST", "/entries", query, body, ENTRIES, request_id)
        return Appended(**reply)

    def read(self, start: int = 1, limit: int | None = None, wait: float = 0) -> Page:
        """The entries from `start`; with `wait`, waits that many seconds for one.

        A page whose `snapshot` is set started below the trim point: its
        entries follow the snapshot's index.
        """
        query = _query(
            limit=limit, wait_ms=_milliseconds(min(wait, MAX_WAIT)), **{"from": start}
        )
        status, _, data = self.client.request("GET", self._path("/entries"), query)
        if not 200 <= status < 300:
            raise from_body(data, status)
        frames = decode_frames(data)
        header = json.loads(frames[0])
        entries = [
            Entry(**fields, data=bytes(body))
            for fields, body in zip(header["entries"], frames[1:], strict=True)
        ]
        return Page(
            next=header["next"],
            tail=header["tail"],
            snapshot=_snapshot(header.get("snapshot")),
            entries=entries,
        )

    def follow(self, start: int = 1) -> Iterator[SnapshotRef | Entry]:
        """Yield every entry from `start` on, forever.

        When `start` was trimmed, the snapshot that replaces the entries comes
        first.
        """
        while True:
            page = self.read(start, wait=MAX_WAIT)
            if page.snapshot is not None:
                yield page.snapshot
            yield from page.entries
            start = page.next

    def tail(self, linearizable: bool = False) -> Tail:
        """Where the ledger ends. With `linearizable`, a majority of its
        replicas confirmed it, so every entry acknowledged before the call is
        below `next`."""
        query = {"linearizable": "true"} if linearizable else {}
        reply = self.client.call("GET", self._path("/tail"), query)
        return Tail(
            first=reply["first"],
            next=reply["next"],
            epoch=reply["epoch"],
            holder=reply.get("holder"),
            snapshot=_snapshot(reply.get("snapshot")),
        )

    def claim(
        self, expect_next: int | None = None, request_id: str | None = None
    ) -> int:
        """Become the ledger's only writer and return the new epoch.

        With `expect_next`, the claim succeeds only at that index, so of
        several candidates that read the same tail one wins.
        """
        query = _query(expect_next=expect_next)
        reply = self._write("POST", "/claim", query, b"", ENTRIES, request_id)
        self.epoch = reply["epoch"]
        return self.epoch

    def release(self, request_id: str | None = None) -> int:
        """Give up the claim; until the next claim the ledger takes no writes."""
        if self.epoch is None:
            raise ValueError("the ledger is not claimed by this sandbox")
        query = {"epoch": self.epoch}
        reply = self._write("POST", "/release", query, b"", ENTRIES, request_id)
        self.epoch = None
        return reply["epoch"]

    def holding(
        self, expect_next: int | None = None
    ) -> contextlib.AbstractContextManager[int]:
        """Hold a claim for a `with` block; the claim is released on exit and
        when the process gets SIGTERM."""
        return _Holding(self, expect_next)

    def put_snapshot(
        self, index: int, data: bytes, request_id: str | None = None
    ) -> SnapshotRef:
        """Store the application's state after every entry through `index`.

        The ledger may then be trimmed up to `index`.
        """
        query = _query(epoch=self.epoch)
        path = f"/snapshots/{index}"
        reply = self._write(
            "PUT", path, query, bytes(data), "application/octet-stream", request_id
        )
        return _snapshot(reply)

    def put_snapshot_objects(
        self,
        index: int,
        objects: list[dict[str, str]],
        request_id: str | None = None,
    ) -> SnapshotRef:
        """Store a list of bucket objects, each a `bucket`, `key`, and `etag`,
        as the snapshot at `index`.

        Each object must have that ETag now, and can't be overwritten or
        deleted while the ledger keeps the snapshot.
        """
        query = _query(epoch=self.epoch)
        path = f"/snapshots/{index}"
        data = json.dumps(objects).encode()
        reply = self._write("PUT", path, query, data, SNAPSHOT_OBJECTS, request_id)
        return _snapshot(reply)

    def snapshots(self) -> list[SnapshotRef]:
        """The snapshots the ledger keeps, oldest first."""
        status, _, data = self.client.request("GET", self._path("/snapshots"))
        if not 200 <= status < 300:
            raise from_body(data, status)
        return [_snapshot(value) for value in json.loads(data)]

    def snapshot(self, index: int | str = "latest") -> Snapshot:
        """The bytes of the snapshot at `index`, or the latest."""
        status, headers, data = self.client.request(
            "GET", self._path(f"/snapshots/{index}")
        )
        if not 200 <= status < 300:
            raise from_body(data, status)
        return Snapshot(
            index=int(headers[SNAPSHOT_INDEX_HEADER]),
            digest=headers[SNAPSHOT_DIGEST_HEADER],
            data=data,
            objects=headers.get("content-type", "").startswith(SNAPSHOT_OBJECTS),
        )

    def trim(self, through: int, request_id: str | None = None) -> int:
        """Drop the entries through `through`, at most the latest snapshot's
        index, and return the first index kept, which is after the oldest
        snapshot the ledger keeps."""
        query = _query(through=through, epoch=self.epoch)
        reply = self._write("POST", "/trim", query, b"", ENTRIES, request_id)
        return reply["first"]


class _Holding:
    def __init__(self, ledger: Ledger, expect_next: int | None) -> None:
        self.ledger = ledger
        self.expect_next = expect_next
        self.previous: Any = None

    def __enter__(self) -> int:
        epoch = self.ledger.claim(self.expect_next)
        if threading.current_thread() is threading.main_thread():
            self.previous = signal.signal(signal.SIGTERM, self._terminated)
        return epoch

    def _terminated(self, signum: int, frame: Any) -> None:
        self._release()
        if callable(self.previous):
            self.previous(signum, frame)
        raise SystemExit(128 + signum)

    def _release(self) -> None:
        if self.ledger.epoch is not None:
            with contextlib.suppress(CapsidError, OSError):
                self.ledger.release()

    def __exit__(self, *_: Any) -> None:
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, self.previous or signal.SIG_DFL)
        self._release()


class LedgerReplica:
    """An application's state in SQLite, built by applying a ledger's entries.

    `apply(db, entry)` changes the database for one data entry. Each page of
    entries is applied in one transaction with the index it reached, so a
    crash never applies an entry twice. A snapshot of the ledger is this
    database file.
    """

    def __init__(
        self,
        ledger: Ledger,
        path: str,
        apply: Callable[[sqlite3.Connection, Entry], None],
    ) -> None:
        self.ledger = ledger
        self.path = path
        self.apply = apply
        self.lock = threading.RLock()
        self.db = self._open()

    def _open(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        db.execute(
            "CREATE TABLE IF NOT EXISTS _capsid_ledger"
            " (id INTEGER PRIMARY KEY CHECK (id = 1), last_applied INTEGER NOT NULL)"
        )
        db.execute("INSERT OR IGNORE INTO _capsid_ledger VALUES (1, 0)")
        return db

    @property
    def last_applied(self) -> int:
        with self.lock:
            return self.db.execute(
                "SELECT last_applied FROM _capsid_ledger WHERE id = 1"
            ).fetchone()[0]

    def catch_up(self, wait: float = 0) -> int:
        """Apply the next page of entries, waiting up to `wait` seconds for
        one, and return how many entries it held."""
        start = self.last_applied + 1
        # The read waits outside the lock, so queries go on meanwhile.
        page = self.ledger.read(start, wait=wait)
        with self.lock:
            if self.last_applied + 1 != start:
                # Another thread applied this page first.
                return 0
            if page.snapshot is not None and page.snapshot.index >= start:
                self._install(page.snapshot.index)
                return 0
            if not page.entries:
                return 0
            self.db.execute("BEGIN IMMEDIATE")
            try:
                for entry in page.entries:
                    if entry.kind == "data":
                        self.apply(self.db, entry)
                self.db.execute(
                    "UPDATE _capsid_ledger SET last_applied = ? WHERE id = 1",
                    (page.entries[-1].index,),
                )
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.db.execute("COMMIT")
            return len(page.entries)

    def _install(self, index: int) -> None:
        snapshot = self.ledger.snapshot(index)
        directory = os.path.dirname(os.path.abspath(self.path))
        handle, temporary = tempfile.mkstemp(dir=directory, suffix=".snapshot")
        try:
            with os.fdopen(handle, "wb") as file:
                file.write(snapshot.data)
                file.flush()
                os.fsync(file.fileno())
            self.db.close()
            os.replace(temporary, self.path)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temporary)
            raise
        self.db = self._open()

    def barrier(self) -> None:
        """Wait until the state holds every entry acknowledged before the call."""
        tail = self.ledger.tail(linearizable=True)
        while self.last_applied < tail.next - 1:
            self.catch_up(wait=1)

    def propose(self, *entries: bytes | str, request_id: str | None = None) -> Appended:
        """Append the entries and return once the state has applied them."""
        appended = self.ledger.append(*entries, request_id=request_id)
        while self.last_applied < appended.end:
            self.catch_up(wait=1)
        return appended

    def snapshot(self) -> SnapshotRef:
        """Store this database as the ledger's snapshot at the index it reached."""
        with self.lock:
            index = self.last_applied
            directory = os.path.dirname(os.path.abspath(self.path))
            with tempfile.TemporaryDirectory(dir=directory) as scratch:
                copy_path = os.path.join(scratch, "snapshot.sqlite")
                copy = sqlite3.connect(copy_path)
                try:
                    self.db.backup(copy)
                finally:
                    copy.close()
                with open(copy_path, "rb") as file:
                    data = file.read()
        return self.ledger.put_snapshot(index, data)

    def run(self) -> None:
        """Apply entries as they arrive, forever."""
        while True:
            self.catch_up(wait=MAX_WAIT)

    def close(self) -> None:
        with self.lock:
            self.db.close()
