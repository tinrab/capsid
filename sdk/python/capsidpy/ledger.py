"""Ledgers from inside a sandbox.

A ledger is a log of byte entries kept on up to three workers. An append is
acknowledged once a majority of them wrote it to disk. A sandbox that claims
the ledger becomes its only writer until it releases it or another claims it;
every later write carries the claim's epoch.

    tasks = capsidpy.Ledger("tasks")
    tasks.append(b"first", b"second")
    for entry in tasks.follow():
        print(entry.index, entry.data)
"""

import contextlib
import json
import signal
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from capsidpy.constants import (
    LEDGER_ENTRIES_TYPE,
    MAX_LEDGER_WAIT_MS,
    SNAPSHOT_DIGEST_HEADER,
    SNAPSHOT_INDEX_HEADER,
    SNAPSHOT_OBJECTS_TYPE,
)
from capsidpy.errors import CapsidError, TimedOut, from_body
from capsidpy.guest import (
    Client,
    _bytes,
    _client,
    _milliseconds,
    _request_id,
    _segment,
)

# How long a write is sent again under its request ID after a 503, a 504, or
# a dropped connection; the ledger recognizes a retry for 60 s.
RETRY_TIMEOUT = 30.0
RETRY_INTERVAL = 0.5

# The longest a read waits for entries.
MAX_WAIT = MAX_LEDGER_WAIT_MS / 1000


class UnknownOutcome(TimedOut):
    """A write whose retries ran out: the ledger may or may not hold it."""


@dataclass(frozen=True)
class Appended:
    start: int
    end: int
    tail: int
    epoch: int


@dataclass(frozen=True)
class Claimed:
    """What a claim or a release answers: its epoch, and the index of its entry."""

    epoch: int
    index: int


@dataclass(frozen=True)
class Trimmed:
    first: int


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
    request_id: str
    committed_at: int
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

    def __init__(self, name: str, client: Client | None = None) -> None:
        self.name = name
        self.client = _client(client)
        self.epoch: int | None = None

    def _path(self, path: str) -> str:
        return f"/ledgers/{_segment(self.name)}{path}"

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
        is busy or the connection drops, for up to `RETRY_TIMEOUT` seconds."""
        headers = _request_id(request_id) | {"content-type": content_type}
        deadline = time.monotonic() + RETRY_TIMEOUT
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
                    raise UnknownOutcome(
                        refused.reason, status=status, details=refused.details
                    )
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
        reply = self._write(
            "POST", "/entries", query, body, LEDGER_ENTRIES_TYPE, request_id
        )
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
    ) -> Claimed:
        """Become the ledger's only writer, under a new epoch.

        With `expect_next`, the claim succeeds only at that index, so of
        several candidates that read the same tail one wins.
        """
        query = _query(expect_next=expect_next)
        reply = self._write(
            "POST", "/claim", query, b"", LEDGER_ENTRIES_TYPE, request_id
        )
        self.epoch = reply["epoch"]
        return Claimed(**reply)

    def release(self, request_id: str | None = None) -> Claimed:
        """Give up the claim; until the next claim the ledger takes no writes."""
        if self.epoch is None:
            raise ValueError("this sandbox has not claimed the ledger")
        query = {"epoch": self.epoch}
        reply = self._write(
            "POST", "/release", query, b"", LEDGER_ENTRIES_TYPE, request_id
        )
        self.epoch = None
        return Claimed(**reply)

    def holding(
        self, expect_next: int | None = None
    ) -> contextlib.AbstractContextManager[int]:
        """Hold a claim for a `with` block, which gets its epoch; the claim is
        released on exit and when the process gets SIGTERM."""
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
        reply = self._write("PUT", path, query, data, SNAPSHOT_OBJECTS_TYPE, request_id)
        return _snapshot(reply)

    def snapshots(self) -> list[SnapshotRef]:
        """The snapshots the ledger keeps, oldest first."""
        found = self.client.call("GET", self._path("/snapshots"))
        return [_snapshot(value) for value in found]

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
            objects=headers.get("content-type", "").startswith(SNAPSHOT_OBJECTS_TYPE),
        )

    def trim(self, through: int, request_id: str | None = None) -> Trimmed:
        """Drop the entries through `through`, at most the latest snapshot's
        index, and return the first index kept, which is after the oldest
        snapshot the ledger keeps."""
        query = _query(through=through, epoch=self.epoch)
        reply = self._write(
            "POST", "/trim", query, b"", LEDGER_ENTRIES_TYPE, request_id
        )
        return Trimmed(**reply)


class _Holding:
    def __init__(self, ledger: Ledger, expect_next: int | None) -> None:
        self.ledger = ledger
        self.expect_next = expect_next
        self.previous: Any = None

    def __enter__(self) -> int:
        epoch = self.ledger.claim(self.expect_next).epoch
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
