"""Ledgers from inside a sandbox.

A ledger is a log of byte entries kept on up to three workers. An append is
acknowledged once a majority of them wrote it to disk. A sandbox that claims
the ledger becomes its only writer until it releases it or another claims it;
every later write carries the claim's epoch.

    tasks = capsidpy.Ledger("tasks")
    tasks.append(b"first")
    for entry in tasks.follow():
        print(entry.index, entry.data)

A refused write raises `capsidpy.Conflict`, whose `details` say why in
`cause`, such as `expect_next` or `not_holder`, with the ledger's `next`,
`epoch`, and `holder` at that moment.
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
    MAX_LEDGER_WAIT_MS,
    SNAPSHOT_DIGEST_HEADER,
    SNAPSHOT_INDEX_HEADER,
    SNAPSHOT_OBJECTS_TYPE,
)
from capsidpy.errors import Busy, CapsidError, TimedOut, from_body
from capsidpy.guest import (
    Client,
    _bytes,
    _client,
    _milliseconds,
    _request_id,
    _segment,
)

# How long a write is sent again under its request ID while nobody knows its
# outcome or the ledger is busy; the ledger recognizes a retry for 60 s.
RETRY_TIMEOUT = 30.0
RETRY_INTERVAL = 0.5

# The longest a read waits for entries.
MAX_WAIT = MAX_LEDGER_WAIT_MS / 1000

OCTET_STREAM = "application/octet-stream"


class UnknownOutcome(TimedOut):
    """A write that nobody can tell the outcome of: the ledger may hold it, or
    get it later."""


@dataclass(frozen=True)
class Appended:
    index: int
    epoch: int
    generation: int


@dataclass(frozen=True)
class Claimed:
    """What a claim or a release answers: its epoch, and the index of its entry."""

    epoch: int
    index: int
    generation: int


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
    """Entries of a read. When the first one asked for is gone, `trimmed` is the
    snapshot that has what it did, and there are no entries."""

    next: int
    tail: int
    generation: int
    trimmed: SnapshotRef | None
    entries: list[Entry]


@dataclass(frozen=True)
class Tail:
    """Where a ledger ends, and its claim, at one moment. `holder` is the claim's
    `writer` with its `state`, `running`, `stopped`, or `unknown`, and `None`
    when nobody holds the claim."""

    first: int
    next: int
    epoch: int
    generation: int
    holder: dict[str, Any] | None
    snapshot: SnapshotRef | None
    stored_bytes: int
    max_bytes: int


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
        is busy or nobody knows the outcome, for up to `RETRY_TIMEOUT` seconds."""
        headers = _request_id(request_id) | {"content-type": content_type}
        deadline = time.monotonic() + RETRY_TIMEOUT
        unknown: UnknownOutcome | None = None
        while True:
            failure: CapsidError
            try:
                status, _, data = self.client.request(
                    method, self._path(path), query, None, headers, raw
                )
            except (FileNotFoundError, ConnectionRefusedError):
                # The sandbox has no guest API, or ended.
                raise
            except OSError as error:
                failure = unknown = UnknownOutcome(f"the connection failed: {error}")
            else:
                if 200 <= status < 300:
                    return json.loads(data or b"null")
                failure = from_body(data, status)
                if failure.details.get("done") == "unknown":
                    failure = unknown = UnknownOutcome(
                        failure.reason, status=status, details=failure.details
                    )
                    # With a cause, asking again brings the same answer.
                    if "cause" in failure.details:
                        raise failure
                elif not isinstance(failure, Busy):
                    raise failure
            wait = failure.details.get("retry_after_ms", RETRY_INTERVAL * 1000) / 1000
            if time.monotonic() + wait >= deadline:
                raise unknown or failure
            time.sleep(wait)

    def append(
        self,
        entry: bytes | str,
        expect_next: int | None = None,
        request_id: str | None = None,
    ) -> Appended:
        """Append `entry`, at most 1 MiB; a string is stored as UTF-8.

        With `expect_next`, the entry must get that index. Then the same
        `request_id` always gets the first append's answer again, and without
        it for 60 s, from any attempt of this sandbox.
        """
        query = _query(expect_next=expect_next, epoch=self.epoch)
        reply = self._write(
            "POST", "/entries", query, _bytes(entry), OCTET_STREAM, request_id
        )
        return Appended(**reply)

    def read(self, start: int = 1, limit: int | None = None, wait: float = 0) -> Page:
        """The entries from `start`; with `wait`, waits that many seconds for one.

        When `start` was trimmed, the page has `trimmed` and no entries: load
        that snapshot, and read on after its index.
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
            generation=header["generation"],
            trimmed=_snapshot(header.get("trimmed")),
            entries=entries,
        )

    def follow(self, start: int = 1) -> Iterator[SnapshotRef | Entry]:
        """Yield every entry from `start` on, forever.

        When the next one was trimmed, the snapshot that has what it did comes
        in its place, and then the entries after the snapshot.
        """
        while True:
            page = self.read(start, wait=MAX_WAIT)
            if page.trimmed is not None:
                yield page.trimmed
                start = page.trimmed.index + 1
                continue
            yield from page.entries
            start = page.next

    def tail(self) -> Tail:
        """Where the ledger ends, which a majority of its replicas confirm:
        every entry acknowledged before the call is below `next`."""
        reply = self.client.call("GET", self._path("/tail"))
        return Tail(
            first=reply["first"],
            next=reply["next"],
            epoch=reply["epoch"],
            generation=reply["generation"],
            holder=reply.get("holder"),
            snapshot=_snapshot(reply.get("snapshot")),
            stored_bytes=reply["stored_bytes"],
            max_bytes=reply["max_bytes"],
        )

    def claim(
        self, expect_next: int | None = None, request_id: str | None = None
    ) -> Claimed:
        """Become the ledger's only writer, under a new epoch.

        With `expect_next`, the claim succeeds only at that index, so of
        several candidates that read the same tail one wins.
        """
        query = _query(expect_next=expect_next)
        reply = self._write("POST", "/claim", query, b"", OCTET_STREAM, request_id)
        self.epoch = reply["epoch"]
        return Claimed(**reply)

    def release(self, request_id: str | None = None) -> Claimed:
        """Give up the claim; until the next claim the ledger takes no writes."""
        if self.epoch is None:
            raise ValueError("this sandbox has not claimed the ledger")
        query = {"epoch": self.epoch}
        reply = self._write("POST", "/release", query, b"", OCTET_STREAM, request_id)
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
        reply = self._write("PUT", path, query, bytes(data), OCTET_STREAM, request_id)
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

    def trim(self, through: int) -> Trimmed:
        """Drop the entries through `through`, at most the latest snapshot's
        index, and return the first index kept.

        The entries after the oldest snapshot that the ledger keeps stay, and
        so do those of the last 60 s.
        """
        query = _query(through=through, epoch=self.epoch)
        reply = self._write("POST", "/trim", query, b"", OCTET_STREAM, None)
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
