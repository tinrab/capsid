"""Ledgers from inside a sandbox.

A ledger is a log of byte entries kept on up to three workers. An append is
acknowledged once a majority of them wrote it to disk. A sandbox that claims
the ledger becomes its only writer until it releases it or another claims it;
every later write carries the claim's epoch.

A ledger can have several shards, each a log with its own claim and snapshots.
Everything here is about shard 0 unless `Ledger.shard` chose another.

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
import uuid
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

from capsidpy.constants import (
    MAX_LEDGER_WAIT_MS,
    SNAPSHOT_DIGEST_HEADER,
    SNAPSHOT_INDEX_HEADER,
    SNAPSHOT_OBJECTS_TYPE,
)
from capsidpy.errors import Busy, CapsidError, TimedOut, from_body, from_fields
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

# How many shards one request can name.
MAX_SHARDS = 1000

OCTET_STREAM = "application/octet-stream"
ENTRIES = "application/x-capsid-entries"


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
    """What a claim, a release, or an end answers: its epoch, and the index of
    its entry."""

    epoch: int
    index: int
    generation: int


@dataclass(frozen=True)
class Trimmed:
    first: int
    generation: int


@dataclass(frozen=True)
class SnapshotRef:
    index: int
    size_bytes: int
    digest: str
    epoch: int
    holder: dict[str, Any] | None = None
    objects: bool = False


@dataclass(frozen=True)
class End:
    """How a shard ended: the index of its last entry, and the shards that take
    over from it."""

    index: int
    successors: list[int] = field(default_factory=list)


@dataclass(frozen=True)
class Entry:
    """An entry of `kind` `data`, or one that a `claim`, a `release`, or the
    `end` of the shard left. `claim` is the index of the claim it was written
    under."""

    index: int
    generation: int
    epoch: int
    kind: str
    writer: dict[str, Any]
    request_id: str
    committed_at: int
    size_bytes: int
    data: bytes
    claim: int | None = None
    successors: list[int] = field(default_factory=list)

    def text(self) -> str:
        return self.data.decode()

    def json(self) -> Any:
        return json.loads(self.data)


@dataclass(frozen=True)
class Page:
    """Entries of a read. When the first one asked for is gone, `trimmed` is the
    snapshot that has what it did, and there are no entries. Nothing comes after
    the index of `ended`."""

    next: int
    tail: int
    generation: int
    trimmed: SnapshotRef | None
    entries: list[Entry]
    ended: End | None = None


@dataclass(frozen=True)
class Tail:
    """Where a shard stands, and its claim, at one moment. `holder` is the claim's
    `writer` and `data` with its `state`, `running`, `stopped`, or `unknown`, and
    `None` when nobody holds the claim."""

    first: int
    next: int
    epoch: int
    generation: int
    holder: dict[str, Any] | None
    snapshot: SnapshotRef | None
    stored_bytes: int
    max_bytes: int
    ended: End | None = None


@dataclass(frozen=True)
class ListedShard:
    """A shard in the list of its ledger, which can be some seconds old.

    `note` is what the program that created it wrote there. `parent` has the
    `shard` it follows, and the `epoch` at which that one ends. It takes entries
    while it is `writable`: once its parent ended, and until its own end.
    """

    shard: int
    version: int
    state: str
    writable: bool
    epoch: int
    note: str | None = None
    parent: dict[str, int] | None = None
    ended: End | None = None
    holder: dict[str, Any] | None = None
    snapshot: SnapshotRef | None = None


@dataclass(frozen=True)
class ShardList:
    """The shards that changed after a version, and the `version` to ask after
    next. With `all`, these are all there are, and any other is gone."""

    version: int
    all: bool
    shards: list[ListedShard]


@dataclass(frozen=True)
class AssignedShard:
    """A shard that this replica of a service should have, and its `role`: to
    `hold` its claim or to `follow` it. With `release_ms`, a replica that is to
    give the claim up gets that long before this one takes it."""

    shard: int
    role: str
    release_ms: int | None = None


@dataclass(frozen=True)
class AssignedShards:
    """All that this replica should have, and the `version` to ask after next."""

    version: str
    shards: list[AssignedShard]


@dataclass(frozen=True)
class ShardRead:
    """What `Ledger.read_shards` says of one shard: a `page`, or a `failure`."""

    shard: int
    page: Page | None = None
    failure: CapsidError | None = None


@dataclass(frozen=True)
class ShardTail:
    shard: int
    tail: Tail | None = None
    failure: CapsidError | None = None


@dataclass(frozen=True)
class AppendTo:
    """One entry of `Ledger.append_all`. The same `request_id` asks again for
    one whose outcome isn't known."""

    shard: int
    data: bytes | str
    epoch: int | None = None
    expect_next: int | None = None
    request_id: str = field(default_factory=lambda: str(uuid.uuid4()))


@dataclass(frozen=True)
class ShardAppend:
    """What came of one entry: it was `appended`, or refused with a `failure`, or
    not written since the one `after` which it comes in the same shard wasn't."""

    append: AppendTo
    appended: Appended | None = None
    failure: CapsidError | None = None
    after: AppendTo | None = None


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


def _end(value: dict[str, Any] | None) -> End | None:
    return None if value is None else End(**value)


def _page(header: dict[str, Any], bodies: Iterator[bytes]) -> Page:
    entries = [Entry(**fields, data=next(bodies)) for fields in header["entries"]]
    return Page(
        next=header["next"],
        tail=header["tail"],
        generation=header["generation"],
        trimmed=_snapshot(header.get("trimmed")),
        entries=entries,
        ended=_end(header.get("ended")),
    )


def _tail(reply: dict[str, Any]) -> Tail:
    return Tail(
        first=reply["first"],
        next=reply["next"],
        epoch=reply["epoch"],
        generation=reply["generation"],
        holder=reply.get("holder"),
        snapshot=_snapshot(reply.get("snapshot")),
        stored_bytes=reply["stored_bytes"],
        max_bytes=reply["max_bytes"],
        ended=_end(reply.get("ended")),
    )


def _listed(value: dict[str, Any]) -> ListedShard:
    parts = {
        "ended": _end(value.get("ended")),
        "snapshot": _snapshot(value.get("snapshot")),
    }
    return ListedShard(**value | parts)


def _query(**values: Any) -> dict[str, Any]:
    return {name: value for name, value in values.items() if value is not None}


class Ledger:
    """One shard of a ledger bound to this sandbox, selected by its binding name.

    It is shard 0, the only one of most ledgers, unless `shard` chose another.
    After `claim`, it keeps the epoch and sends it with every write.
    """

    def __init__(
        self, name: str, client: Client | None = None, number: int = 0
    ) -> None:
        self.name = name
        self.number = number
        self.client = _client(client)
        self.epoch: int | None = None

    def shard(self, number: int) -> "Ledger":
        """Another shard of this ledger, with a claim of its own."""
        return Ledger(self.name, self.client, number)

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
        query = {"shard": self.number} | query
        headers = _request_id(request_id) | {"content-type": content_type}
        # The first clock stands still while the sandbox is captured, and the
        # ledger's memory of the request doesn't.
        deadline = time.monotonic() + RETRY_TIMEOUT
        wall_deadline = time.time() + RETRY_TIMEOUT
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
                # Past the append rate, it says when to ask again.
                elif (
                    not isinstance(failure, Busy)
                    and "retry_after_ms" not in failure.details
                ):
                    raise failure
            wait = failure.details.get("retry_after_ms", RETRY_INTERVAL * 1000) / 1000
            if (
                time.monotonic() + wait >= deadline
                or time.time() + wait >= wall_deadline
            ):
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
            shard=self.number,
            limit=limit,
            wait_ms=_milliseconds(min(wait, MAX_WAIT)),
            **{"from": start},
        )
        status, _, data = self.client.request("GET", self._path("/entries"), query)
        if not 200 <= status < 300:
            raise from_body(data, status)
        head, *bodies = decode_frames(data)
        return _page(json.loads(head), iter(bodies))

    def follow(self, start: int = 1) -> Iterator[SnapshotRef | Entry]:
        """Yield every entry from `start` on, until the shard ends.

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
            if page.ended is not None and start > page.ended.index:
                return

    def tail(self) -> Tail:
        """Where the ledger ends, which a majority of its replicas confirm:
        every entry acknowledged before the call is below `next`."""
        query = {"shard": self.number}
        return _tail(self.client.call("GET", self._path("/tail"), query))

    def claim(
        self,
        expect_next: int | None = None,
        request_id: str | None = None,
        data: str = "",
    ) -> Claimed:
        """Become the ledger's only writer, under a new epoch.

        With `expect_next`, the claim succeeds only at that index, so of
        several candidates that read the same tail one wins. Whoever asks for
        the holder gets `data`, at most 1 KiB, such as this program's address.
        """
        query = _query(expect_next=expect_next)
        reply = self._write(
            "POST", "/claim", query, data.encode(), OCTET_STREAM, request_id
        )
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

    def end(
        self,
        successors: Iterable[int] = (),
        expect_next: int | None = None,
        request_id: str | None = None,
    ) -> Claimed:
        """Close this shard for good, and have `successors` take over from it.

        They come from `create_successors` under the claim that this program
        holds now. A shard that follows another one ends only once it has a
        snapshot of its own.
        """
        if self.epoch is None:
            raise ValueError("this sandbox has not claimed the ledger")
        query = _query(epoch=self.epoch, expect_next=expect_next)
        body = json.dumps({"successors": list(successors)}).encode()
        reply = self._write("POST", "/end", query, body, "application/json", request_id)
        self.epoch = None
        return Claimed(**reply)

    def shards(self, after: int = 0, wait: float = 0) -> ShardList:
        """The shards of the ledger that changed after version `after`, or all of
        them for 0; with `wait`, waits that many seconds for a change."""
        query = {"after": after, "wait_ms": _milliseconds(min(wait, MAX_WAIT))}
        reply = self.client.call("GET", self._path("/shards"), query)
        return ShardList(
            version=reply["version"],
            all=reply.get("all", False),
            shards=[_listed(value) for value in reply["shards"]],
        )

    def assigned(
        self, after: str | None = None, ready: Iterable[int] = (), wait: float = 0
    ) -> AssignedShards:
        """The shards that this replica of a service should have, whose binding of
        the ledger has `assign`.

        It says that it could hold those in `ready`, and with `after`, waits up to
        `wait` seconds, at most 3, for another version. One that doesn't ask for
        10 seconds loses its shards.
        """
        body = _query(
            ledger=self.name,
            after=after,
            ready=list(ready),
            wait_ms=_milliseconds(wait),
        )
        reply = self.client.call("POST", "/self/shards", body=body)
        return AssignedShards(
            version=reply["version"],
            shards=[AssignedShard(**row) for row in reply["shards"]],
        )

    def create_shards(
        self, notes: Iterable[str | None], request_id: str | None = None
    ) -> list[ListedShard]:
        """Create a shard for each of `notes`, all or none.

        A note is up to 1 KiB of text that says what the shard is for, such as
        its range of keys. The same `request_id` returns the same shards.
        """
        return self._create([_query(note=note) for note in notes], request_id)

    def create_successors(
        self, notes: Iterable[str | None], request_id: str | None = None
    ) -> list[ListedShard]:
        """Create shards that are to take over from this one, which this program
        holds. They can be claimed at once, and take entries after `end`."""
        if self.epoch is None:
            raise ValueError("this sandbox has not claimed the ledger")
        parent = {"shard": self.number, "epoch": self.epoch}
        shards = [_query(note=note, parent=parent) for note in notes]
        return self._create(shards, request_id)

    def _create(
        self, shards: list[dict[str, Any]], request_id: str | None
    ) -> list[ListedShard]:
        body = {"request_id": request_id or str(uuid.uuid4()), "shards": shards}
        reply = self.client.call("POST", self._path("/shards"), body=body)
        return [_listed(value) for value in reply]

    def read_shards(
        self, starts: Mapping[int, int], limit: int | None = None, wait: float = 0
    ) -> list[ShardRead]:
        """The entries of many shards, each from its own start; with `wait`,
        waits that many seconds until one of them has some.

        Only the shards that have entries, were trimmed, ended, or didn't answer
        are in the reply. Up to 1,000 shards fit in one request.
        """
        body = _query(
            shards=[{"shard": shard, "from": start} for shard, start in starts.items()],
            wait_ms=_milliseconds(min(wait, MAX_WAIT)),
            limit=limit,
        )
        status, _, data = self.client.request("POST", self._path("/read"), body=body)
        if not 200 <= status < 300:
            raise from_body(data, status)
        head, *frames = decode_frames(data)
        bodies = iter(frames)
        return [
            ShardRead(
                shard=read["shard"],
                page=_page(read["page"], bodies) if "page" in read else None,
                failure=from_fields(read["failure"]) if "failure" in read else None,
            )
            for read in json.loads(head)
        ]

    def tails(self, shards: Iterable[int]) -> list[ShardTail]:
        """The `tail` of many shards, up to 1,000."""
        body = {"shards": list(shards)}
        reply = self.client.call("POST", self._path("/tail"), body=body)
        return [
            ShardTail(
                shard=found["shard"],
                tail=_tail(found["tail"]) if "tail" in found else None,
                failure=from_fields(found["failure"]) if "failure" in found else None,
            )
            for found in reply
        ]

    def report(self, positions: Mapping[int, int]) -> None:
        """Say how far this sandbox is, whose binding of the ledger has a
        `reader`: for each shard, the index of the last entry that it needs no
        more. The ledger keeps those after it, within its `hold_mib`."""
        rows = [{"shard": shard, "index": index} for shard, index in positions.items()]
        # An empty report says that this is the reader.
        for first in range(0, len(rows) or 1, MAX_SHARDS):
            body = {"positions": rows[first : first + MAX_SHARDS]}
            self.client.call("PUT", self._path("/reader"), body=body)

    def append_all(self, appends: Iterable[AppendTo]) -> list[ShardAppend]:
        """Append up to 1,000 entries, of 4 MiB in all, to one shard or many.

        Those for one shard are written in their order, up to the first that is
        refused. Nothing is promised between shards. Nothing is sent again: what
        came of each entry is in the reply, in the order of `appends`, and never
        raised.
        """
        appends = list(appends)
        head = [
            _query(
                shard=append.shard,
                request_id=append.request_id,
                epoch=append.epoch,
                expect_next=append.expect_next,
            )
            for append in appends
        ]
        frames = [json.dumps(head).encode(), *(_bytes(each.data) for each in appends)]
        status, _, data = self.client.request(
            "POST",
            self._path("/append"),
            headers={"content-type": ENTRIES},
            raw=encode_frames(frames),
        )
        if not 200 <= status < 300:
            raise from_body(data, status)
        lines = sorted(
            map(json.loads, data.splitlines()), key=lambda line: line["append"]
        )
        return [_outcome(line, appends) for line in lines]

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
        query = {"shard": self.number}
        found = self.client.call("GET", self._path("/snapshots"), query)
        return [_snapshot(value) for value in found]

    def snapshot(self, index: int | str = "latest") -> Snapshot:
        """The bytes of the snapshot at `index`, or the latest."""
        status, headers, data = self.client.request(
            "GET", self._path(f"/snapshots/{index}"), {"shard": self.number}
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


def _outcome(line: dict[str, Any], appends: list[AppendTo]) -> ShardAppend:
    append = appends[line["append"]]
    if "appended" in line:
        return ShardAppend(append, appended=Appended(**line["appended"]))
    if "failed" in line:
        return ShardAppend(append, failure=from_fields(line["failed"]))
    return ShardAppend(append, after=appends[line["skipped"]["after"]])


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
