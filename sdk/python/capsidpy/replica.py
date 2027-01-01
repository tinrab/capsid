"""A service's copies of the shards of a ledger.

Capsid says which shards each replica of a service should have. A `Replica`
claims those that it is to hold, follows the others, and builds a state for each
from the shard's entries.

    replica = capsidpy.Replica(capsidpy.Ledger("kv"), lambda shard, parent: Pairs())
    with replica:
        index = replica.shards[0].propose(b'{"key": "a", "value": "1"}')
        replica.shards[0].wait_for(index)

A state is any object with these methods, so the replica knows nothing of how it
stores its data:

    applied()          the index of the last entry the state holds; 0 for a new
                       one, which then starts from the latest snapshot and the
                       entries after it
    apply(entries, index)
                       applies the entries, which can be none, and records
                       `index` with them as what it holds, atomically, or so that
                       applying an entry twice changes nothing
    snapshot()         the state's bytes, or a list of bucket objects, as of
                       `applied()`
    restore(snapshot)  replaces the state with a `capsidpy.Snapshot`
    close()            optional; the replica no longer has the shard

A state whose readers take a lock of its own has it as `lock`, a reentrant one,
which the replica then holds while it writes or applies entries.

A sandbox can have one replica of a ledger, whose sandboxes bind it with
`assign = true`. A program that divides the shards itself uses `Ledger`.
"""

import contextlib
import math
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import Future
from typing import Any, Protocol

from capsidpy.errors import (
    Busy,
    CapsidError,
    Conflict,
    InvalidInput,
    NotFound,
    PermissionDenied,
    StorageFull,
    TimedOut,
)
from capsidpy.ledger import (
    MAX_SHARDS,
    MAX_WAIT,
    Appended,
    AssignedShard,
    End,
    Entry,
    Ledger,
    ListedShard,
    Page,
    Snapshot,
)

# How often a replica looks whether a shard is to be claimed, released, or
# stored as a snapshot.
TICK = 0.05

# How long work that failed waits before it starts again.
REST = 1.0

# The longest that a replica waits for a change of its shards, and for new
# entries. It then says again what it has, and reads the shards that it got.
TURN = 1.0

# How long a replica that closes waits for a write that is under way.
CLOSE_TIMEOUT = 5.0


class State(Protocol):
    def applied(self) -> int: ...

    def apply(self, entries: list[Entry], index: int) -> None: ...

    def snapshot(self) -> bytes | list[dict[str, str]]: ...

    def restore(self, snapshot: Snapshot) -> None: ...


class NotHolder(Conflict):
    """A write on a replica that doesn't hold the shard's claim.

    `holder` holds it, with its `writer`, `state`, and `data`, or is `None` when
    nobody does. Its `data` is what it gave with its claim, such as the address
    to forward the write to.
    """

    def __init__(self, holder: dict[str, Any] | None) -> None:
        super().__init__("this replica doesn't hold the shard's claim")
        self.holder = holder


class ReplicaWriter:
    """The holder's appends, inside `ReplicaShard.writing`.

    Each starts right after the last entry the state applied, or after the
    writer's own append before it, so an append that a newer holder fenced fails
    rather than landing twice.
    """

    def __init__(self, shard: "ReplicaShard", start: int) -> None:
        self._shard = shard
        self._next = start
        self.appended = False

    def append(self, entry: bytes | str, request_id: str | None = None) -> Appended:
        """Append `entry`. Raises `NotHolder` or `Busy` if it isn't in the shard,
        and `UnknownOutcome` if nobody knows."""
        self.appended = True
        with self._shard._refusals():
            appended = self._shard.ledger.append(
                entry, expect_next=self._next, request_id=request_id
            )
        self._next = appended.index + 1
        return appended


class ReplicaShard[S: State]:
    """One shard of the ledger on this replica.

    `listed` is the shard as the ledger's list had it when this replica got it,
    and `role` what Capsid wants this replica to do with it: `hold`, `follow`,
    or `None` once it is to have the shard no longer. The state of a `ready`
    shard follows it, so this replica could serve it. `ended` is set once the
    state has the last entry that the shard gets.
    """

    def __init__(
        self,
        replica: "Replica[S]",
        ledger: Ledger,
        listed: ListedShard,
        state: S,
        derived: bool,
    ) -> None:
        self.ledger = ledger
        self.listed = listed
        self.state = state
        self.role: str | None = None
        self.ready = False
        self.ended: End | None = None
        self._replica = replica
        self._lock = getattr(state, "lock", None) or threading.Lock()
        # The thread whose work runs inside the lock.
        self._inside: int | None = None
        self._closed = False
        # The newest epoch that an entry had.
        self._seen = 0
        # A claim after this request for the list was lost, so only a later
        # answer says whether this replica is still to hold the shard.
        self._doubt = 0
        # Until when to wait for the release of the holder before.
        self._release_by = 0.0
        # The state didn't take the last entries that it was given.
        self._failing = False
        self._snapshot_at = 0
        self._bytes_since = 0
        # The next snapshot is due whatever came since the last: only its
        # parent's entries have what such a shard started with.
        self._due = derived

    @property
    def number(self) -> int:
        return self.ledger.number

    @property
    def holding(self) -> bool:
        """Whether this replica has the shard's claim, as far as it knows."""
        return self.ledger.epoch is not None

    @contextlib.contextmanager
    def _locked(self, timeout: float = -1) -> Iterator[None]:
        if self._inside == threading.get_ident():
            raise InvalidInput(
                "this waits for the end of `writing`, so it cannot run inside"
            )
        if not self._lock.acquire(timeout=timeout):
            raise TimedOut(f"a write to shard {self.number} is still under way")
        self._inside = threading.get_ident()
        try:
            yield
        finally:
            self._inside = None
            self._lock.release()

    def _assign(self, row: AssignedShard | None) -> None:
        self.role = row.role if row else None
        release = (row.release_ms or 0) / 1000 if row else 0
        self._release_by = time.monotonic() + release

    def _lost(self) -> None:
        self.ledger.epoch = None
        self._doubt = self._replica._asked

    @contextlib.contextmanager
    def _refusals(self) -> Iterator[None]:
        """Raise what a failed write means for this replica: whether it has lost
        its claim, or an entry came that its state doesn't have yet."""
        try:
            yield
        except StorageFull:
            self._due = True
            raise
        except Conflict as error:
            if error.details.get("cause") == "expect_next":
                raise Busy(
                    error.reason, status=error.status, details=error.details
                ) from error
            self._lost()
            raise NotHolder(error.details.get("holder")) from error

    def _check_open(self) -> None:
        if self._closed or self._replica.closed.is_set():
            raise Busy(f"this replica has closed shard {self.number}")

    def _take(self, start: int, page: Page) -> None:
        """Apply what a read from `start` brought, unless the state has moved."""
        self._check_open()
        if self.state.applied() + 1 != start:
            return
        if page.trimmed is not None:
            self.state.restore(self.ledger.snapshot(page.trimmed.index))
            self._snapshot_at = page.trimmed.index
            self._bytes_since = 0
        elif page.entries:
            # A claim's data is for those who ask for the holder.
            written = [entry for entry in page.entries if entry.kind == "data"]
            last = page.entries[-1].index
            self.state.apply(written, last)
            if (applied := self.state.applied()) != last:
                raise InvalidInput(
                    f"the state was given index {last}, and says it applied {applied}"
                )
            self._seen = max(self._seen, *(entry.epoch for entry in page.entries))
            self._bytes_since += sum(entry.size_bytes for entry in page.entries)
            if self.ledger.epoch is not None and self.ledger.epoch < self._seen:
                self._lost()
        if page.ended is not None and self.state.applied() >= page.ended.index:
            self.ended = page.ended
            self.ledger.epoch = None

    def _follow(self, start: int, page: Page) -> None:
        """Apply a page of a read that ran outside the lock."""
        with self._locked():
            try:
                self._take(start, page)
            except Exception:
                self.ready = False
                self._failing = True
                raise

    def _reach(self, index: int, deadline: float) -> None:
        """Apply the entries through `index`, and those that come with them."""
        while (applied := self.state.applied()) < index:
            self._check_open()
            wait = min(deadline - time.monotonic(), TURN)
            if wait <= 0:
                raise TimedOut(
                    f"the replica applied {applied} of shard {self.number}, not {index}"
                )
            self._follow(applied + 1, self.ledger.read(applied + 1, wait=wait))

    def wait_for(self, index: int, timeout: float = MAX_WAIT) -> None:
        """Wait until the state has applied `index`, such as one a client got
        back from a write."""
        self._reach(index, time.monotonic() + timeout)

    def barrier(self, timeout: float = MAX_WAIT) -> None:
        """Wait until the state holds every entry acknowledged before the call.
        If the shard then has `ended`, its successors may hold newer ones."""
        deadline = time.monotonic() + timeout
        self._reach(self.ledger.tail().next - 1, deadline)

    def _load(self) -> None:
        """Load the state until it has every entry acknowledged before the call."""
        tail = self.ledger.tail()
        self._snapshot_at = tail.snapshot.index if tail.snapshot else 0
        self._reach(tail.next - 1, math.inf)
        self._failing = False
        self.ready = True

    def _finish(self) -> None:
        """Load the state until it has the shard's last entry."""
        while self.ended is None:
            self._check_open()
            start = self.state.applied() + 1
            self._follow(start, self.ledger.read(start, wait=TURN))

    @contextlib.contextmanager
    def writing(self) -> Iterator[ReplicaWriter]:
        """Run a block as the shard's holder, with every entry applied, to append
        through the `ReplicaWriter`; no other entry is applied meanwhile.

        If the block appends nothing, the replica makes sure afterwards that it
        had seen everything, so what the block read was true. Raises `NotHolder`
        on a replica that doesn't hold the claim.
        """
        with self._locked():
            self._settle()
            writer = ReplicaWriter(self, self.state.applied() + 1)
            yield writer
            if not writer.appended:
                self._confirm()

    def _settle(self) -> None:
        """Apply every entry before the holder's next one."""
        self._check_open()
        if not self.holding or self.role != "hold":
            raise NotHolder(self.ledger.tail().holder)
        while True:
            start = self.state.applied() + 1
            page = self.ledger.read(start)
            self._take(start, page)
            if page.trimmed is None and not page.entries:
                break
        if not self.holding:
            raise NotHolder(self.ledger.tail().holder)

    def _confirm(self) -> None:
        # A read can come from a worker that was cut off, and `tail` can't.
        tail = self.ledger.tail()
        if tail.epoch != self.ledger.epoch:
            self._lost()
            raise NotHolder(tail.holder)
        if tail.next != self.state.applied() + 1:
            raise Busy("the shard got an entry that this replica had not seen")

    def propose(self, entry: bytes | str) -> int:
        """Append `entry` as the holder and return its index."""
        with self.writing() as writer:
            return writer.append(entry).index

    def _end(self, successors: list[int]) -> None:
        """End the shard with an entry after the last one applied, so that the
        state has what the successors start with."""
        with self._locked():
            self._settle()
            with self._refusals():
                ended = self.ledger.end(
                    successors, expect_next=self.state.applied() + 1
                )
            self.ended = End(index=ended.index, successors=successors)

    def _tend(self) -> None:
        """Start to claim or release the shard, if one of them is to be done, and
        to store a snapshot if one is due."""
        run = self._replica._run
        if self._failing or self.role != "hold":
            if self.holding:
                run("claim", self, self._release)
        elif not (
            self.holding
            or self.ended is not None
            or self._replica._answered <= self._doubt
        ):
            run("claim", self, self._claim)
        if self.holding and self.ready and self._snapshot_due():
            run("snapshot", self, self._store)

    def _claim(self) -> None:
        if time.monotonic() < self._release_by:
            holder = self.ledger.tail().holder
            if holder and holder.get("state") != "stopped":
                return
        claimed = self.ledger.claim(data=self._replica.data)
        if claimed.epoch < self._seen:
            self._lost()

    def _release(self, timeout: float = -1) -> None:
        """Give the claim up once no write is under way."""
        with self._locked(timeout):
            if not self.holding:
                return
            try:
                # On a conflict, it isn't this replica's any more.
                with contextlib.suppress(Conflict):
                    self.ledger.release()
            finally:
                self._lost()

    def _close(self) -> None:
        """Give up what this replica has of the shard."""
        self._closed = True
        try:
            self._release(CLOSE_TIMEOUT)
        finally:
            if close := getattr(self.state, "close", None):
                close()

    def _snapshot_due(self) -> bool:
        entries = self.state.applied() - self._snapshot_at
        return (
            self._due
            or entries >= self._replica.snapshot_every
            or self._bytes_since >= self._replica.snapshot_bytes
        )

    def _store(self) -> None:
        # The holder before may have stored one that this replica didn't hear of.
        stored = self.ledger.tail().snapshot
        if stored is not None and stored.index > self._snapshot_at:
            self._snapshot_at = stored.index
            self._bytes_since = 0
        else:
            self.store_snapshot()

    def store_snapshot(self) -> int:
        """Store the state as the shard's snapshot, trim the shard to the oldest
        snapshot it keeps, and return the snapshot's index."""
        with self._locked():
            self._bytes_since = 0
            index = self.state.applied()
            data = self.state.snapshot()
        with self._refusals():
            if isinstance(data, list):
                stored = self.ledger.put_snapshot_objects(index, data)
            else:
                stored = self.ledger.put_snapshot(index, data)
            self._snapshot_at = stored.index
            self._due = False
            self.ledger.trim(stored.index)
        return stored.index


class Replica[S: State]:
    """This sandbox's share of the shards of `ledger`.

    `make(shard, parent)` makes the state of a shard, which is a `ListedShard`.
    One that took over from another shard and has no snapshot starts with what
    its half of `parent`, the state of that shard, holds, and with `applied()` at
    0. The parent has all of its entries then, and doesn't change again. For any
    other shard, `parent` is `None`.

    Whoever asks for a shard's holder gets `data`, such as this replica's
    address. The holder stores a snapshot after `snapshot_every` entries or
    `snapshot_bytes` of them.

    `shards` has the shards that this replica has, by their number. One that
    Capsid assigned a moment ago comes once its state is made, and one that ended
    goes once its successors have what they need of it. `listed` has every shard
    of the ledger, with its note and holder, and can be a few seconds old.

    Work that fails in the background, as when a state's `apply` raises, prints
    why and starts again a second later.
    """

    def __init__(
        self,
        ledger: Ledger,
        make: Callable[[ListedShard, S | None], S],
        data: str = "",
        snapshot_every: int = 1000,
        snapshot_bytes: int = 64 * 1024 * 1024,
    ) -> None:
        self.ledger = ledger
        self.make = make
        self.data = data
        self.snapshot_every = snapshot_every
        self.snapshot_bytes = snapshot_bytes
        self.shards: dict[int, ReplicaShard[S]] = {}
        self.listed: Mapping[int, ListedShard] = {}
        self.closed = threading.Event()
        # What Capsid wants this replica to have.
        self._assigned: dict[int, AssignedShard] = {}
        # The shards that this replica made in a split and claimed, until
        # Capsid's list has them.
        self._adopted: dict[int, Ledger] = {}
        # How many requests for the list of shards were sent, and the last of
        # them that was answered.
        self._asked = 0
        self._answered = 0
        self._version: str | None = None
        self._list_version = 0
        # Guards the maps above, and those of the work that runs.
        self._maps = threading.Lock()
        self._opening: dict[int, Future[ReplicaShard[S]]] = {}
        self._running: dict[tuple[str, int], threading.Thread] = {}

    def start(self) -> "Replica[S]":
        """Ask for this replica's shards, and have them served in threads. Raises
        when the sandbox doesn't bind the ledger with `assign`."""
        with contextlib.suppress(Busy, TimedOut):
            self._ask(0)
        for work in (self._ask, self._list, self._follow, self._tend):
            threading.Thread(target=self._forever, args=(work,), daemon=True).start()
        return self

    def close(self) -> None:
        """Stop the threads, and release the claims."""
        self.closed.set()
        with self._maps:
            running = list(self._running.values())
        end = time.monotonic() + CLOSE_TIMEOUT
        for thread in running:
            thread.join(max(0.0, end - time.monotonic()))
        for shard in list(self.shards.values()):
            with contextlib.suppress(CapsidError, OSError):
                shard._close()

    def __enter__(self) -> "Replica[S]":
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _report(self, error: Exception) -> None:
        if not self.closed.is_set():
            print(
                f"capsid: the replica of ledger {self.ledger.name} failed: {error}",
                file=sys.stderr,
            )

    def _forever(self, work: Callable[[], None]) -> None:
        while not self.closed.is_set():
            try:
                work()
            except Exception as error:
                self._report(error)
                self.closed.wait(REST)

    def _run(self, kind: str, shard: ReplicaShard[S], work: Callable[[], None]) -> None:
        self._start((kind, shard.number), work)

    def _start(self, key: tuple[str, int], work: Callable[[], None]) -> None:
        """Run `work` in a thread, unless the last of its kind still runs or
        rests after it failed."""

        def run() -> None:
            try:
                work()
            except Exception as error:
                self._report(error)
                self.closed.wait(REST)
            finally:
                with self._maps:
                    del self._running[key]

        with self._maps:
            if key in self._running:
                return
            thread = threading.Thread(target=run, daemon=True)
            self._running[key] = thread
            thread.start()

    def _ask(self, wait: float = TURN) -> None:
        """Say which shards this replica could serve, and take the list of those
        that it should have. While nobody answers, it keeps what it has."""
        self._asked += 1
        asked = self._asked
        ready = [shard.number for shard in list(self.shards.values()) if shard.ready]
        try:
            answer = self.ledger.assigned(self._version, ready, wait)
        except (PermissionDenied, NotFound):
            if asked == 1:
                raise
            # A fork of a replica isn't one of the service's, and has no shards.
            rows: Iterable[AssignedShard] = ()
            self.closed.wait(REST)
        else:
            self._version = answer.version
            rows = answer.shards
        with self._maps:
            self._assigned = {row.shard: row for row in rows}
            for shard in self.shards.values():
                self._assign(shard)
            self._answered = asked

    def _assign(self, shard: ReplicaShard[S]) -> None:
        row = self._assigned.get(shard.number)
        parent = shard.listed.parent
        source = self._assigned.get(parent["shard"]) if parent else None
        if row is not None or source is None or source.role != "hold":
            self._adopted.pop(shard.number, None)
        if shard.number in self._adopted:
            row = AssignedShard(shard=shard.number, role="hold")
        shard._assign(row)

    def _list(self) -> None:
        changes = self.ledger.shards(self._list_version, wait=MAX_WAIT)
        with self._maps:
            listed = {} if changes.all else dict(self.listed)
            for shard in changes.shards:
                if shard.state == "removed":
                    listed.pop(shard.shard, None)
                else:
                    listed[shard.shard] = shard
            self.listed = listed
            self._list_version = changes.version

    def _follow(self) -> None:
        """Apply what came for any of the shards."""
        starts = [
            (shard.number, shard.state.applied() + 1)
            for shard in list(self.shards.values())
            if shard.ready and shard.ended is None
        ]
        if not starts:
            self.closed.wait(TICK)
            return
        parts = [
            dict(starts[first : first + MAX_SHARDS])
            for first in range(0, len(starts), MAX_SHARDS)
        ]
        failed = False
        for part in parts:
            for read in self.ledger.read_shards(part, wait=TURN / len(parts)):
                failed = failed or read.failure is not None
                shard = self.shards.get(read.shard)
                if shard is None or read.page is None:
                    continue
                try:
                    shard._follow(part[read.shard], read.page)
                except Exception as error:
                    self._report(error)
        # A shard without an answer, whose sequencer moves, ends the wait at once.
        if failed:
            self.closed.wait(TICK)

    def _tend(self) -> None:
        if self.closed.wait(TICK):
            return
        for number in list(self._assigned):
            shard = self.shards.get(number)
            if shard is None or not shard.ready:
                self._start(("load", number), lambda number=number: self._load(number))
        for shard in list(self.shards.values()):
            shard._tend()
            if shard.role is None and not shard.holding and not self._needs(shard):
                with self._maps:
                    del self.shards[shard.number]
                self._run("close", shard, shard._close)

    def _needs(self, shard: ReplicaShard[S]) -> bool:
        """Whether something here still works with the state of a shard that this
        replica isn't to have any more."""
        with self._maps:
            if any(number == shard.number for _, number in self._running):
                return True
            for other in self._assigned:
                listed = self.listed.get(other)
                parent = listed.parent if listed else None
                if other not in self.shards and (
                    listed is None or (parent and parent["shard"] == shard.number)
                ):
                    return True
            return False

    def _load(self, number: int) -> None:
        self._open(number)._load()

    def _open(self, number: int) -> ReplicaShard[S]:
        """The shard with its state, which may lack entries."""
        with self._maps:
            if number in self.shards:
                return self.shards[number]
            opening = self._opening.get(number)
            mine = opening is None
            if opening is None:
                opening = self._opening[number] = Future()
        if not mine:
            return opening.result()
        try:
            opening.set_result(self._create(number))
        except BaseException as error:
            opening.set_exception(error)
        with self._maps:
            del self._opening[number]
        return opening.result()

    def _create(self, number: int) -> ReplicaShard[S]:
        listed = self._find(number)
        if listed.parent is None:
            return self._add(listed, self.make(listed, None), derived=False)
        # The entries of such a shard don't say what it started with.
        ledger = self.ledger.shard(number)
        snapshots = ledger.snapshots()
        if not snapshots:
            source = self._open(listed.parent["shard"])
            source._finish()
            return self._add(listed, self.make(listed, source.state), derived=True)
        state = self.make(listed, None)
        if state.applied() == 0:
            state.restore(ledger.snapshot(snapshots[-1].index))
        return self._add(listed, state, derived=False)

    def _add(self, listed: ListedShard, state: S, derived: bool) -> ReplicaShard[S]:
        with self._maps:
            number = listed.shard
            ledger = self._adopted.get(number) or self.ledger.shard(number)
            shard = ReplicaShard(self, ledger, listed, state, derived)
            self._assign(shard)
            self.shards[number] = shard
            return shard

    def _find(self, number: int) -> ListedShard:
        while (listed := self.listed.get(number)) is None:
            if self.closed.wait(TICK):
                raise Busy("the replica is closed")
        return listed

    def split(
        self, shard: ReplicaShard[S], notes: Iterable[str]
    ) -> list[ReplicaShard[S]]:
        """End `shard`, which this replica holds, and have a new shard for each of
        `notes` take over from it.

        Each starts with the state that `make` takes from the one of `shard`, and
        this replica holds them all. Before the end, the new shards are made and
        claimed while `shard` still takes writes. If this fails, `shard` stays as
        it is, unless the outcome is unknown.
        """
        if not shard.holding:
            raise NotHolder(shard.ledger.tail().holder)
        with shard._refusals():
            created = shard.ledger.create_successors(notes)
        try:
            for each in created:
                ledger = self.ledger.shard(each.shard)
                ledger.claim(data=self.data)
                self._adopted[each.shard] = ledger
            shard._end([each.shard for each in created])
        except BaseException:
            for each in created:
                self._adopted.pop(each.shard, None)
            raise
        with self._maps:
            self.listed = {each.shard: each for each in created} | dict(self.listed)
        children = [self._open(each.shard) for each in created]
        for child in children:
            child._load()
        return children
