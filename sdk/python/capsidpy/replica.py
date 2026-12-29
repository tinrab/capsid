"""A replica of an application's state, built by following a ledger.

A replica follows one ledger and applies its entries to a state. One replica
at a time holds the ledger's claim and appends; when it stops, hands over, or
crashes, another claims the ledger and continues from the same index.

    replica = capsidpy.Replica(capsidpy.Ledger("kv"), state)
    with replica:
        index = replica.propose(b'{"key": "a", "value": "1"}')
        replica.wait_for(index)

The state is any object with four methods, so the replica knows nothing of
how it stores its data:

    applied()          the index of the last entry the state holds; 0 for a
                       state kept only in memory, which then starts from the
                       latest snapshot and the entries after it
    apply(entries)     applies the entries and records the last one's index
                       with them, atomically, or so that applying an entry
                       twice changes nothing; claims and releases come too,
                       with no data
    snapshot()         the state's bytes, or a list of bucket objects, as of
                       `applied()`
    restore(snapshot)  replaces the state with a `capsidpy.Snapshot`
"""

import contextlib
import signal
import sys
import threading
import time
from collections.abc import Iterator
from typing import Any, Protocol

from capsidpy.errors import CapsidError, Conflict, TimedOut
from capsidpy.guest import Client, _client, handed_over, identity, lifecycle
from capsidpy.ledger import MAX_WAIT, Appended, Entry, Ledger, Snapshot, Tail

# The events after which a replica checks that it still holds its claim.
RECHECK = ("restored", "forked", "woke")


class State(Protocol):
    def applied(self) -> int: ...

    def apply(self, entries: list[Entry]) -> None: ...

    def snapshot(self) -> bytes | list[dict[str, str]]: ...

    def restore(self, snapshot: Snapshot) -> None: ...


class NotHolder(Conflict):
    """A write on a replica that doesn't hold the ledger's claim.

    `holder` is the ledger's holder, with its `writer` and `state`, or `None`
    when no one holds the claim. A server forwards the write to the holder
    name, `holder.SERVICE`.
    """

    def __init__(self, holder: dict[str, Any] | None) -> None:
        super().__init__("this replica doesn't hold the ledger's claim")
        self.holder = holder


class ReplicaWriter:
    """The holder's appends, inside `Replica.writing()`.

    Each append must start at `next`, right after the last entry the state
    applied and the writer's own before it, so an append that a newer holder
    fenced fails rather than landing twice.
    """

    def __init__(self, replica: "Replica") -> None:
        self.replica = replica
        self.next = replica.state.applied() + 1

    def append(self, *entries: bytes | str, request_id: str | None = None) -> Appended:
        replica = self.replica
        try:
            appended = replica.ledger.append(
                *entries, expect_next=self.next, request_id=request_id
            )
        except Conflict as error:
            replica._lost()
            raise NotHolder(replica._holder()) from error
        self.next = appended.end + 1
        return appended


class Replica:
    """A state that follows `ledger`, and claims it when no one holds it.

    With `claim` false, the replica only follows, as on a `ledger:read`
    binding. The holder stores a snapshot every `snapshot_every` entries and
    trims the ledger to the oldest snapshot it keeps. A replica without the
    claim looks for a holder every `interval` seconds. A thread that fails, as
    when the state's `apply` raises, prints why and tries again after as long.
    """

    def __init__(
        self,
        ledger: Ledger,
        state: State,
        snapshot_every: int = 1000,
        claim: bool = True,
        interval: float = 1.0,
        client: Client | None = None,
    ) -> None:
        self.ledger = ledger
        self.state = state
        self.snapshot_every = snapshot_every
        self.claims = claim
        self.interval = interval
        self.client = client or ledger.client
        self.lock = threading.RLock()
        self.stopping = False
        self.closed = threading.Event()
        # Set when the state moves, which may make a snapshot due.
        self.moved = threading.Event()
        self.snapshot_at = state.applied()
        self.me: dict[str, Any] | None = None
        self.threads: list[threading.Thread] = []
        self.previous_handler: Any = None

    @property
    def holding(self) -> bool:
        return self.ledger.epoch is not None

    def start(self) -> "Replica":
        """Follow the ledger, claim it, and answer lifecycle events, in threads."""
        mine = identity(self.client)
        self.me = {key: mine.get(key) for key in ("instance", "attempt")}
        work = [self._follow, self._events, self._snapshots]
        if self.claims:
            work.append(self._claim)
        for target in work:
            thread = threading.Thread(target=self._forever, args=(target,), daemon=True)
            thread.start()
            self.threads.append(thread)
        if threading.current_thread() is threading.main_thread():
            self.previous_handler = signal.signal(signal.SIGTERM, self._terminated)
        return self

    def close(self) -> None:
        """Stop the threads and release the claim if this replica holds it."""
        self.closed.set()
        if threading.current_thread() is threading.main_thread() and self.threads:
            signal.signal(signal.SIGTERM, self.previous_handler or signal.SIG_DFL)
        self._release()

    def __enter__(self) -> "Replica":
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _terminated(self, signum: int, frame: Any) -> None:
        self.close()
        if callable(self.previous_handler):
            self.previous_handler(signum, frame)
        raise SystemExit(128 + signum)

    def _forever(self, work) -> None:
        while not self.closed.is_set():
            try:
                work()
            except Exception as error:
                if not self.closed.wait(self.interval):
                    print(
                        f"capsid: the replica of ledger {self.ledger.name} failed: {error}",
                        file=sys.stderr,
                    )

    def _follow(self) -> None:
        while not self.closed.is_set():
            self.catch_up(wait=MAX_WAIT)

    def _snapshots(self) -> None:
        while not self.closed.is_set():
            self.moved.wait(self.interval)
            self.moved.clear()
            due = self.state.applied() - self.snapshot_at >= self.snapshot_every
            if self.holding and due:
                self.store_snapshot()

    def _events(self) -> None:
        for event in lifecycle(client=self.client):
            if self.closed.is_set():
                return
            if event["kind"] == "stopping":
                self.hand_over()
            elif event["kind"] in RECHECK:
                self._recheck()

    def _claim(self) -> None:
        while not self.closed.wait(self.interval):
            if self.holding or self.stopping:
                continue
            tail = self.ledger.tail(linearizable=True)
            if self._vacant(tail):
                with contextlib.suppress(Conflict):
                    self.ledger.claim(expect_next=tail.next)

    def _vacant(self, tail: Tail) -> bool:
        holder = tail.holder
        if holder is None or holder.get("state") == "stopped":
            return True
        # A process that restarted in the same attempt claims again.
        return self._mine(holder)

    def _mine(self, holder: dict[str, Any] | None) -> bool:
        writer = (holder or {}).get("writer") or {}
        return self.me is not None and all(
            writer.get(key) == value for key, value in self.me.items()
        )

    def _holder(self) -> dict[str, Any] | None:
        with contextlib.suppress(CapsidError, OSError):
            return self.ledger.tail().holder
        return None

    def _lost(self) -> None:
        self.ledger.epoch = None

    def _recheck(self) -> None:
        if not self.holding:
            return
        tail = self.ledger.tail(linearizable=True)
        if tail.epoch != self.ledger.epoch or not self._mine(tail.holder):
            self._lost()

    def _release(self) -> None:
        with self.lock:
            if self.holding:
                with contextlib.suppress(CapsidError, OSError):
                    self.ledger.release()
                self._lost()

    def hand_over(self) -> None:
        """Release the claim for good and tell Capsid the stop may continue."""
        self.stopping = True
        self._release()
        handed_over(_client(self.client))

    def catch_up(self, wait: float = 0, until: int | None = None) -> int:
        """Apply the next page of entries, waiting up to `wait` seconds for
        one, and return the index the state reached; read nothing once the
        state holds `until`."""
        start = self.state.applied() + 1
        if until is not None and start > until:
            return start - 1
        # The read waits outside the lock, so writes and reads continue.
        page = self.ledger.read(start, wait=wait)
        with self.lock:
            if self.state.applied() + 1 == start and not self.closed.is_set():
                if page.snapshot is not None and page.snapshot.index >= start:
                    self.state.restore(self.ledger.snapshot(page.snapshot.index))
                    self.snapshot_at = self.state.applied()
                elif page.entries:
                    self.state.apply(page.entries)
                    self.moved.set()
            return self.state.applied()

    def store_snapshot(self) -> int:
        """Store the state as the ledger's snapshot and trim the ledger to the
        oldest snapshot it keeps; returns the snapshot's index."""
        with self.lock:
            index = self.state.applied()
            data = self.state.snapshot()
        try:
            if isinstance(data, list):
                stored = self.ledger.put_snapshot_objects(index, data)
            else:
                stored = self.ledger.put_snapshot(index, data)
            self.ledger.trim(stored.index)
        except Conflict:
            self._lost()
            raise
        self.snapshot_at = stored.index
        return stored.index

    @contextlib.contextmanager
    def writing(self) -> Iterator[ReplicaWriter]:
        """Hold the replica's lock as its holder, with every entry before the
        holder's own applied, to append through the `ReplicaWriter`.

        Raises `NotHolder` on a replica that doesn't hold the claim.
        """
        with self.lock:
            if not self.holding or self.stopping or self.closed.is_set():
                raise NotHolder(self._holder())
            while True:
                page = self.ledger.read(self.state.applied() + 1)
                if page.snapshot is not None:
                    self.state.restore(self.ledger.snapshot(page.snapshot.index))
                    continue
                if not page.entries:
                    break
                self.state.apply(page.entries)
            try:
                yield ReplicaWriter(self)
            finally:
                self.moved.set()

    def propose(self, *entries: bytes | str, timeout: float = MAX_WAIT) -> int:
        """Append the entries as the holder and return the last one's index
        once the state has applied them."""
        with self.writing() as writer:
            appended = writer.append(*entries)
        return self.wait_for(appended.end, timeout)

    def barrier(self, timeout: float = MAX_WAIT) -> int:
        """Wait until the state holds every entry acknowledged before the
        call, and return its index."""
        tail = self.ledger.tail(linearizable=True)
        return self.wait_for(tail.next - 1, timeout)

    def wait_for(self, index: int, timeout: float = MAX_WAIT) -> int:
        """Wait until the state has applied `index`, such as one a client got
        back from a write, and return the index it reached."""
        deadline = time.monotonic() + timeout
        while True:
            applied = self.state.applied()
            if applied >= index:
                return applied
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimedOut(f"the replica applied {applied}, not yet {index}")
            self.catch_up(wait=min(remaining, 1.0), until=index)
