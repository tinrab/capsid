"""A copy of what the shards of a ledger say, made beside the database that writes
them: a search index, a cache, or a feed.

A `Reader` reads every shard and gives the entries to a view, those of a shard in
their order, and those of a shard that was split before those of its successors.
It tells Capsid how far it is, so the ledger keeps what it hasn't read.

    reader = capsidpy.Reader(capsidpy.Ledger("kv"), Index("index.db"))
    with reader:
        ...

A view is any object with these methods:

    positions()        for each shard, by its number, the index of the last entry
                       that the view has; nothing for a new view
    apply(shard, entries, index)
                       applies the entries, which can be none, and records
                       `index` as the position in the shard, in one step
    restore(shard, snapshot)
                       puts what a `capsidpy.Snapshot` has in the place of all that
                       the view has of the shard, and records the snapshot's index
                       as the position, in one step

`shard` is a `capsidpy.ListedShard`, whose `note` says what belongs to it. The view
starts a successor with what it has of the shard before.

The sandbox binds the ledger with `access = "read"` and a name in `reader`. The
view is then the only one of that name.
"""

import sys
import threading
import time
from collections.abc import Mapping
from typing import Any, Protocol

from capsidpy.ledger import (
    MAX_SHARDS,
    Entry,
    Ledger,
    ListedShard,
    Page,
    ShardList,
    Snapshot,
)

# How long work that failed waits before it starts again.
REST = 1.0

# The longest that a reader waits for entries. It then looks for new shards.
TURN = 1.0

# How often it says how far it is.
REPORT_INTERVAL = 1.0


class View(Protocol):
    def positions(self) -> Mapping[int, int]: ...

    def apply(self, shard: ListedShard, entries: list[Entry], index: int) -> None: ...

    def restore(self, shard: ListedShard, snapshot: Snapshot) -> None: ...


class Reader[V: View]:
    """Keeps `view` up to date with `ledger`, in a thread.

    Work that fails, as when the view raises, prints why and starts again a second
    later from the view's positions.
    """

    def __init__(self, ledger: Ledger, view: V) -> None:
        self.ledger = ledger
        self.view = view
        self.closed = threading.Event()
        self._thread: threading.Thread | None = None
        self._listed: dict[int, ListedShard] = {}
        self._version = 0
        # The index of the last entry of each shard that ended.
        self._ends: dict[int, int] = {}
        # What the last reports said, and when the newest was.
        self._reported: dict[int, int] = {}
        self._reported_at = 0.0

    def start(self) -> "Reader[V]":
        """Start to read. Raises when the sandbox doesn't bind the ledger with a
        `reader`."""
        self.ledger.report(self.view.positions())
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:
        self.closed.set()
        if self._thread is not None:
            self._thread.join(TURN + REST)

    def __enter__(self) -> "Reader[V]":
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _run(self) -> None:
        while not self.closed.is_set():
            try:
                self._list(self.ledger.shards(self._version))
                self._read()
                self._report()
            except Exception as error:
                if not self.closed.is_set():
                    print(
                        f"capsid: the reader of ledger {self.ledger.name} failed: "
                        f"{error}",
                        file=sys.stderr,
                    )
                self.closed.wait(REST)

    def _list(self, changes: ShardList) -> None:
        if changes.all:
            self._listed.clear()
        for shard in changes.shards:
            if shard.state == "removed":
                self._listed.pop(shard.shard, None)
            else:
                self._listed[shard.shard] = shard
        self._version = changes.version

    def _read(self) -> None:
        positions = self.view.positions()
        starts: dict[int, int] = {}
        for shard in self._listed.values():
            position = positions.get(shard.shard, 0)
            if self._done(shard.shard, positions):
                continue
            if position == 0 and shard.parent is not None:
                source = shard.parent["shard"]
                if source not in self._listed:
                    # The shard before is gone, and it goes only once this one has
                    # a snapshot.
                    self._restore(shard)
                    continue
                if not self._done(source, positions):
                    continue
            starts[shard.shard] = position + 1
        parts = [
            dict(list(starts.items())[first : first + MAX_SHARDS])
            for first in range(0, len(starts), MAX_SHARDS)
        ]
        if not parts:
            self.closed.wait(TURN)
        for part in parts:
            failed = False
            for read in self.ledger.read_shards(part, wait=TURN / len(parts)):
                if read.page is None:
                    failed = True
                else:
                    self._take(self._listed[read.shard], read.page)
            # A shard without an answer ends the wait at once.
            if failed:
                self.closed.wait(TURN / 10)

    def _done(self, number: int, positions: Mapping[int, int]) -> bool:
        end = self._ends.get(number)
        return end is not None and positions.get(number, 0) >= end

    def _take(self, shard: ListedShard, page: Page) -> None:
        if page.trimmed is not None:
            self._restore(shard)
        elif page.entries:
            written = [entry for entry in page.entries if entry.kind == "data"]
            self.view.apply(shard, written, page.entries[-1].index)
        if page.ended is not None:
            self._ends[shard.shard] = page.ended.index

    def _restore(self, shard: ListedShard) -> None:
        self.view.restore(shard, self.ledger.shard(shard.shard).snapshot())

    def _report(self) -> None:
        if time.monotonic() < self._reported_at + REPORT_INTERVAL:
            return
        changed = {
            shard: index
            for shard, index in self.view.positions().items()
            if shard in self._listed and self._reported.get(shard) != index
        }
        self.ledger.report(changed)
        self._reported |= changed
        self._reported_at = time.monotonic()
