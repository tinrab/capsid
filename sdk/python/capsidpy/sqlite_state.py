"""A SQLite database as the state of a ledger's shard, replicated page by page.

The holder runs each transaction in WAL mode, reads the pages it changed from
the write-ahead log, and appends them as one entry; the transaction counts
only once the ledger acknowledges the entry. Every other replica writes the
entry's pages into its own copy of the file. Pages replay the same way on
every replica, where statements would not: `random()`, the time, and query
plans differ.

    def make(shard, parent):
        return capsidpy.SQLiteState("/data/app.sqlite")

    with capsidpy.Replica(capsidpy.Ledger("app"), make) as replica:
        shard = replica.shards[0]
        with shard.state.transaction(shard) as write:
            write.execute("INSERT INTO t VALUES (?)", (1,))
        index = write.index
        rows = shard.state.query("SELECT * FROM t")

One transaction changes at most the pages that fit in one entry, 1 MiB
after compression.
"""

import contextlib
import json
import os
import sqlite3
import struct
import tempfile
import threading
import zlib
from collections.abc import Iterator
from typing import Any

from capsidpy.errors import Busy, InvalidInput
from capsidpy.ledger import Entry, Snapshot, decode_frames, encode_frames
from capsidpy.replica import ReplicaShard

# SQLite's write-ahead log (https://sqlite.org/fileformat.html, "The WAL File
# Format"): a 32-byte header, then frames of a 24-byte header and one page.
WAL_HEADER = 32
FRAME_HEADER = 24
WAL_MAGIC = (0x377F0682, 0x377F0683)

CHECKPOINT = "PRAGMA wal_checkpoint(TRUNCATE)"

MAX_ENTRY_BYTES = 1024 * 1024


class SQLiteState:
    """A SQLite file at `path`, with the index it reached beside it in
    `PATH.applied`.

    That file also has the last entry that may have pages in the database.
    While it is past the index, as after a crash between two pages, reads
    raise `capsidpy.Busy` until the entries between them are applied.

    Reads go through `query`, or `connection()` under `lock`; writes go
    through `transaction` on the replica that holds the claim, since the
    connection takes no writes outside one. The replica holds `lock` too while it
    writes or applies entries.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        self.index_path = path + ".applied"
        self.lock = threading.RLock()
        self.db: sqlite3.Connection | None = None
        self.index = self.touched = 0
        with contextlib.suppress(FileNotFoundError), open(self.index_path) as file:
            self.index, self.touched = map(int, file.read().split())
        # Whatever a log left by a crash holds was never acknowledged, or
        # the ledger holds it after `index`.
        self._discard_log()

    def applied(self) -> int:
        return self.index

    def connection(self) -> sqlite3.Connection:
        """The state's one connection; hold `lock` while using it."""
        self._check_whole()
        if self.db is None:
            db = sqlite3.connect(
                self.path,
                check_same_thread=False,
                autocommit=True,
            )
            # A close must not move frames that the ledger may not hold into
            # the file.
            db.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
            db.execute("PRAGMA journal_mode=wal")
            db.execute("PRAGMA wal_autocheckpoint=0")
            db.execute("PRAGMA synchronous=full")
            # A write that no transaction appends would part this copy from
            # the ledger's.
            db.execute("PRAGMA query_only=on")
            self.db = db
        return self.db

    def query(self, sql: str, parameters: Any = ()) -> list[tuple[Any, ...]]:
        with self.lock:
            return self.connection().execute(sql, parameters).fetchall()

    def _check_whole(self) -> None:
        if self.touched > self.index:
            raise Busy(
                f"the database has parts of the entries through {self.touched},"
                f" and all of them only through {self.index}"
            )

    def close(self) -> None:
        with self.lock:
            self._close()

    def _close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None

    def _discard_log(self) -> None:
        self._close()
        for suffix in ("-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(self.path + suffix)

    def _replace(self, path: str, data: bytes) -> None:
        directory = os.path.dirname(os.path.abspath(path))
        handle, temporary = tempfile.mkstemp(dir=directory, suffix=".new")
        with os.fdopen(handle, "wb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def _record(self, index: int, touched: int) -> None:
        self._replace(self.index_path, f"{index} {touched}".encode())
        self.index, self.touched = index, touched

    def apply(self, entries: list[Entry], index: int) -> None:
        with self.lock:
            if not entries:
                self._record(index, max(self.touched, index))
                return
            self._record(self.index, max(self.touched, index))
            # Open connections cache pages the writes below replace, and a log
            # that a checkpoint left would hide them.
            self._discard_log()
            descriptor = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                for entry in entries:
                    _write_pages(descriptor, entry.data)
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            # Writing the same pages again gives the same file, so a crash
            # before the index is recorded only applies them again.
            self._record(index, self.touched)

    def snapshot(self) -> bytes:
        with self.lock:
            self._check_whole()
            self._close()
            try:
                with open(self.path, "rb") as file:
                    return file.read()
            except FileNotFoundError:
                return b""

    def restore(self, snapshot: Snapshot) -> None:
        if snapshot.objects:
            raise InvalidInput("a SQLite state's snapshot is the database file")
        with self.lock:
            self._record(self.index, max(self.touched, snapshot.index))
            self._discard_log()
            self._replace(self.path, snapshot.data)
            self._record(snapshot.index, snapshot.index)

    @contextlib.contextmanager
    def transaction(self, shard: ReplicaShard) -> Iterator["Transaction"]:
        """A write transaction on the replica that holds `shard`, whose state this
        is; it commits when the ledger holds its pages, and raises
        `capsidpy.NotHolder` on another replica. After the block, its `index` is
        the entry's, which a client passes back to read its write from any
        replica.

        When the append fails or its outcome is unknown, the database goes
        back to what the ledger held before, and the entry, if it landed,
        arrives like any other.
        """
        with shard.writing() as writer:
            db = self.connection()
            transaction = Transaction(db, self.index)
            try:
                db.execute("PRAGMA query_only=off")
                db.execute("BEGIN IMMEDIATE")
                yield transaction
                db.execute("COMMIT")
                db.execute("PRAGMA query_only=on")
                entry = _changed_pages(self.path + "-wal")
                if entry is None:
                    return
                if len(entry) > MAX_ENTRY_BYTES:
                    raise InvalidInput(
                        f"the transaction changed {len(entry)} bytes of pages"
                        f" after compression, more than an entry holds"
                    )
                appended = writer.append(entry)
            except BaseException:
                # A transaction that is rolled back may leave pages there too.
                self._discard_log()
                raise
            transaction.index = appended.index
            # The ledger has the entry, which comes back from there when the
            # file can't take it now.
            with contextlib.suppress(OSError, sqlite3.Error):
                self._record(self.index, max(self.touched, appended.index))
                busy, _, _ = db.execute(CHECKPOINT).fetchone()
                if not busy:
                    self._record(appended.index, self.touched)


class Transaction:
    """A write in `SQLiteState.transaction`: statements on its connection,
    and once it commits, the index of its entry."""

    def __init__(self, db: sqlite3.Connection, index: int) -> None:
        self.db = db
        self.index = index

    def execute(self, sql: str, parameters: Any = ()) -> sqlite3.Cursor:
        return self.db.execute(sql, parameters)


def _changed_pages(wal: str) -> bytes | None:
    """The entry of the one committed transaction in the log at `wal`: its
    last version of each page and the database's length in pages. What follows
    the commit is left from transactions that were rolled back."""
    with open(wal, "rb") as file:
        data = file.read()
    if len(data) < WAL_HEADER:
        return None
    magic, _, page_size = struct.unpack(">III", data[:12])
    if magic not in WAL_MAGIC:
        raise InvalidInput("the write-ahead log has no SQLite header")
    salts = data[16:24]
    frame = FRAME_HEADER + page_size
    pages: dict[int, bytes] = {}
    size = 0
    at = WAL_HEADER
    while at + frame <= len(data) and data[at + 8 : at + 16] == salts:
        number, commit = struct.unpack(">II", data[at : at + 8])
        pages[number] = data[at + FRAME_HEADER : at + frame]
        at += frame
        if commit:
            size = commit
            break
    if size == 0:
        return None
    numbers = sorted(number for number in pages if number <= size)
    header = {"page_size": page_size, "size": size, "pages": numbers}
    frames = [json.dumps(header).encode()] + [pages[number] for number in numbers]
    return zlib.compress(encode_frames(frames))


def _write_pages(descriptor: int, data: bytes) -> None:
    frames = decode_frames(zlib.decompress(data))
    header = json.loads(frames[0])
    page_size = header["page_size"]
    for number, page in zip(header["pages"], frames[1:], strict=True):
        os.pwrite(descriptor, page, (number - 1) * page_size)
    os.ftruncate(descriptor, header["size"] * page_size)
