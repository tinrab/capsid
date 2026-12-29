"""A SQLite database as the state of a `capsidpy.Replica`, replicated page by page.

The holder runs each transaction in WAL mode, reads the pages it changed from
the write-ahead log, and appends them as one entry; the transaction counts
only once the ledger acknowledges the entry. Every other replica writes the
entry's pages into its own copy of the file. Pages replay the same way on
every replica, where statements would not: `random()`, the time, and query
plans differ.

    state = capsidpy.SQLiteState("/data/app.sqlite")
    with capsidpy.Replica(capsidpy.Ledger("app"), state) as replica:
        with state.transaction(replica) as write:
            write.execute("INSERT INTO t VALUES (?)", (1,))
        index = write.index
        rows = state.query("SELECT * FROM t")

One transaction changes at most the pages that fit in one append, 1 MiB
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

from capsidpy.errors import InvalidInput
from capsidpy.ledger import Entry, Snapshot, decode_frames, encode_frames
from capsidpy.replica import Replica

# SQLite's write-ahead log (https://sqlite.org/fileformat.html, "The WAL File
# Format"): a 32-byte header, then frames of a 24-byte header and one page.
WAL_HEADER = 32
FRAME_HEADER = 24
WAL_MAGIC = (0x377F0682, 0x377F0683)

# The most an append holds, less room for its framing.
MAX_ENTRY_BYTES = 1024 * 1024 - 4096


class SQLiteState:
    """A SQLite file at `path`, with the index it reached beside it in
    `PATH.applied`.

    Reads go through `query`, or `connection()` under `lock`; writes go
    through `transaction` on the replica that holds the claim, since the
    connection takes no writes outside one.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        self.index_path = path + ".applied"
        self.lock = threading.RLock()
        self.db: sqlite3.Connection | None = None
        try:
            with open(self.index_path) as file:
                self.index = int(file.read())
        except FileNotFoundError:
            self.index = 0
        # Whatever a log left by a crash holds was never acknowledged, or
        # the ledger holds it after `index`.
        self._discard_log()

    def applied(self) -> int:
        return self.index

    def connection(self) -> sqlite3.Connection:
        """The state's one connection; hold `lock` while using it."""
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

    def _close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None

    def _discard_log(self) -> None:
        self._close()
        for suffix in ("-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(self.path + suffix)

    def _record(self, index: int) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        handle, temporary = tempfile.mkstemp(dir=directory, suffix=".applied")
        with os.fdopen(handle, "w") as file:
            file.write(str(index))
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, self.index_path)
        self.index = index

    def apply(self, entries: list[Entry]) -> None:
        with self.lock:
            # Open connections cache pages the writes below replace.
            self._close()
            descriptor = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                for entry in entries:
                    if entry.kind == "data":
                        _write_pages(descriptor, entry.data)
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            # Writing the same pages again gives the same file, so a crash
            # before the index is recorded only applies them again.
            self._record(entries[-1].index)

    def snapshot(self) -> bytes:
        with self.lock:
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
            self._discard_log()
            directory = os.path.dirname(os.path.abspath(self.path))
            handle, temporary = tempfile.mkstemp(dir=directory, suffix=".restore")
            with os.fdopen(handle, "wb") as file:
                file.write(snapshot.data)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, self.path)
            self._record(snapshot.index)

    @contextlib.contextmanager
    def transaction(self, replica: Replica) -> Iterator["Transaction"]:
        """A write transaction on the holder; it commits when the ledger holds
        its pages, and raises `capsidpy.NotHolder` on another replica. After
        the block, its `index` is the entry's, which a client passes back to
        read its write from any replica.

        When the append fails or its outcome is unknown, the database goes
        back to what the ledger held before, and the entry, if it landed,
        arrives like any other.
        """
        with replica.writing() as writer, self.lock:
            db = self.connection()
            db.execute("PRAGMA query_only=off")
            db.execute("BEGIN IMMEDIATE")
            transaction = Transaction(db, self.index)
            try:
                yield transaction
            except BaseException:
                db.execute("ROLLBACK")
                db.execute("PRAGMA query_only=on")
                raise
            db.execute("COMMIT")
            db.execute("PRAGMA query_only=on")
            try:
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
                self._discard_log()
                raise
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            self._record(appended.end)
            transaction.index = appended.end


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
    last version of each page and the database's length in pages."""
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
