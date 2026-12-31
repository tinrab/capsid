"""Buckets from inside a sandbox: named objects that the project's sandboxes share.

A sandbox uses the buckets its launch binds, with `--bucket reports` to read
and write or `--bucket reports:read` to only read. An object never changes;
a put replaces it whole. A write is acknowledged once two of the three
workers that keep its bytes hold them.

    reports = capsidpy.Bucket("reports")
    reports.put("2026/12/summary.json", b"{}", content_type="application/json")
    data = reports.get("2026/12/summary.json")
    for item in reports.list(prefix="2026/"):
        print(item.key, item.size)
"""

import shutil
import uuid
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import IO, Any

from capsidpy.constants import BUCKET_METADATA_PREFIX
from capsidpy.errors import NotFound
from capsidpy.guest import Client, _client, _request_id, _segment
from capsidpy.ledger import Ledger

# The most keys that one request removes.
_MAX_REMOVE = 1_000


@dataclass(frozen=True)
class Object:
    key: str
    etag: str
    size: int
    content_type: str
    written_at: int
    metadata: dict[str, str] = field(default_factory=dict)

    @classmethod
    def _from(cls, record: Mapping[str, Any]) -> "Object":
        digest = record["digest"].removeprefix("sha256:")
        return cls(
            key=record["key"],
            etag=f'"{digest}"',
            size=record["bytes"],
            content_type=record["content_type"],
            written_at=record["written_at"],
            metadata=dict(record.get("metadata") or {}),
        )


@dataclass(frozen=True)
class Listing:
    objects: list[Object]
    prefixes: list[str]
    next: str | None


@dataclass(frozen=True)
class Kept:
    """An object that `remove_many` left, and why."""

    key: str
    failure: str
    reason: str


@dataclass(frozen=True)
class Removal:
    removed: int
    waiting: int
    kept: list[Kept]


class Bucket:
    """A bucket that the sandbox's launch binds."""

    def __init__(self, name: str, client: Client | None = None) -> None:
        self.name = name
        self.client = _client(client)

    def _path(self, operation: str) -> str:
        return f"/buckets/{_segment(self.name)}/{operation}"

    def _call(self, method, operation, query=None, body=None, headers=None, raw=None):
        return self.client.call(
            method, self._path(operation), query, body, headers, raw
        )

    def put(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str | None = None,
        metadata: Mapping[str, str] | None = None,
        if_match: str | None = None,
        if_absent: bool = False,
        request_id: str | None = None,
    ) -> Object:
        """Write `data` as the object `key`. With `if_match`, only replace the
        object with that ETag; with `if_absent`, only write a key that has none.
        A retry under the same `request_id` of a put whose answer was lost
        succeeds, even when its condition no longer holds."""
        headers = _request_id(request_id)
        if content_type:
            headers["content-type"] = content_type
        for name, value in (metadata or {}).items():
            headers[BUCKET_METADATA_PREFIX + name] = value
        if if_match:
            headers["if-match"] = if_match
        if if_absent:
            headers["if-none-match"] = "*"
        return Object._from(
            self._call("PUT", "objects", {"key": key}, headers=headers, raw=data)
        )

    def get(
        self,
        key: str,
        *,
        range: tuple[int, int | None] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        """The object's bytes, or those from `range[0]` through `range[1]`."""
        with self.open(key, range=range, if_match=if_match) as body:
            return body.read()

    def open(
        self,
        key: str,
        *,
        range: tuple[int, int | None] | None = None,
        if_match: str | None = None,
    ) -> IO[bytes]:
        """A stream of the object's bytes; close it when done."""
        headers = {}
        if range is not None:
            start, end = range
            headers["range"] = f"bytes={start}-{'' if end is None else end}"
        if if_match:
            headers["if-match"] = if_match
        return self.client.stream("GET", self._path("objects"), {"key": key}, headers)

    def download(self, key: str, destination: str) -> None:
        with self.open(key) as body, open(destination, "wb") as file:
            shutil.copyfileobj(body, file)

    def head(self, key: str) -> Object:
        return Object._from(self._call("GET", "head", {"key": key}))

    def copy(
        self,
        source: str,
        key: str,
        *,
        source_bucket: str | None = None,
        if_absent: bool = False,
    ) -> Object:
        """Write another object's bytes under `key`; no bytes move."""
        copy = {
            "source_bucket": source_bucket or self.name,
            "source_key": source,
            "key": key,
        }
        if if_absent:
            copy["conditions"] = {"if_none_match": {"kind": "any"}}
        request = {"request_id": str(uuid.uuid4()), "copy": copy}
        return Object._from(self._call("POST", "copy", body=request))

    def remove(self, key: str, *, if_match: str | None = None) -> Object | None:
        """Remove the object, and return what was removed, if anything was."""
        query = {"key": key}
        if if_match:
            query["if_match"] = if_match
        try:
            return Object._from(self._call("DELETE", "objects", query))
        except NotFound as error:
            # The failure names the key when the object, not the bucket, is missing.
            if "key" in error.details:
                return None
            raise

    def remove_many(
        self, keys: Iterable[str], *, after: tuple[Ledger, int] | None = None
    ) -> Removal:
        """Remove the objects under `keys`. With `after`, a shard and the index of
        the entry that dropped them, each stays until the shard is trimmed past
        that entry and no snapshot names it."""
        body: dict[str, Any] = {}
        if after is not None:
            ledger, index = after
            body["after"] = {
                "ledger": ledger.name,
                "shard": ledger.number,
                "index": index,
            }
        keys = list(keys)
        removed = waiting = 0
        kept = []
        for start in range(0, len(keys), _MAX_REMOVE):
            batch = keys[start : start + _MAX_REMOVE]
            deletion = self._call("POST", "delete", body=body | {"keys": batch})
            removed += deletion["deleted"]
            waiting += deletion["waiting"]
            kept += [Kept(**refused) for refused in deletion.get("refused") or []]
        return Removal(removed, waiting, kept)

    def page(
        self,
        prefix: str = "",
        *,
        delimiter: str | None = None,
        after: str | None = None,
        limit: int | None = None,
    ) -> Listing:
        query: dict[str, Any] = {"prefix": prefix}
        if delimiter:
            query["delimiter"] = delimiter
        if after:
            query["after"] = after
        if limit:
            query["limit"] = limit
        listing = self._call("GET", "list", query)
        return Listing(
            objects=[Object._from(record) for record in listing["objects"]],
            prefixes=list(listing.get("prefixes") or []),
            next=listing.get("next"),
        )

    def list(
        self, prefix: str = "", *, delimiter: str | None = None
    ) -> Iterator[Object]:
        """Every object under `prefix`, in key order, a page at a time."""
        after = None
        while True:
            listing = self.page(prefix, delimiter=delimiter, after=after)
            yield from listing.objects
            if listing.next is None:
                return
            after = listing.next


def buckets(client: Client | None = None) -> list[str]:
    """The names of the buckets the sandbox's launch binds."""
    return [bucket["name"] for bucket in _client(client).call("GET", "/buckets")]
