"""Buckets from inside a sandbox: named objects that the project's sandboxes share.

A sandbox uses the buckets its launch binds, with `--bucket reports` to read
and write or `--bucket reports:read` to only read. An object never changes;
a put replaces it whole. A write is acknowledged once a majority of the
controllers hold its bytes.

    reports = capsid.Bucket("reports")
    reports.put("2026/12/summary.json", b"{}", content_type="application/json")
    data = reports.get("2026/12/summary.json")
    for item in reports.list(prefix="2026/"):
        print(item.key, item.size)
"""

import json
import shutil
import urllib.parse
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import IO, Any

from capsid.guest import CapsidError, Client, _client, _error

REQUEST_HEADER = "x-capsid-request-id"
METADATA_PREFIX = "x-capsid-meta-"


class PreconditionFailed(CapsidError):
    """A write, delete, or read whose `if_match` or `if_absent` did not hold."""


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


class Bucket:
    """A bucket that the sandbox's launch binds."""

    def __init__(
        self,
        name: str,
        client: Client | None = None,
        socket_path: str | None = None,
        timeout: float = 45,
    ) -> None:
        self.name = name
        self.client = client or Client(socket_path, timeout)

    def _path(self, operation: str) -> str:
        return f"/buckets/{urllib.parse.quote(self.name)}/{operation}"

    def _call(self, method, operation, query=None, body=None, headers=None, raw=None):
        status, _, data = self.client.request(
            method, self._path(operation), query, body, headers, raw
        )
        if not 200 <= status < 300:
            raise _failure(status, data)
        return json.loads(data or b"null")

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
        headers = {REQUEST_HEADER: str(request_id or uuid.uuid4())}
        if content_type:
            headers["content-type"] = content_type
        for name, value in (metadata or {}).items():
            headers[METADATA_PREFIX + name] = value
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
        return self.client.stream(
            "GET", self._path("objects"), {"key": key}, headers, _failure
        )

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

    def delete(self, key: str, *, if_match: str | None = None) -> Object | None:
        """Delete the object, and return what was deleted, if anything was."""
        query = {"key": key}
        if if_match:
            query["if_match"] = if_match
        deleted = self._call("DELETE", "objects", query)
        return None if deleted is None else Object._from(deleted)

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


def _failure(status: int, data: bytes) -> CapsidError:
    error = _error(status, data)
    if error.category == "precondition_failed":
        return PreconditionFailed(status, error.category, error.message)
    return error
