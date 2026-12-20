"""Objects of the kinds a project declares, from the host.

A kind's script reconciles its objects: it reads each object's `spec` and
writes its `status`.

    databases = capsid.objects("postgres")
    databases.apply("main", {"version": "17"})
    print(databases.get("main").get("status"))
    for event in databases.watch():
        print(event["name"], event["change"])
"""

import urllib.parse
import uuid
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from capsid.host import Cli

# How long one read of the events waits for the next.
WATCH_WAIT_MS = 10_000


class Objects:
    """The objects of one kind in the project the `Cli` selects."""

    def __init__(self, kind: str, *, cli: "Cli | None" = None) -> None:
        self.kind = kind
        self._cli = cli

    def _path(self, name: str | None = None) -> str:
        path = f"/kinds/{urllib.parse.quote(self.kind)}/objects"
        if name is not None:
            path += f"/{urllib.parse.quote(name)}"
        return path

    def _call(self, method: str, path: str, body: Any = None, query=None) -> Any:
        from capsid.host import Cli

        client = (self._cli or Cli.default()).client()
        return client.call(method, path, query, body)

    def apply(
        self,
        name: str,
        spec: Mapping[str, Any],
        *,
        if_revision: int | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Create the object or change its spec. With `if_revision`, only
        change it while its revision is that one."""
        body: dict[str, Any] = {
            "request_id": str(request_id or uuid.uuid4()),
            "spec": dict(spec),
        }
        if if_revision is not None:
            body["if_revision"] = if_revision
        return self._call("POST", self._path(name), body)

    def get(self, name: str) -> dict[str, Any]:
        return self._call("GET", self._path(name))

    def list(self) -> list[dict[str, Any]]:
        return self._call("GET", self._path())

    def remove(self, name: str, *, force: bool = False) -> dict[str, Any]:
        """Start removing the object; it goes once the kind's script lets go
        of it. `force` drops what holds it, for a kind whose script is gone."""
        return self._call("POST", self._path(name) + "/remove", {"force": force})

    def watch(self, after: int | None = None) -> Iterator[dict[str, Any]]:
        """The events of the kind's objects, oldest first, waiting for more.

        Each event's `sequence` is the `after` that resumes past it.
        """
        prefix = f"{self.kind}/"
        while True:
            query: dict[str, Any] = {"kinds": "object", "wait_ms": WATCH_WAIT_MS}
            if after is not None:
                query["after"] = after
            page = self._call("GET", "/events", query=query)
            for event in page["events"]:
                if (event.get("name") or "").startswith(prefix):
                    yield event
            after = page["next"]


def objects(kind: str, *, cli: "Cli | None" = None) -> Objects:
    """The objects of `kind`, which this project or one above it declares."""
    return Objects(kind, cli=cli)
