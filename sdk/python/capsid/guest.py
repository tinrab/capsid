"""Client for the local Capsid socket, for code running inside a sandbox.

It uses only the standard library. The Capsid process running the sandbox
attaches its identity to every call, so no credentials or cluster addresses
are needed.

    import capsid

    me = capsid.identity()
    jwt = capsid.token("sts.amazonaws.com")  # verifiable outside Capsid
    tasks = capsid.Ledger("tasks")
    index = tasks.append({"url": "https://example.com"})
    worker = capsid.spawn("crawler", image="crawler:1", argv=["python", "crawl.py"])
    print(worker.wait())
    model = capsid.broker("anthropic")  # e.g. Anthropic(base_url=model, api_key="-")
    db = capsid.service("db")  # db.ready, db.ordinals; db.follow() for changes
    for event in capsid.events(["workload"]):  # with `events = ["workload"]`
        print(event["name"], event["state"])
    capsid.result(b"done")  # read on the host with `capsid result <instance>`
"""

import base64
import http.client
import json
import os
import socket
import threading
import urllib.parse
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any

SOCKET = "/run/capsid/capsid.sock"
LOOPBACK = ("127.0.0.1", 7377)
VERSION = "/v1"


def _milliseconds(seconds):
    """The API takes waits and lease lifetimes in milliseconds; the SDK takes seconds."""
    return round(seconds * 1000)


class CapsidError(Exception):
    """A categorized rejection, such as `conflict` or `permission_denied`."""

    def __init__(self, status: int, category: str, message: str) -> None:
        super().__init__(f"{category}: {message}")
        self.status = status
        self.category = category
        self.message = message


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("capsid", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


class Client:
    """One connection target: the sandbox's local Capsid socket."""

    def __init__(self, socket_path: str | None = None, timeout: float = 45) -> None:
        self.socket_path = socket_path or os.environ.get("CAPSID_SOCKET", SOCKET)
        self.timeout = timeout
        # A sandbox without the socket has the API on its loopback address.
        self._fallback = socket_path is None

    def _connection(self):
        if not self._fallback or os.path.exists(self.socket_path):
            return _UnixConnection(self.socket_path, self.timeout)
        return http.client.HTTPConnection(*LOOPBACK, timeout=self.timeout)

    def call(
        self,
        method: str,
        path: str,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        raw: bytes | None = None,
    ) -> Any:
        """Send one request and return its JSON reply, or raise `CapsidError`.

        `raw` sends bytes as the body instead of `body` encoded as JSON.
        """
        status, _, data = self.request(method, path, query, body, headers, raw)
        if not 200 <= status < 300:
            raise _error(status, data)
        return json.loads(data or b"null")

    def request(
        self,
        method: str,
        path: str,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        raw: bytes | None = None,
    ) -> tuple[int, http.client.HTTPMessage, bytes]:
        """Send one request and return its status, headers, and body, whatever the status."""
        target = VERSION + path
        if query:
            target += "?" + urllib.parse.urlencode(query)
        headers = dict(headers or {})
        payload = raw
        if body is not None:
            payload = json.dumps(body).encode()
            headers["content-type"] = "application/json"
        elif raw is not None:
            headers.setdefault("content-type", "application/octet-stream")
        connection = self._connection()
        try:
            connection.request(method, target, body=payload, headers=headers)
            response = connection.getresponse()
            data = response.read()
        finally:
            connection.close()
        return response.status, response.headers, data


def _error(status, data):
    try:
        reply = json.loads(data)
    except ValueError:
        reply = None
    if not isinstance(reply, dict):
        reply = {"error": data.decode(errors="replace")}
    return CapsidError(
        status,
        reply.get("category", "internal"),
        reply.get("error") or "Capsid request failed",
    )


_default = None


def _client(client):
    global _default
    if client is not None:
        return client
    if _default is None:
        _default = Client()
    return _default


def identity(client: Client | None = None) -> dict[str, Any]:
    """This sandbox's identity: instance, attempt, workload, replica, and grants."""
    return _client(client).call("GET", "/self")


def token(
    audience: str, lifetime: float | None = None, client: Client | None = None
) -> str:
    """A signed JWT naming this attempt, for `audience`.

    Services outside Capsid check it against the cluster's published keys.
    `lifetime` is in seconds; the cluster's default applies when it is None.
    """
    body: dict[str, Any] = {"audience": audience}
    if lifetime is not None:
        body["lifetime_seconds"] = round(lifetime)
    return _client(client).call("POST", "/identity", body=body)["token"]


def certificate(client: Client | None = None) -> dict[str, Any]:
    """An X.509 certificate naming this attempt's SPIFFE ID.

    Returns `spiffe_id`, `certificate`, `key`, `bundle` (the CA certificates
    that verify it), all in PEM, and `expires_at_ms`.
    """
    return _client(client).call("POST", "/identity/certificate", body={})


def result(data: bytes, client: Client | None = None) -> Any:
    """Post this attempt's result, at most 1 MiB of bytes; a later post replaces it.

    The host reads it with `capsid result <instance>` after the process exits.
    Larger output belongs in a volume or a ledger.
    """
    return _client(client).call("POST", "/result", raw=bytes(data))


def brokers(client: Client | None = None) -> list[dict[str, Any]]:
    """This sandbox's broker routes: `name`, `url`, `methods`, `paths`, `remaining`.

    A broker forwards requests to a fixed upstream and adds a credential the
    sandbox never sees. Send requests to `url` plus an allowed path.
    """
    return _client(client).call("GET", "/brokers")


def broker(name: str, client: Client | None = None) -> str:
    """The base URL of broker route `name`, for an HTTP client or SDK."""
    for route in brokers(client):
        if route["name"] == name:
            return route["url"]
    raise CapsidError(404, "not_found", f"no broker route named {name}")


def events(
    kinds: Sequence[str] | None = None,
    after: int | None = None,
    name: str | None = None,
    wait: float = 30,
    client: Client | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield the events of this sandbox's project, oldest kept first, forever.

    Only the kinds the launch declares in `events` arrive, and `kinds`
    narrows them further. `after` resumes past an event's `sequence`.
    """
    query: dict[str, Any] = {}
    if kinds:
        query["kinds"] = ",".join(kinds)
    if name is not None:
        query["name"] = name
    while True:
        page_query = dict(query, wait_ms=_milliseconds(wait))
        if after is not None:
            page_query["after"] = after
        page = _client(client).call("GET", "/events", page_query)
        yield from page["events"]
        after = page["next"]


class Service:
    """A private service this sandbox may call, and how many backends are ready.

    `ordinals` lists each ordinal name's `address` and whether its replica is
    `ready`. No backend is named.
    """

    def __init__(self, view: Mapping[str, Any], client: Client | None = None) -> None:
        self.name: str = view["name"]
        self.address: str = view["address"]
        self.ports: list[int] = list(view["ports"])
        self.ready: int = view["ready"]
        self.ordinals: list[dict[str, Any]] = list(view.get("ordinals", []))
        self.version: str = view["version"]
        self._client = client

    def follow(self, wait: float = 30) -> Iterator["Service"]:
        """Yield the service each time its ready backends change, forever."""
        version = self.version
        while True:
            current = _service(self.name, version, wait, self._client)
            if current.version != version:
                version = current.version
                yield current


def _service(name, after, wait, client):
    query: dict[str, Any] = {"wait_ms": _milliseconds(wait)}
    if after is not None:
        query["after"] = after
    path = f"/services/{urllib.parse.quote(name)}"
    return Service(_client(client).call("GET", path, query), client)


def service(name: str, client: Client | None = None) -> Service:
    """The private service `name`, which this sandbox's attachment must allow."""
    return _service(name, None, 0, client)


class Ledger:
    """One ledger bound to this sandbox, selected by its binding name."""

    def __init__(
        self,
        name: str,
        client: Client | None = None,
        socket_path: str | None = None,
        timeout: float = 45,
    ) -> None:
        self.name = name
        self.client = client or Client(socket_path, timeout)
        self.lease_token: str | None = None

    def _call(self, method, path, query=None, body=None, headers=None):
        headers = dict(headers or {})
        if self.lease_token is not None:
            headers["x-capsid-lease"] = self.lease_token
        target = f"/ledgers/{urllib.parse.quote(self.name)}{path}"
        return self.client.call(method, target, query, body, headers)

    def append(
        self, data: Any, expect_next: int | None = None, request_id: str | None = None
    ) -> int:
        """Commit one JSON value and return its index.

        Retrying with the same `request_id` after a lost response never appends
        twice. With `expect_next`, the append succeeds only at that index.
        """
        query = {} if expect_next is None else {"expect_next": expect_next}
        headers = {"x-capsid-request-id": str(request_id or uuid.uuid4())}
        return self._call("POST", "/entries", query, data, headers)["index"]

    def read(
        self, start: int = 1, limit: int | None = None, wait: float = 0
    ) -> dict[str, Any]:
        """Return a page: `snapshot` (when `start` was truncated), `entries`, `next`.

        With `wait`, waits up to that many seconds for entries past `start`.
        """
        query = {"from": start, "wait_ms": _milliseconds(wait)}
        if limit is not None:
            query["limit"] = limit
        return self._call("GET", "/entries", query)

    def follow(self, start: int = 1, wait: float = 10) -> Iterator[dict[str, Any]]:
        """Yield the covering snapshot, if any, then every entry, forever."""
        while True:
            page = self.read(start, wait=wait)
            if page.get("snapshot") is not None:
                yield {"snapshot": page["snapshot"]}
            yield from page["entries"]
            start = page["next"]

    def snapshot(self, index: int, data: Any, request_id: str | None = None) -> int:
        """Store state covering entries up to `index`; Capsid deletes those entries."""
        headers = {"x-capsid-request-id": str(request_id or uuid.uuid4())}
        return self._call("POST", "/snapshot", {"index": index}, data, headers)["index"]

    def acquire(self, ttl: float = 30) -> dict[str, Any]:
        """Acquire or renew the exclusive lease for `ttl` seconds; later writes
        present its token."""
        lease = self._call("POST", "/lease", {"ttl_ms": _milliseconds(ttl)})
        self.lease_token = lease["token"]
        return lease

    def release(self) -> None:
        """Release the lease held by this sandbox."""
        self._call("POST", "/lease", {"release": "true"})
        self.lease_token = None

    def hold(self, ttl: float = 30) -> "_Held":
        """Hold the lease for a `with` block, renewing it in the background.

        Renewal runs every third of `ttl` seconds. If it fails, the lease may
        lapse; later writes then fail with `conflict` rather than interleave.
        """
        return _Held(self, ttl)


class _Held:
    def __init__(self, ledger, ttl):
        self.ledger = ledger
        self.ttl = ttl
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._renew, daemon=True)
        self.error = None

    def __enter__(self):
        lease = self.ledger.acquire(self.ttl)
        self.thread.start()
        return lease

    def _renew(self):
        while not self.stopped.wait(self.ttl / 3):
            try:
                self.ledger.acquire(self.ttl)
            except (CapsidError, OSError) as error:
                self.error = error
                return

    def __exit__(self, *_):
        self.stopped.set()
        self.thread.join()
        self.ledger.release()


def spawn(
    name: str,
    image: str,
    argv: Sequence[str] | None = None,
    kind: str = "job",
    replicas: int = 1,
    environment: Mapping[str, str] | None = None,
    resources: Mapping[str, Any] | None = None,
    egress: str = "none",
    ledgers: Mapping[str, str] | None = None,
    restart: str | None = None,
    children: Mapping[str, Any] | None = None,
    bundles: Iterable[Mapping[str, str]] | None = None,
    working_directory: str | None = None,
    job: Mapping[str, Any] | None = None,
    request_id: str | None = None,
    client: Client | None = None,
) -> "Child":
    """Start a child workload within this sandbox's children budget.

    The child starts from `image`, one of the images the budget names.

    `ledgers` maps this sandbox's binding names to `"read"` or `"append"`; a
    child never gets more than its parent. Retrying with the same `request_id`
    returns the original child. Children end when this sandbox ends. With
    `restart="unless_stopped"`, a child restarts as the same replica even after
    its VM dies; `"on_failure"` restarts only confirmed failures. `children`
    gives the child its own budget, `{max, vcpus, memory_mib, images}`, taken from
    this sandbox's. `bundles` mounts bundles this sandbox has, as
    `[{"bundle": digest, "target": path}]`, and `job` takes the `[job]` settings.
    """
    client = _client(client)
    definition: dict[str, Any] = {
        "name": name,
        "kind": kind,
        "image": image,
        "egress": egress,
        "environment": environment or {},
        "ledgers": [
            {"name": ledger, "access": access}
            for ledger, access in (ledgers or {}).items()
        ],
    }
    if kind == "service":
        definition["replicas"] = replicas
    if argv is not None:
        definition["argv"] = argv
    if resources is not None:
        definition["resources"] = resources
    if restart is not None:
        definition["restart"] = restart
    if children is not None:
        definition["children"] = children
    if bundles:
        definition["bundles"] = list(bundles)
    if working_directory is not None:
        definition["working_directory"] = working_directory
    if job is not None:
        definition["job"] = job
    headers = {"x-capsid-request-id": str(request_id or uuid.uuid4())}
    client.call("POST", "/children", body=definition, headers=headers)
    return Child(name, client)


def children(client: Client | None = None) -> list[dict[str, Any]]:
    """Inspections of this sandbox's current children."""
    return _client(client).call("GET", "/children")


class Child:
    """A workload this sandbox started."""

    def __init__(self, name: str, client: Client | None = None) -> None:
        self.name = name
        self.client = _client(client)

    def inspect(self, wait: float = 0) -> dict[str, Any]:
        """The child's inspection; for a job, wait up to `wait` seconds for its result."""
        query = {"wait_ms": _milliseconds(wait)} if wait else None
        return self.client.call(
            "GET", f"/children/{urllib.parse.quote(self.name)}", query
        )

    def logs(
        self,
        replica: int = 0,
        attempt: str | None = None,
        serial: bool = False,
        offset: int = 0,
        wait: float = 0,
    ) -> dict[str, Any]:
        """Output of a replica's attempt from `offset`: `text`, `next_offset`.

        Without `attempt`, reads the current attempt. With `wait`, waits up to
        that many seconds for output past `offset`, to follow a running child.
        """
        query: dict[str, Any] = {"replica": replica, "offset": offset}
        if attempt is not None:
            query["attempt"] = attempt
        if wait:
            query["wait_ms"] = _milliseconds(wait)
        if serial:
            query["serial"] = "true"
        return self.client.call(
            "GET", f"/children/{urllib.parse.quote(self.name)}/logs", query
        )

    def follow(self, replica: int = 0, offset: int = 0) -> Iterator[str]:
        """Yield a running replica's output as it arrives, forever."""
        while True:
            page = self.logs(replica, offset=offset, wait=10)
            if page["text"]:
                yield page["text"]
            offset = page["next_offset"]

    def exec(
        self,
        argv: Iterable[str],
        replica: int = 0,
        wait: float = 30,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Run `argv` in a running replica and wait up to `wait` seconds for it.

        Returns `state` (`running` or `exited`), the command's `request` and
        `attempt`, and once exited its `outcome`, `stdout`, and `stderr`.
        Retrying with the same `request_id` never runs the command twice.
        """
        headers = {"x-capsid-request-id": str(request_id or uuid.uuid4())}
        return self.client.call(
            "POST",
            f"/children/{urllib.parse.quote(self.name)}/exec",
            {"wait_ms": _milliseconds(wait)},
            {"argv": list(argv), "replica": replica},
            headers,
        )

    def command(
        self, request: str, attempt: str, replica: int = 0, wait: float = 30
    ) -> dict[str, Any]:
        """Status of a command `exec` started, waiting up to `wait` seconds."""
        return self.client.call(
            "GET",
            f"/children/{urllib.parse.quote(self.name)}/exec/{request}",
            {"replica": replica, "attempt": attempt, "wait_ms": _milliseconds(wait)},
        )

    def wait(self, poll: float = 30) -> dict[str, Any]:
        """Wait for a job child's final result and return its inspection.

        Each inspection waits up to `poll` seconds before the next.
        """
        while True:
            child = self.inspect(poll)
            if (child.get("job") or {}).get("state", {}).get("kind") == "finished":
                return child

    def result(self, replica: int = 0, attempt: str | None = None) -> bytes:
        """The bytes a job child posted with `capsid.result()`, read in chunks."""
        data = b""
        while True:
            query: dict[str, Any] = {"replica": replica, "offset": len(data)}
            if attempt is not None:
                query["attempt"] = attempt
            chunk = self.client.call(
                "GET", f"/children/{urllib.parse.quote(self.name)}/result", query
            )
            if chunk["kind"] != "result":
                raise CapsidError(404, "not_found", "the child has posted no result")
            part = base64.b64decode(chunk["bytes"])
            data += part
            if len(data) >= chunk["size"]:
                return data
            if not part:
                raise CapsidError(500, "internal", "the child's result ended early")

    def remove(self, request_id: str | None = None) -> Any:
        """Remove the child and its instances."""
        headers = {"x-capsid-request-id": str(request_id or uuid.uuid4())}
        return self.client.call(
            "DELETE", f"/children/{urllib.parse.quote(self.name)}", headers=headers
        )
