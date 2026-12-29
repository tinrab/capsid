"""Client for the local Capsid socket, for code running inside a sandbox.

It uses only the standard library. The Capsid process running the sandbox
attaches its identity to every call, so no credentials or cluster addresses
are needed.

    import capsidpy

    me = capsidpy.identity()
    jwt = capsidpy.token("sts.amazonaws.com")  # verifiable outside Capsid
    tasks = capsidpy.Ledger("tasks")
    tasks.append(b"https://example.com")
    worker = capsidpy.spawn("crawler", image="crawler:1", argv=["python", "crawl.py"])
    print(worker.wait())
    model = capsidpy.broker("anthropic")  # e.g. Anthropic(base_url=model, api_key="-")
    db = capsidpy.service("db")  # db.ready, db.ordinals; db.follow() for changes
    for event in capsidpy.events(["workload"]):  # with `events = ["workload"]`
        print(event["name"], event["state"])
    capsidpy.hold(600)  # keep the sandbox awake for ten minutes
    for event in capsidpy.lifecycle():  # sleeping, woke, forked
        print(event["kind"])
    capsidpy.result(b"done")  # read on the host with `capsid result <instance>`
"""

import base64
import contextlib
import http.client
import io
import json
import os
import socket
import urllib.parse
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any

from capsidpy.constants import GUEST_SOCKET, REQUEST_HEADER
from capsidpy.errors import Internal, NotFound, from_body

LOOPBACK = ("127.0.0.1", 7377)
VERSION = "/v1"
# The project API, which the guest API forwards as the sandbox's workload.
API = "/v1/api"


def _bytes(value: bytes | str) -> bytes:
    return value.encode() if isinstance(value, str) else bytes(value)


def _milliseconds(seconds: float) -> int:
    """The API takes times in milliseconds; the SDK takes seconds."""
    return round(seconds * 1000)


def _segment(name: str) -> str:
    """A name as one segment of a path, whatever characters it has."""
    return urllib.parse.quote(name, safe="")


def _request_id(given: str | uuid.UUID | None) -> dict[str, str]:
    """The header that lets a request be sent again without a second effect."""
    return {REQUEST_HEADER: str(given or uuid.uuid4())}


def in_sandbox() -> bool:
    """Whether this process uses the guest API of the sandbox it runs in, as it
    does unless `CAPSID_CREDENTIALS` names a cluster."""
    if "CAPSID_CREDENTIALS" in os.environ:
        return False
    return "CAPSID_SOCKET" in os.environ or os.path.exists(GUEST_SOCKET)


@contextlib.contextmanager
def _unbroken():
    """A reply that is cut short or isn't HTTP fails as the connection does."""
    try:
        yield
    except http.client.HTTPException as error:
        raise ConnectionError(f"the reply broke off: {error!r}") from error


class _Response(http.client.HTTPResponse):
    def read(self, amt=None):
        with _unbroken():
            data = super().read(amt)
        # Pieces of a body that ends early read as if it were whole.
        if amt and not data and self.length:
            raise ConnectionError(f"the reply broke off {self.length} bytes early")
        return data


class _Connection(http.client.HTTPConnection):
    response_class = _Response


class _UnixConnection(_Connection):
    def __init__(self, path, timeout):
        super().__init__("capsid", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


class Client:
    """One connection target: the sandbox's local Capsid socket.

    `prefix` is where the routes are: `API` reaches the project API through
    the guest API.
    """

    def __init__(
        self,
        socket_path: str | None = None,
        timeout: float = 45,
        prefix: str = VERSION,
    ) -> None:
        self.socket_path = socket_path or os.environ.get("CAPSID_SOCKET", GUEST_SOCKET)
        self.timeout = timeout
        self.prefix = prefix
        # A sandbox without the socket has the API on its loopback address.
        self._fallback = socket_path is None

    def _connection(self):
        if not self._fallback or os.path.exists(self.socket_path):
            return _UnixConnection(self.socket_path, self.timeout)
        return _Connection(*LOOPBACK, timeout=self.timeout)

    def call(
        self,
        method: str,
        path: str,
        query: Mapping[str, Any] | None = None,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        raw: bytes | None = None,
    ) -> Any:
        """Send one request and return its JSON reply, or raise the `CapsidError` of its failure.

        `raw` sends bytes as the body instead of `body` encoded as JSON.
        """
        status, _, data = self.request(method, path, query, body, headers, raw)
        if not 200 <= status < 300:
            raise from_body(data, status)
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
        target = self.prefix + path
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
            with _unbroken():
                connection.request(method, target, body=payload, headers=headers)
                response = connection.getresponse()
            data = response.read()
        finally:
            connection.close()
        return response.status, response.headers, data

    def stream(
        self,
        method: str,
        path: str,
        query: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> http.client.HTTPResponse:
        """Send one request and return its response to read the body from,
        or raise the `CapsidError` of its failure. Close it when done."""
        target = self.prefix + path
        if query:
            target += "?" + urllib.parse.urlencode(query)
        connection = self._connection()
        try:
            with _unbroken():
                connection.request(method, target, headers=dict(headers or {}))
                response = connection.getresponse()
            if not 200 <= response.status < 300:
                raise from_body(response.read(), response.status)
        except BaseException:
            connection.close()
            raise
        return response

    @contextlib.contextmanager
    def upgrade(
        self, path: str, protocol: str
    ) -> Iterator[tuple[socket.socket, io.BufferedReader]]:
        """Switch a connection to `protocol`; yields the socket to write to, and
        what to read from."""
        connection = self._connection()
        try:
            with _unbroken():
                headers = {"connection": "upgrade", "upgrade": protocol}
                connection.request("GET", self.prefix + path, headers=headers)
                response = connection.getresponse()
            if response.status != http.HTTPStatus.SWITCHING_PROTOCOLS:
                raise from_body(response.read(), response.status)
            connection.sock.settimeout(None)
            # The reader may hold bytes that came with the answer.
            yield connection.sock, response.fp
        finally:
            connection.close()


_default: Client | None = None


def _client(client: Client | None) -> Client:
    """`client`, or the one that everything without its own shares."""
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
        body["lifetime_ms"] = _milliseconds(lifetime)
    return _client(client).call("POST", "/identity", body=body)["token"]


def certificate(client: Client | None = None) -> dict[str, Any]:
    """An X.509 certificate naming this attempt's SPIFFE ID.

    Returns `spiffe_id`, `certificate`, `key`, `bundle` (the CA certificates
    that verify it), all in PEM, and `expires_at`.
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
    raise NotFound(f"no broker route {name}")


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


def lifecycle(
    after: int = 0, wait: float = 30, client: Client | None = None
) -> Iterator[dict[str, Any]]:
    """Yield this sandbox's own lifecycle events, forever.

    `sleeping` comes as it is about to be captured, to sleep or for a checkpoint
    or a move, with `for_memory` if its worker ran out of memory; `woke`, with
    `slept_ms`, after it continues from a capture; `forked` in a fork;
    `restored`, with `lost_ms`, when it went back to its last save; and
    `stopping`, with `reason` and `deadline_at`, when its
    workload's `handover_ms` has Capsid wait for `handed_over()` before a stop.
    Each has a `sequence`, numbered from 1 since the sandbox booted, and
    `after` resumes past one.
    """
    while True:
        query = {"after": after, "wait_ms": _milliseconds(wait)}
        page = _client(client).call("GET", "/self/events", query)
        yield from page["events"]
        after = page["next"]


def hold(seconds: float, client: Client | None = None) -> None:
    """Keep this sandbox awake for `seconds`, at most an hour, while a program
    works in the background; `hold(0)` lets it go.

    A hold is a lease: call again before it runs out to hold longer, so a
    program that crashes can't keep the sandbox awake.
    """
    _client(client).call("POST", "/self/hold", body={"hold_ms": _milliseconds(seconds)})


def handed_over(client: Client | None = None) -> dict[str, Any]:
    """Answer a `stopping` event: the sandbox has handed its work over, so the
    stop continues without waiting for its deadline.

    Returns the stop's `reason`, `deadline_at`, and `answered`.
    """
    return _client(client).call("POST", "/self/stop")


class Service:
    """A private service this sandbox may call, and how many backends are ready.

    `wakes` is true when none is ready but a call waits for one to wake.
    `ordinals` lists each ordinal name's `address` and whether its replica is
    `ready`. `holder`, for a service with a holder name, has the name's
    `address`, whether a ready backend holds the ledger's claim, and that
    backend's `ordinal` if it is a replica. No backend is named otherwise.
    """

    def __init__(self, view: Mapping[str, Any], client: Client | None = None) -> None:
        self.name: str = view["name"]
        self.address: str = view["address"]
        self.ports: list[int] = list(view["ports"])
        self.ready: int = view["ready"]
        self.wakes: bool = view.get("wakes", False)
        self.ordinals: list[dict[str, Any]] = list(view.get("ordinals", []))
        self.holder: dict[str, Any] | None = view.get("holder")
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
    path = f"/services/{_segment(name)}"
    return Service(_client(client).call("GET", path, query), client)


def service(name: str, client: Client | None = None) -> Service:
    """The private service `name`, which this sandbox's attachment must allow."""
    return _service(name, None, 0, client)


def spawn(
    name: str,
    image: str,
    argv: Sequence[str] | None = None,
    kind: str = "job",
    replicas: int = 1,
    env: Mapping[str, str] | None = None,
    resources: Mapping[str, Any] | None = None,
    egress: str | Mapping[str, Any] = "none",
    ledgers: Mapping[str, str] | None = None,
    restart: str | None = None,
    children: Mapping[str, Any] | None = None,
    bundles: Iterable[Mapping[str, str]] | None = None,
    workdir: str | None = None,
    job: Mapping[str, Any] | None = None,
    request_id: str | None = None,
    client: Client | None = None,
) -> "Child":
    """Start a child workload within this sandbox's children budget.

    The child starts from `image`, one of the images the budget names.

    `egress` is `"none"`, `"public"` if this sandbox has that, or `{"allow":
    {"hosts": [...], "brokers": {...}}}` with exactly this sandbox's.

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
        "environment": dict(env or {}),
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
    if workdir is not None:
        definition["working_directory"] = workdir
    if job is not None:
        definition["job"] = job
    headers = _request_id(request_id)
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

    def _path(self, route: str = "") -> str:
        return f"/children/{_segment(self.name)}{route}"

    def inspect(self, wait: float = 0) -> dict[str, Any]:
        """The child's inspection; for a job, wait up to `wait` seconds for its result."""
        query = {"wait_ms": _milliseconds(wait)} if wait else None
        return self.client.call("GET", self._path(), query)

    def logs(
        self,
        replica: int = 0,
        attempt: str | None = None,
        serial: bool = False,
        offset: int = 0,
        wait: float = 0,
    ) -> dict[str, Any]:
        """Output of a replica's attempt from `offset`: `text`, `next`.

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
        return self.client.call("GET", self._path("/logs"), query)

    def follow(self, replica: int = 0, offset: int = 0) -> Iterator[str]:
        """Yield a running replica's output as it arrives, forever."""
        while True:
            page = self.logs(replica, offset=offset, wait=10)
            if page["text"]:
                yield page["text"]
            offset = page["next"]

    def exec(
        self,
        argv: Iterable[str],
        replica: int = 0,
        wait: float = 30,
        timeout: float | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Run `argv` in a running replica and wait up to `wait` seconds for it.

        Returns the command's `request_id` and `attempt`, its `stdout` and
        `stderr` so far, `next`, from which `command` reads on, and its `exit`
        once it exited. The replica ends it after `timeout` seconds, which
        `timed_out` says. Retrying with the same `request_id` never runs the
        command twice.
        """
        body: dict[str, Any] = {"argv": list(argv), "replica": replica}
        if timeout is not None:
            body["timeout_ms"] = _milliseconds(timeout)
        return self.client.call(
            "POST",
            self._path("/exec"),
            {"wait_ms": _milliseconds(wait)},
            body,
            _request_id(request_id),
        )

    def command(
        self,
        request: str,
        attempt: str,
        replica: int = 0,
        offset: int = 0,
        wait: float = 30,
    ) -> dict[str, Any]:
        """What a command `exec` started wrote from `offset`.

        Waits up to `wait` seconds for its exit.
        """
        query = {
            "replica": replica,
            "attempt": attempt,
            "offset": offset,
            "wait_ms": _milliseconds(wait),
        }
        return self.client.call("GET", self._path(f"/exec/{_segment(request)}"), query)

    def wait(self, poll: float = 30) -> dict[str, Any]:
        """Wait for a job child's final result and return its inspection.

        Each inspection waits up to `poll` seconds before the next.
        """
        while True:
            child = self.inspect(poll)
            if (child.get("job") or {}).get("state", {}).get("kind") == "finished":
                return child

    def result(self, replica: int = 0, attempt: str | None = None) -> bytes:
        """The bytes a job child posted with `capsidpy.result()`, read in chunks."""
        data = b""
        while True:
            query: dict[str, Any] = {"replica": replica, "offset": len(data)}
            if attempt is not None:
                query["attempt"] = attempt
            chunk = self.client.call("GET", self._path("/result"), query)
            if chunk["kind"] != "result":
                raise NotFound("the child has posted no result")
            part = base64.b64decode(chunk["bytes"])
            data += part
            if len(data) >= chunk["size"]:
                return data
            if not part:
                raise Internal("the child's result ended early")

    def remove(self, request_id: str | None = None) -> Any:
        """Remove the child and its instances."""
        headers = _request_id(request_id)
        return self.client.call("DELETE", self._path(), headers=headers)
