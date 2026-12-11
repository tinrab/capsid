"""Durables: one object per key, with its own SQLite storage, in a sandbox of its own.

    @app.durable(storage_mib=64)
    class Room:
        def __init__(self):
            self.storage.sql("CREATE TABLE IF NOT EXISTS messages (who TEXT, text TEXT)")

        def post(self, who, text):
            self.storage.sql("INSERT INTO messages VALUES (?, ?)", who, text)
            return self.storage.sql("SELECT count(*) AS n FROM messages")[0]["n"]

    Room.get("room-42").post.remote("ana", "hi")

Each key gets a sandbox that runs the app's image and takes one method call at
a time. `self.key` is the key, and `self.storage` the key's database, whose
writes are on a majority of three workers before a call returns. The sandbox
stops after `idle` seconds without a call, and the storage stays.
`capsid.alarm.set(time)` asks for a call of the class's `alarm` method.
"""

import base64
import datetime
import json
import os
import sys
import urllib.parse
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any, NamedTuple

from capsid import guest
from capsid.remote import RemoteError

if TYPE_CHECKING:
    from capsid.app import App
    from capsid.host import Cli

# These match `capsid_model::durable` and `capsid_protocol::guest`.
METHOD_HEADER = "x-capsid-durable-method"
FAILURE_HEADER = "x-capsid-durable-failure"
ALARM_PATH = "/__capsid/alarm"
READY_PATH = "/__capsid/ready"
KEY_VARIABLE = "CAPSID_DURABLE_KEY"
# The port the class file names; a test may serve on another.
PORT_VARIABLE = "CAPSID_DURABLE_PORT"
PORT = 8000
STORAGE_WAIT_SECONDS = 120


class Keeping(NamedTuple):
    """How the sandboxes of a durable class run."""

    storage_mib: int
    idle: float
    ready_timeout: float
    shards: int | None
    name: str | None


def _blob(value):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"blob": base64.b64encode(bytes(value)).decode()}
    return value


def _unblob(value):
    if isinstance(value, dict) and set(value) == {"blob"}:
        return base64.b64decode(value["blob"])
    return value


class Storage:
    """The SQLite database of a durable sandbox's key, served by its guest agent.

    Each call is one transaction, answered once a majority of the key's
    replicas hold its writes. Tables whose names start with `_capsid_` are
    Capsid's own.
    """

    def __init__(self, client: guest.Client | None = None) -> None:
        self._client = client

    def sql(self, query: str, *params: Any) -> list[dict[str, Any]]:
        """Run one statement, and return its rows as dicts by column name."""
        [rows] = self.batch([(query, params)])
        return rows

    def batch(
        self, statements: Iterable[tuple[str, Iterable[Any]]]
    ) -> list[list[dict[str, Any]]]:
        """Run several statements in one transaction, and return the rows of each.

        A parameter or a value is None, a number, text, or bytes.
        """
        body = {
            "statements": [
                {"sql": query, "params": [_blob(value) for value in params]}
                for query, params in statements
            ]
        }
        results = guest._client(self._client).call("POST", "/storage/sql", body=body)
        return [
            [
                dict(zip(result["columns"], map(_unblob, row), strict=True))
                for row in result["rows"]
            ]
            for result in results["results"]
        ]

    def get(self, key: str, default: Any = None) -> Any:
        """The JSON value stored under `key`."""
        try:
            return guest._client(self._client).call("GET", _kv(key))
        except guest.CapsidError as error:
            if error.status != 404:
                raise
            return default

    def put(self, key: str, value: Any) -> None:
        guest._client(self._client).call(
            "PUT", _kv(key), raw=json.dumps(value).encode()
        )

    def delete(self, key: str) -> bool:
        """Delete `key`, and say whether it was there."""
        return guest._client(self._client).call("DELETE", _kv(key))["deleted"]

    def list(self, prefix: str = "", limit: int | None = None) -> dict[str, Any]:
        """The values whose keys start with `prefix`, in the order of their keys."""
        query: dict[str, Any] = {"prefix": prefix}
        if limit is not None:
            query["limit"] = limit
        page = guest._client(self._client).call("GET", "/storage/kv", query)
        return {entry["key"]: entry["value"] for entry in page["entries"]}


def _kv(key):
    return "/storage/kv/" + urllib.parse.quote(key, safe="")


class Alarm:
    """The one alarm of a durable sandbox's key, stored with its database.

    When it is due, Capsid starts the key's sandbox if it stopped, and calls
    the class's `alarm` method, in turn with the other calls. A call that
    raises is tried again, up to 6 times.
    """

    def __init__(self, client: guest.Client | None = None) -> None:
        self._client = client

    def get(self) -> float | None:
        """The time it is set to, in seconds since the Unix epoch."""
        time = guest._client(self._client).call("GET", "/alarm")["time"]
        return None if time is None else time / 1000

    def set(self, time: "float | datetime.datetime") -> None:
        """Set it to `time`, a `datetime` or seconds since the Unix epoch."""
        if isinstance(time, datetime.datetime):
            time = time.timestamp()
        body = {"time": max(0, round(time * 1000))}
        guest._client(self._client).call("PUT", "/alarm", body=body)

    def delete(self) -> None:
        guest._client(self._client).call("DELETE", "/alarm")


storage = Storage()
alarm = Alarm()


class Method:
    """A method of a durable, called with `.remote(*args)` and JSON values."""

    def __init__(self, durable: "Durable", name: str) -> None:
        self._durable = durable
        self.__name__ = name

    def remote(self, *args: Any) -> Any:
        """Call the method in the key's sandbox, which starts if it stopped, and return its value."""
        return self._durable._call(self.__name__, list(args))


class Durable:
    """One key of a durable class, by the class's name: `capsid.Durable("rooms", key)`.

    Inside a sandbox, its launch has to list the class in `durables`, which an
    app does for its own classes.
    """

    def __init__(self, cls: str, key: str, *, cli: "Cli | None" = None) -> None:
        self.cls = cls
        self.key = key
        self._cli = cli

    def __repr__(self) -> str:
        return f"Durable({self.cls!r}, {self.key!r})"

    def __getattr__(self, name: str) -> Method:
        if name.startswith("_"):
            raise AttributeError(name)
        return Method(self, name)

    def _call(self, method, args):
        from capsid.call import in_sandbox

        body = json.dumps(args).encode()
        headers = {METHOD_HEADER: method, "content-type": "application/json"}
        cls, key = (urllib.parse.quote(part, safe="") for part in (self.cls, self.key))
        if self._cli is None and in_sandbox():
            client = guest._client(None)
            path, query = f"/durables/{cls}/{key}/", None
        else:
            from capsid.host import Cli

            client = (self._cli or Cli.default()).client()
            path = f"/durable-classes/{cls}/durables/{key}/fetch"
            query = {"path": "/"}
        status, answered, data = client.request(
            "POST", path, query, headers=headers, raw=body
        )
        if status == 200:
            return json.loads(data or b"null")
        reply = _reply(data)
        if answered.get(FAILURE_HEADER) or "category" in reply or status != 500:
            raise guest._error(status, data)
        raise RemoteError(
            reply.get("type", ""),
            reply.get("error", "the durable failed"),
            reply.get("traceback", ""),
        )


def _reply(data):
    try:
        reply = json.loads(data)
    except ValueError:
        return {}
    return reply if isinstance(reply, dict) else {}


class DurableClass:
    """A class declared with `@app.durable`; `.get(key)` is one of its durables."""

    __name__: str
    __qualname__: str

    def __init__(self, app: "App", cls: type, options: Any, keeping: Keeping):
        import functools

        self.app = app
        self.function = cls
        self.options = options
        self.keeping = keeping
        self.methods = [
            name
            for name, value in vars(cls).items()
            if callable(value) and not name.startswith("_") and name != "alarm"
        ]
        functools.update_wrapper(self, cls, updated=())

    @property
    def deployed_name(self) -> str:
        """The class's name in the cluster, as `capsid durable class ls` shows it."""
        return self.app._deployed(self)

    def get(self, key: str) -> Durable:
        from capsid.call import in_sandbox

        cli = None if in_sandbox() else self.app.cli
        return Durable(self.deployed_name, key, cli=cli)

    def _spec(self, launch: Mapping[str, Any], durables: list[str]) -> dict[str, Any]:
        """The class file, from what a function of the app runs."""
        keeping = self.keeping
        spec = {
            "name": self.app._name(self),
            "image": launch["image"],
            "port": PORT,
            "argv": launch["argv"],
            "working_directory": launch["working_directory"],
            "environment": launch["environment"],
            "bundles": launch["bundles"],
            "functions": launch["functions"],
            "durables": durables,
            "egress": launch["egress"],
            "runtime": launch["runtime"],
            "resources": launch["resources"],
            "storage_mib": keeping.storage_mib,
            "serial": True,
            "idle_ms": round(keeping.idle * 1000),
            "ready_timeout_ms": round(keeping.ready_timeout * 1000),
            "readiness": {"kind": "http", "port": PORT, "path": READY_PATH},
        }
        if keeping.shards is not None:
            spec["shards"] = keeping.shards
        if "placement" in launch:
            spec["placement"] = launch["placement"]
        return spec


def _wait_for_storage():
    """The guest agent loads the key's database from its replicas as the sandbox starts."""
    import http.client
    import time

    deadline = time.monotonic() + STORAGE_WAIT_SECONDS
    while True:
        try:
            alarm.get()
            return
        except guest.CapsidError as error:
            if error.status != 503 or time.monotonic() > deadline:
                raise
        except (OSError, http.client.HTTPException):
            if time.monotonic() > deadline:
                raise
        time.sleep(0.2)


def serve(cls: type) -> None:
    """Serve the method calls and the alarm of the sandbox's key, one at a time, until it stops."""
    import http.server
    import threading
    import traceback

    _wait_for_storage()
    made = cls.__new__(cls)
    made.key = os.environ[KEY_VARIABLE]
    made.storage = storage
    made.__init__()
    turn = threading.Lock()

    def run(method, args):
        import asyncio

        value = getattr(made, method)(*args)
        if hasattr(value, "__await__"):
            value = asyncio.run(value)
        return value

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def answer(self, status, value):
            data = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == READY_PATH:
                self.answer(200, "ready")
            else:
                self.answer(
                    404, {"error": "a durable of the Python SDK takes method calls"}
                )

        def do_POST(self):
            length = int(self.headers.get("content-length") or 0)
            body = self.rfile.read(length)
            method = self.headers.get(METHOD_HEADER)
            if self.path == ALARM_PATH and method is None:
                method, args = "alarm", []
            elif method is not None:
                args = json.loads(body or b"[]")
            else:
                self.answer(
                    404, {"error": "a durable of the Python SDK takes method calls"}
                )
                return
            if (
                method.startswith("_")
                or not callable(getattr(cls, method, None))
                or not isinstance(args, list)
            ):
                self.answer(404, {"error": f"{cls.__name__} has no method {method}"})
                return
            try:
                with turn:
                    value = run(method, args)
                self.answer(200, value)
            except Exception as error:
                self.answer(
                    500,
                    {
                        "error": str(error),
                        "type": f"{type(error).__module__}.{type(error).__qualname__}",
                        "traceback": "".join(traceback.format_exception(error)),
                    },
                )

    class Server(http.server.ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request, client_address):
            # A caller that went away, such as Capsid's worker after a
            # stop, is no fault of the durable's.
            if not isinstance(sys.exc_info()[1], ConnectionError):
                super().handle_error(request, client_address)

    port = int(os.environ.get(PORT_VARIABLE, PORT))
    Server(("0.0.0.0", port), Handler).serve_forever()
