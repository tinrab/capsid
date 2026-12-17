"""Calls of deployed functions, from the host and from inside a sandbox.

Both sides speak the same requests: the host through the daemon's API, and a
sandbox through its local Capsid socket.
"""

import base64
import http.client
import os
import time
import uuid
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, NamedTuple

from capsid import guest
from capsid.errors import CapsidError
from capsid.remote import _input, _outcome, _unpickle

if TYPE_CHECKING:
    from capsid.host import Cli

# These match `capsid_model::function`.
MAX_BATCH = 256
MAX_BATCH_BYTES = 5 << 18
WAIT_SECONDS = 20

# How long a request is sent again while the controllers pick a leader.
RETRY_SECONDS = 120
RETRY_INTERVAL = 0.5
# 421 comes from a controller that no longer leads, and 502 from `capsid api`
# when it reaches none.
PASSING = (421, 502, 503, 504)

# After this long, a program that is watched says what its calls wait for.
NOTICE_SECONDS = 3


class Target(NamedTuple):
    """What a call runs: a function, or a method of an object with some parameters."""

    name: str
    method: str | None = None
    parameters: dict[str, str] | None = None

    def call(self, client, args, kwargs, stream=False):
        def keep(part):
            return request(client, "POST", f"/functions/{self.name}/parts", part)

        call: dict[str, Any] = {
            "id": str(uuid.uuid4()),
            "input": _input(args, kwargs, self.method, keep),
        }
        if self.parameters:
            call["parameters"] = self.parameters
        if stream:
            call["stream"] = True
        return call


class Notices:
    """Says on standard error why calls wait, each reason once in a row."""

    def __init__(self, client, function):
        self.client = client
        self.function = function
        self.last = None

    def show(self):
        import sys

        reason = self._reason()
        if reason is not None and reason != self.last:
            print(f"capsid: waiting: {reason}", file=sys.stderr, flush=True)
        self.last = reason

    def _reason(self):
        try:
            found = self.client.call("GET", f"/functions/{self.function}")
        except (CapsidError, OSError, http.client.HTTPException):
            return None
        if not found["counts"]["queued"]:
            return None
        if found["function"].get("blocked"):
            return found["function"]["blocked"]
        for runner in found["runners"]:
            if runner.get("waiting"):
                return runner["waiting"]
        return None


def in_sandbox() -> bool:
    return "CAPSID_SOCKET" in os.environ or os.path.exists(guest.SOCKET)


def _client(cli: "Cli | None") -> guest.Client:
    if cli is None and in_sandbox():
        return guest._client(None)
    if cli is None:
        from capsid.host import Cli

        cli = Cli.default()
    return cli.client()


def request(client: guest.Client, method: str, path: str, body: Any = None) -> Any:
    """Send a request that may arrive twice until a controller answers it."""
    deadline = time.monotonic() + RETRY_SECONDS
    while True:
        try:
            return client.call(method, path, body=body)
        except CapsidError as error:
            if error.status not in PASSING or time.monotonic() > deadline:
                raise
        except (OSError, http.client.HTTPException):
            if time.monotonic() > deadline:
                raise
        time.sleep(RETRY_INTERVAL)


class Call:
    """One call of a function.

    `Call(id)` finds a call from any process on the host. A sandbox also needs
    the `function` of the call, which `spawn` sets.
    """

    def __init__(
        self, id: str, *, function: str | None = None, cli: "Cli | None" = None
    ) -> None:
        self.id = str(id)
        self._function = function
        self._cli = cli
        self._outcome: tuple[Any, BaseException | None] | None = None

    def __repr__(self) -> str:
        return f"Call({self.id!r})"

    @property
    def function(self) -> str:
        """The ID of the function that the call belongs to."""
        if self._function is None:
            if self._cli is None and in_sandbox():
                raise ValueError("inside a sandbox, pass the call's `function` too")
            found = request(_client(self._cli), "GET", f"/calls/{self.id}")
            self._function = found["function"]
        return self._function

    def get(self, timeout: float | None = None) -> Any:
        """Wait for the call, and return its value or raise its exception.

        After `timeout` seconds it raises `TimeoutError`, and the call goes on.
        """
        if self._outcome is None:
            self._outcome = self._wait(timeout)
        value, error = self._outcome
        if error is not None:
            raise error
        return value

    def done(self) -> bool:
        """Whether the call has ended."""
        if self._outcome is None:
            answers = self._answers(0)
            if answers:
                self._outcome = _ended(_client(self._cli), self.function, answers[0])
        return self._outcome is not None

    def cancel(self) -> None:
        """Stop the call."""
        _cancel(_client(self._cli), self.function, [self.id])

    def send(self, name: str, value: Any = None) -> None:
        """Send the call a message, which its `capsid.receive(name)` returns.

        A call holds one message of a name; a second one is refused.
        """
        from capsid.steps import _encode

        body = {"call": self.id, "name": name, "value": _encode(value)}
        request(
            _client(self._cli), "POST", f"/functions/{self.function}/messages", body
        )

    def logs(self) -> str:
        """What the call wrote so far; only on the host."""
        if self._cli is None and in_sandbox():
            raise RuntimeError("a sandbox can't read the output of a call")
        from capsid.host import Cli

        cli = self._cli or Cli.default()
        return cli.output("function", "logs", self.id).decode(errors="replace")

    def _wait(self, timeout, notices=None):
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            wait = WAIT_SECONDS if notices is None else NOTICE_SECONDS
            if deadline is not None:
                wait = min(wait, max(0, deadline - time.monotonic()))
            answers = self._answers(wait)
            if answers:
                return _ended(_client(self._cli), self.function, answers[0])
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"{self.id} is still going after {timeout:g} s")
            if notices is not None:
                notices.show()

    def _answers(self, wait):
        return _answers(_client(self._cli), self.function, [self.id], [], wait)


def spawn(target, args, kwargs, keep, cli, *, batch=True) -> Call:
    """Start a call whose result stays for `keep` seconds, or a day.

    Calls that someone waits for go before a `batch`.
    """
    client = _client(cli)
    call = target.call(client, args, kwargs)
    submitted = _submit(client, target.name, [call], keep, batch)
    return Call(call["id"], function=submitted["function"], cli=cli)


def remote(target, args, kwargs, cli, shown=False) -> Any:
    call = spawn(target, args, kwargs, None, cli, batch=False)
    try:
        notices = Notices(_client(cli), call.function) if shown else None
        call._outcome = call._wait(None, notices)
    except BaseException:
        call.cancel()
        raise
    _answers(_client(cli), call.function, [], [call.id], 0)
    return call.get()


def stream(target, args, kwargs, cli, shown=False) -> Iterator[Any]:
    """Yield what a call yields, while it runs."""
    import json

    client = _client(cli)
    call = target.call(client, args, kwargs, stream=True)
    function = _submit(client, target.name, [call], None, False)["function"]
    notices = Notices(client, function) if shown else None
    body = {"call": call["id"], "offset": 0}
    rest, ended = b"", None
    try:
        while ended is None:
            wait = WAIT_SECONDS if notices is None else NOTICE_SECONDS
            body["wait_ms"] = guest._milliseconds(wait)
            page = request(client, "POST", f"/functions/{function}/stream", body)
            data = base64.b64decode(page.get("data", ""))
            body |= {"offset": page["offset"], "attempt": page.get("attempt")}
            ended = page.get("ended")
            *lines, rest = (rest + data).split(b"\n")
            for line in lines:
                part = json.loads(line)
                yield part["value"] if "value" in part else _unpickle(part["pickle"])
            if not data and ended is None and notices is not None:
                notices.show()
        _, error = _ended(client, function, ended)
        if error is not None:
            raise error
    finally:
        if ended is None:
            _cancel(client, function, [call["id"]])
        else:
            _answers(client, function, [], [call["id"]], 0)


def each(target, inputs, order, return_exceptions, cli, shown=False) -> Iterator[Any]:
    """Send a call for each input, as many at a time as the function has use for."""
    client = _client(cli)
    inputs = enumerate(inputs)
    waiting: dict[str, int] = {}
    ready: dict[int, tuple[Any, BaseException | None]] = {}
    received: list[str] = []
    function, window, following = None, MAX_BATCH, 0
    held, more = None, True
    notices = None
    try:
        while True:
            while more and len(waiting) < window:
                batch, held, more = _batch(
                    client, target, inputs, held, window - len(waiting)
                )
                if not batch:
                    break
                waiting.update((call["id"], index) for index, call in batch)
                calls = [call for _, call in batch]
                submitted = _submit(client, target.name, calls, None, True)
                # A redeployed function keeps its ID.
                function, window = submitted["function"], submitted["window"]

            if not waiting:
                return
            asked = list(waiting)[:MAX_BATCH]
            if shown and notices is None:
                notices = Notices(client, function)
            wait = NOTICE_SECONDS if shown else WAIT_SECONDS
            answers = _answers(client, function, asked, received, wait)
            received = []
            if not answers and notices is not None:
                notices.show()
            for answer in answers:
                index = waiting.pop(answer["call"])
                received.append(answer["call"])
                ready[index] = _ended(client, function, answer)

            while ready:
                index = following if order else next(iter(ready))
                if index not in ready:
                    break
                following += 1
                value, error = ready.pop(index)
                if error is not None and not return_exceptions:
                    raise error
                yield value if error is None else error
    finally:
        if function is not None:
            open_calls = list(waiting)
            for start in range(0, len(open_calls), MAX_BATCH):
                _cancel(client, function, open_calls[start : start + MAX_BATCH])
            if received:
                _answers(client, function, [], received, 0)


def _batch(client, target, inputs, held, room):
    """The next calls that fit in one request, the one that didn't, and whether more may come."""
    batch, size = [], 0
    while len(batch) < min(room, MAX_BATCH):
        if held is None:
            try:
                index, item = next(inputs)
            except StopIteration:
                return batch, None, False
            held = index, target.call(client, (item,), {})
        size += len(held[1]["input"].get("data", "")) * 3 // 4
        if batch and size > MAX_BATCH_BYTES:
            break
        batch.append(held)
        held = None
    return batch, held, True


def _submit(client, target, calls, keep, batch):
    body = {"calls": calls, "batch": batch}
    if keep is not None:
        body["keep_ms"] = guest._milliseconds(keep)
    return request(client, "POST", f"/functions/{target}/calls", body)


def _answers(client, function, calls, received, wait):
    body = {
        "calls": calls,
        "received": received,
        "wait_ms": guest._milliseconds(wait),
    }
    return request(client, "POST", f"/functions/{function}/answers", body)


def _ended(client, function, answer):
    """What an ended call returned, or its exception, with all parts of a large value."""

    def fetch(index):
        body = {"call": answer["call"], "index": index}
        return request(client, "POST", f"/functions/{function}/result", body)

    return _outcome(answer["call"], answer.get("outcome"), fetch)


def _cancel(client, function, calls):
    request(client, "POST", f"/functions/{function}/cancel", {"calls": calls})
