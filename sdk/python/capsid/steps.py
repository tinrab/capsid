"""Steps of a function call that survive a restart, sleeps, and messages.

    @app.function()
    def order(id):
        charged = capsid.step("charge", charge_card, id)
        capsid.sleep(3600)
        if capsid.receive("approval", timeout=86400):
            capsid.step("ship", ship, id)
        return charged

A call that sleeps or waits for a message leaves its sandbox, and runs again
from the start once that is over. Each step that finished returns what it
returned the first time instead of running again, so the code outside steps
has to take the same path each time.
"""

import base64
import contextvars
import json
import pickle
import urllib.parse
from collections.abc import Callable
from typing import Any

# Matches `capsid_model::function::MAX_STEP_BYTES` and `MAX_SLEEP_MS`.
MAX_STEP_BYTES = 1 << 20
MAX_SLEEP_SECONDS = 30 * 24 * 3600


class _Attempt:
    """The call that this thread or task runs, and the sleeps it has had."""

    def __init__(self, call: str) -> None:
        self.call = call
        self.sleeps = 0


_attempt: contextvars.ContextVar[_Attempt | None] = contextvars.ContextVar(
    "capsid_attempt", default=None
)


class _Suspended(BaseException):
    """Ends an attempt whose call sleeps or waits; `except Exception` lets it pass."""


def _current() -> _Attempt:
    attempt = _attempt.get()
    if attempt is None:
        raise RuntimeError(
            "steps, sleeps, and messages belong to a call of a function, "
            "in a function that takes one call at a time and no batches"
        )
    return attempt


def _ask(method: str, path: str, body: Any = None) -> Any:
    from capsid import runner

    return runner._request(path, body, runner.REPORT_SECONDS, method=method)


def _path(kind: str, name: str) -> str:
    call = _current().call
    return f"/calls/{call}/{kind}/{urllib.parse.quote(str(name), safe='')}"


def _plain(value: Any) -> bool:
    import math

    kind = type(value)
    if kind is list:
        return all(map(_plain, value))
    if kind is dict:
        return all(type(key) is str and _plain(item) for key, item in value.items())
    if kind is float:
        return math.isfinite(value)
    return value is None or kind in (bool, int, str)


def _encode(value: Any) -> dict[str, str]:
    """A value as JSON if JSON keeps it, and pickled otherwise."""
    if _plain(value):
        format, data = "json", json.dumps(value, ensure_ascii=False).encode()
    else:
        format, data = "pickle", pickle.dumps(value)
    if len(data) > MAX_STEP_BYTES:
        raise ValueError(
            f"a step's result and a message hold at most 1 MiB, and this is {len(data)} "
            "bytes; keep larger values in a dataset or object storage"
        )
    return {"format": format, "data": base64.b64encode(data).decode()}


def _decode(payload: dict[str, Any]) -> Any:
    from capsid import remote

    return remote._value(payload)


def step(name: str, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Run `fn(*args, **kwargs)` once for this call, and return what it returned.

    A re-run of the call returns the recorded result without running `fn`.
    The result is JSON or pickled, at most 1 MiB. `fn` that raises records
    nothing, so the next run tries again. A step can run twice if the sandbox
    is lost after `fn` returned and before the result was recorded.
    """
    path = _path("steps", name)
    recorded = _ask("GET", path)
    if recorded is not None:
        return _decode(recorded)
    value = fn(*args, **kwargs)
    if hasattr(value, "__await__"):
        raise TypeError("capsid.step runs a plain function; run a coroutine inside one")
    encoded = _encode(value)
    _ask("PUT", path, encoded)
    return value


def sleep(seconds: float, name: str | None = None) -> None:
    """Sleep without a sandbox: the call leaves it, and runs again once the time is over.

    A sleep without a `name` is named by its place among this call's sleeps.
    The sleep starts the first time the call reaches it, at most 30 days.
    """
    attempt = _current()
    if name is None:
        attempt.sleeps += 1
        name = f"sleep-{attempt.sleeps}"
    if not 0 <= seconds <= MAX_SLEEP_SECONDS:
        raise ValueError("a sleep takes 0 seconds to 30 days")
    slept = _ask("POST", _path("sleeps", name), {"ms": round(seconds * 1000)})
    if not slept["done"]:
        raise _Suspended


def receive(name: str, timeout: float | None = None) -> Any:
    """Wait for the message `name`, which `Call.send` or `capsid function send` delivers.

    The call leaves its sandbox while it waits. After `timeout` seconds from
    the first time the call got here, at most 30 days, it raises `TimeoutError`.
    """
    seconds = MAX_SLEEP_SECONDS if timeout is None else timeout
    if not 0 <= seconds <= MAX_SLEEP_SECONDS:
        raise ValueError("a wait for a message takes 0 seconds to 30 days")
    body = {"timeout_ms": round(seconds * 1000)}
    receipt = _ask("POST", _path("messages", name), body)
    if receipt["kind"] == "message":
        return _decode(receipt["value"])
    if receipt["kind"] == "timed_out":
        raise TimeoutError(f"no message {name} came in time")
    raise _Suspended
