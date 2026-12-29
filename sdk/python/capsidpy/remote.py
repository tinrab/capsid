"""Arguments and outcomes of remote calls, in the form that the runner and the caller share."""

import base64
import io
import pickle

from capsidpy.constants import MAX_PAYLOAD_BYTES, MAX_PAYLOAD_PARTS
from capsidpy.errors import TimedOut


class RemoteError(Exception):
    """A remote call that failed without an exception this process can rebuild."""

    def __init__(self, kind: str, message: str, remote_traceback: str = "") -> None:
        super().__init__(f"{kind}: {message}" if kind else message)
        self.kind = kind
        self.remote_traceback = remote_traceback


class _Unpickler(pickle.Unpickler):
    def find_class(self, module, name):
        # The runner loads the caller's script under this name.
        if module == "__capsid_main__":
            module = "__main__"
        return super().find_class(module, name)


def _payload(format, data, keep):
    """A value as a call carries it; `keep` sends a part of a large one ahead."""
    if len(data) <= MAX_PAYLOAD_BYTES:
        return {"format": format, "data": base64.b64encode(data).decode()}
    if len(data) > MAX_PAYLOAD_PARTS * MAX_PAYLOAD_BYTES:
        raise ValueError(
            f"a call takes and returns at most {MAX_PAYLOAD_PARTS} MiB, and this is "
            f"{len(data)} bytes; put larger data in a dataset or object storage"
        )
    parts = [
        keep(
            {"data": base64.b64encode(data[start : start + MAX_PAYLOAD_BYTES]).decode()}
        )
        for start in range(0, len(data), MAX_PAYLOAD_BYTES)
    ]
    return {"format": format, "parts": [part["digest"] for part in parts]}


def _data(payload, fetch):
    """The bytes of a value; `fetch` gets the part with a number."""
    if not payload.get("parts"):
        return base64.b64decode(payload.get("data", ""))
    return b"".join(
        base64.b64decode(fetch(index)["data"]) for index in range(len(payload["parts"]))
    )


def _input(args, kwargs, method=None, keep=None):
    return _payload("pickle", pickle.dumps((args, kwargs, method)), keep)


def _unpickle(text):
    return _Unpickler(io.BytesIO(base64.b64decode(text))).load()


def _value(payload, fetch=None):
    data = _data(payload, fetch)
    if payload["format"] == "pickle":
        return _Unpickler(io.BytesIO(data)).load()
    import json

    return json.loads(data)


def _outcome(call, outcome, fetch=None):
    """What a call returned, or the exception that says why it returned nothing."""
    if outcome is None:
        return None, RemoteError("capsidpy.Expired", f"the result of {call} expired")
    kind = outcome["kind"]
    if kind == "returned":
        return _value(outcome["value"], fetch), None
    if kind == "raised":
        error = _raised(_value(outcome["error"], fetch))
    elif kind == "timed_out":
        seconds = outcome["timeout_ms"] / 1000
        error = TimedOut(f"the call ran longer than {seconds:g} s")
    elif kind == "cancelled":
        error = RemoteError("capsidpy.Cancelled", "the call was cancelled")
    else:
        error = RemoteError("capsidpy.Failed", outcome["reason"])
    error.add_note(f"`capsid function logs {call}` prints what the call wrote")
    return None, error


def _raised(described):
    remote_traceback = described.get("traceback", "")
    if described.get("exception"):
        try:
            data = base64.b64decode(described["exception"])
            error = _Unpickler(io.BytesIO(data)).load()
        except Exception:
            pass
        else:
            if isinstance(error, BaseException):
                error.add_note("remote traceback:\n" + remote_traceback)
                return error
    return RemoteError(described["type"], described["message"], remote_traceback)
