"""Arguments and outcomes of remote calls, in the form that the runner and the caller share."""

import base64
import io
import pickle

# Matches `capsid_model::function::MAX_PAYLOAD_BYTES`.
MAX_PAYLOAD_BYTES = 1 << 20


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


def _input(args, kwargs, method=None):
    data = pickle.dumps((args, kwargs, method))
    if len(data) > MAX_PAYLOAD_BYTES:
        raise ValueError(
            f"the arguments of a call hold at most {MAX_PAYLOAD_BYTES} bytes, and these "
            f"are {len(data)}; put larger data in a file beside the code, a volume, or "
            "object storage"
        )
    return {"format": "pickle", "data": base64.b64encode(data).decode()}


def _value(payload):
    data = base64.b64decode(payload["data"])
    if payload["format"] == "pickle":
        return _Unpickler(io.BytesIO(data)).load()
    import json

    return json.loads(data)


def _outcome(call, outcome):
    """What a call returned, or the exception that says why it returned nothing."""
    if outcome is None:
        return None, RemoteError("capsid.Expired", f"the result of {call} expired")
    kind = outcome["kind"]
    if kind == "returned":
        return _value(outcome["value"]), None
    if kind == "raised":
        error = _raised(_value(outcome["error"]))
    elif kind == "timed_out":
        seconds = outcome["timeout_ms"] / 1000
        error = TimeoutError(f"the call ran longer than {seconds:g} s")
    elif kind == "cancelled":
        error = RemoteError("capsid.Cancelled", "the call was cancelled")
    else:
        error = RemoteError("capsid.Failed", outcome["reason"])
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
