"""Results and failures of remote calls, decoded from what the sandbox posted."""

import base64
import io
import json
import pickle


class RemoteError(Exception):
    """A remote call that failed without an exception this process can rebuild."""

    def __init__(self, kind: str, message: str, remote_traceback: str = "") -> None:
        super().__init__(f"{kind}: {message}" if kind else message)
        self.kind = kind
        self.remote_traceback = remote_traceback


def _finished(member):
    return bool(member) and member["run"]["state"]["kind"] == "finished"


class _Unpickler(pickle.Unpickler):
    def find_class(self, module, name):
        # The runner loads the caller's script under this name.
        if module == "__capsid_main__":
            module = "__main__"
        return super().find_class(module, name)


def _decode(data):
    envelope = json.loads(data)
    if envelope["ok"]:
        return "ok", _Unpickler(io.BytesIO(base64.b64decode(envelope["value"]))).load()
    remote_traceback = envelope.get("traceback", "")
    if envelope.get("exception"):
        try:
            error = _Unpickler(
                io.BytesIO(base64.b64decode(envelope["exception"]))
            ).load()
        except Exception:
            pass
        else:
            if remote_traceback and hasattr(error, "add_note"):
                error.add_note("remote traceback:\n" + remote_traceback)
            return "error", error
    return "error", RemoteError(envelope["type"], envelope["message"], remote_traceback)
