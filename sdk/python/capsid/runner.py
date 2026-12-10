"""Run the calls of a function inside a sandbox: `python3 -m capsid.runner`.

`CAPSID_FUNCTION` is the function, as `module:qualname` or `script.py:qualname`,
and `CAPSID_PYTHON` the `major.minor` of the Python that deployed it. The runner
asks for a call, runs it, reports how it ended, and asks for the next, until
Capsid says that the sandbox has done its part. `CAPSID_CALLS` is how many calls
it runs at the same time, each in its own thread.
"""

import base64
import http.client
import importlib
import io
import json
import math
import os
import pickle
import sys
import threading
import time
from pathlib import Path

from capsid import guest
from capsid.remote import MAX_PAYLOAD_BYTES

# The script that defined a function is loaded under this name, so its
# `if __name__ == "__main__":` block, which usually starts the calls, stays off.
SCRIPT_MODULE = "__capsid_main__"
WAIT_MS = 30_000
RETRY_INTERVAL = 0.25
# A report is worth more than the sandbox's time: without it the call runs again.
REPORT_SECONDS = 600
MAX_TEXT = 64 * 1024


class _Unpickler(pickle.Unpickler):
    def __init__(self, data, script):
        super().__init__(io.BytesIO(data))
        self.script = script

    def find_class(self, module, name):
        if module == "__main__" and self.script is not None:
            module = SCRIPT_MODULE
        return super().find_class(module, name)


def _load(reference):
    location, _, qualname = reference.partition(":")
    script = None
    if location.endswith(".py"):
        from importlib import util

        spec = util.spec_from_file_location(SCRIPT_MODULE, Path(location))
        module = util.module_from_spec(spec)
        sys.modules[SCRIPT_MODULE] = module
        spec.loader.exec_module(module)
        script = module
    else:
        module = importlib.import_module(location)
    value = module
    for part in qualname.split("."):
        value = getattr(value, part)
    # `@app.function` wraps the callable; the runner calls what it wraps.
    return getattr(value, "function", value), script


def _request(path, body, seconds):
    """Ask Capsid, again while the host sets up the sandbox or the controllers pick a leader."""
    deadline = None if seconds is None else time.monotonic() + seconds
    while True:
        try:
            return guest._client(None).call("POST", path, body=body)
        except guest.CapsidError as error:
            if error.status < 500:
                raise
            failure = error
        except (OSError, http.client.HTTPException) as error:
            failure = error
        if deadline is not None and time.monotonic() > deadline:
            raise failure
        time.sleep(RETRY_INTERVAL)


def _payload(format, data):
    if len(data) > MAX_PAYLOAD_BYTES:
        raise ValueError(
            f"a function returns at most {MAX_PAYLOAD_BYTES} bytes, and this is "
            f"{len(data)}; put larger data in a volume or object storage"
        )
    return {"format": format, "data": base64.b64encode(data).decode()}


def _plain(value):
    """Whether `value` comes back from JSON as it is."""
    kind = type(value)
    if kind is list:
        return all(map(_plain, value))
    if kind is dict:
        return all(type(key) is str and _plain(item) for key, item in value.items())
    if kind is float:
        return math.isfinite(value)
    return value is None or kind in (bool, int, str)


def _returned(format, value):
    if format == "json":
        return _payload(format, json.dumps(value).encode())
    # A shell or another language can read JSON, and pickle keeps the rest.
    try:
        if _plain(value):
            data = json.dumps(value, ensure_ascii=False).encode()
            if len(data) <= MAX_PAYLOAD_BYTES:
                return _payload("json", data)
    except (RecursionError, ValueError):
        pass
    return _payload(format, pickle.dumps(value))


def _described(error, with_exception):
    import traceback

    described = {
        "type": f"{type(error).__module__}.{type(error).__qualname__}",
        "message": str(error)[:MAX_TEXT],
        "traceback": "".join(traceback.format_exception(error))[-MAX_TEXT:],
    }
    if with_exception:
        try:
            exception = base64.b64encode(pickle.dumps(error)).decode()
        except Exception:
            exception = ""
        if 0 < len(exception) < MAX_PAYLOAD_BYTES // 2:
            described["exception"] = exception
    return _payload("json", json.dumps(described).encode())


def _arguments(format, data, script):
    if format == "pickle":
        return _Unpickler(data, script).load()
    if not data:
        return (), {}
    described = json.loads(data)
    return described.get("args", []), described.get("kwargs", {})


class Runner:
    def __init__(self):
        self.loaded = None
        self.failure = None
        # A function whose module fails to import says so in each call, where
        # the caller sees it.
        try:
            self.loaded = _load(os.environ["CAPSID_FUNCTION"])
        except BaseException as error:
            self.failure = error

    def run(self, work):
        """Run one call, and return how it ended."""
        format = work["input"]["format"]
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        expected = os.environ.get("CAPSID_PYTHON", version)
        if format == "pickle" and version != expected:
            mismatch = {
                "type": "capsid.VersionMismatch",
                "message": f"the app was deployed with Python {expected} and the image "
                f"runs {version}; pickled arguments need the same minor version, so "
                f"pick an image with Python {expected}",
            }
            return "fatal", _payload("json", json.dumps(mismatch).encode())

        try:
            if self.failure is not None:
                raise self.failure
            function, script = self.loaded
            data = base64.b64decode(work["input"]["data"])
            args, kwargs = _arguments(format, data, script)
            value = function(*args, **kwargs)
        except BaseException as error:
            return "raised", _described(error, format == "pickle")

        try:
            return "returned", _returned(format, value)
        except Exception as error:
            # Another attempt would return the same.
            return "fatal", _described(error, format == "pickle")

    def finish(self, work):
        verdict, payload = self.run(work)
        sys.stdout.flush()
        sys.stderr.flush()
        body = {"verdict": verdict, "payload": payload}
        try:
            _request(f"/calls/{work['call']}", body, REPORT_SECONDS)
        except guest.CapsidError as error:
            # The call was cancelled, or went to another sandbox meanwhile.
            if error.category not in ("conflict", "not_found"):
                raise


def _next(holding):
    return _request("/calls/next", {"holding": holding, "wait_ms": WAIT_MS}, None)


def _one_by_one(runner):
    while True:
        answer = _next([])
        if answer == "stop":
            return
        if answer != "wait":
            runner.finish(answer["call"])


def _together(runner, most):
    slots = threading.Semaphore(most)
    holding = set()
    lock = threading.Lock()

    def finish(work):
        try:
            runner.finish(work)
        finally:
            with lock:
                holding.discard(work["call"])
            slots.release()

    while True:
        slots.acquire()
        with lock:
            held = sorted(holding)
        answer = _next(held)
        if answer == "stop":
            return
        if answer == "wait":
            slots.release()
            continue
        work = answer["call"]
        with lock:
            holding.add(work["call"])
        threading.Thread(target=finish, args=(work,)).start()


def main():
    if os.environ.get("CAPSID_SERVE"):
        # A web endpoint runs its server until the sandbox stops.
        function, _ = _load(os.environ["CAPSID_FUNCTION"])
        function()
        return 0

    most = int(os.environ.get("CAPSID_CALLS", "1"))
    runner = Runner()
    if most == 1:
        _one_by_one(runner)
    else:
        _together(runner, most)
    return 0


if __name__ == "__main__":
    sys.exit(main())
