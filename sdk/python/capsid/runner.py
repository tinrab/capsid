"""Run the calls of a function inside a sandbox: `python3 -m capsid.runner`.

`CAPSID_FUNCTION` is the function, as `module:qualname` or `script.py:qualname`,
and `CAPSID_PYTHON` the `major.minor` of the Python that deployed it. The runner
loads the function, or makes the object of a class, and says so if that fails.
Then it asks for a call, runs it, reports how it ended, and asks for the next,
until Capsid says that the sandbox has done its part. `CAPSID_CALLS` is how many
calls it runs at the same time.

A sandbox that has to stop gets SIGTERM and `CAPSID_STOP_GRACE` seconds. Calls
that don't end in time go back to the queue, for another sandbox.
"""

import base64
import http.client
import importlib
import io
import json
import math
import os
import pickle
import signal
import sys
import threading
import time
from pathlib import Path

from capsid import cls as classes
from capsid import guest
from capsid.remote import MAX_PAYLOAD_BYTES

# The script that defined a function is loaded under this name, so its
# `if __name__ == "__main__":` block, which usually starts the calls, stays off.
SCRIPT_MODULE = "__capsid_main__"
WAIT_MS = 30_000
RETRY_INTERVAL = 0.25
# A report is worth more than the sandbox's time: without it the call runs again.
REPORT_SECONDS = 600
# Kept free at the end of the grace to give back calls.
HAND_BACK_SECONDS = 2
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


def _request(path, body, seconds, until=lambda: None):
    """Ask Capsid, again while the host sets up the sandbox or the controllers pick a leader.

    It gives up after `seconds`, or at the time that `until` returns by then.
    """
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
        ends = [at for at in (deadline, until()) if at is not None]
        if ends and time.monotonic() > min(ends):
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
    described = json.loads(data) if data else {}
    return (
        described.get("args", []),
        described.get("kwargs", {}),
        described.get("method"),
    )


class _Ended(BaseException):
    """Raised in a call whose time is over."""


class _Stopped(BaseException):
    """Raised in the main thread when it waits for a call and the sandbox stops."""


class _Alarm:
    """Raises `_Ended` in the thread that runs a call, unless the call ends first.

    The main thread gets a signal, which also ends a system call. In another
    thread the exception waits until the interpreter runs there again.
    """

    def __init__(self, seconds):
        self.thread = threading.get_ident()
        self.main = threading.current_thread() is threading.main_thread()
        self.lock = threading.Lock()
        self.over = False
        self.fired = False
        self.timer = None
        if self.main:
            signal.signal(signal.SIGALRM, self._raise)
        self.set(seconds)

    def set(self, seconds):
        seconds = max(seconds, 0.001)
        if self.main:
            signal.setitimer(signal.ITIMER_REAL, seconds)
            return
        self.timer = threading.Timer(seconds, self._interrupt)
        self.timer.daemon = True
        self.timer.start()

    def _raise(self, *_):
        if not self.over:
            self.over = True
            raise _Ended

    def _interrupt(self):
        import ctypes

        with self.lock:
            if not self.over:
                self.over = self.fired = True
                ctypes.pythonapi.PyThreadState_SetAsyncExc(
                    ctypes.c_ulong(self.thread), ctypes.py_object(_Ended)
                )

    def clear(self):
        if self.main:
            self.over = True
            signal.setitimer(signal.ITIMER_REAL, 0)
            return
        with self.lock:
            self.over = True
        self.timer.cancel()


def _wait(future, deadline):
    """Wait for a coroutine. An exception can't reach a thread that waits for a lock."""
    from concurrent import futures

    if not futures.wait([future], max(0, deadline - time.monotonic())).done:
        raise _Ended


class Runner:
    def __init__(self):
        self.grace = float(os.environ.get("CAPSID_STOP_GRACE", "10"))
        self.loop = None
        self.object = None
        # When a sandbox that stops gives back its calls.
        self.hand_back_at = None
        self.waiting = False
        self.alarm = None
        self.lock = threading.Lock()
        self.holding = {}
        # Calls that ended and whose reports are on their way.
        self.reporting = set()
        self.succeeded = False

    def set_up(self):
        self.function, self.script = _load(os.environ["CAPSID_FUNCTION"])
        if isinstance(self.function, type):
            self.object = classes.create(self.function, classes.given())
            self._hooks("enter")

    def _hooks(self, role):
        if self.object is None:
            return
        for name in classes.members(self.function, role):
            result = getattr(self.object, name)()
            if hasattr(result, "__await__"):
                self._submit(result).result()

    def _submit(self, coroutine):
        """Run a coroutine in the event loop that every call of the sandbox shares."""
        import asyncio

        with self.lock:
            if self.loop is None:
                self.loop = asyncio.new_event_loop()
                threading.Thread(target=self.loop.run_forever, daemon=True).start()
        return asyncio.run_coroutine_threadsafe(coroutine, self.loop)

    def _target(self, method):
        if self.object is None:
            return self.function
        if method not in classes.members(self.function, "method"):
            raise AttributeError(f"{self.function.__name__} has no method {method}")
        return getattr(self.object, method)

    def stop(self, *_):
        """Handle SIGTERM: let calls end while there is time."""
        if self.hand_back_at is not None:
            return
        has_exit = self.object is not None and classes.members(self.function, "exit")
        kept = self.grace / 2 if has_exit else min(HAND_BACK_SECONDS, self.grace / 2)
        self.hand_back_at = time.monotonic() + self.grace - kept
        if self.waiting:
            raise _Stopped
        if self.alarm is not None:
            left, _ = signal.getitimer(signal.ITIMER_REAL)
            self.alarm.set(min(left or self.grace, self.grace - kept))

    def next(self, holding):
        """Ask for a call; "stop" once the sandbox has to stop."""
        if self.hand_back_at is not None:
            return "stop"
        try:
            self.waiting = True
            if self.hand_back_at is not None:
                return "stop"
            answer = _request(
                "/calls/next", {"holding": holding, "wait_ms": WAIT_MS}, None
            )
            self.waiting = False
            return answer
        except _Stopped:
            return "stop"
        except guest.CapsidError as error:
            # The sandbox was told to stop, and the signal is on its way.
            if error.category != "conflict":
                raise
            return "stop"
        finally:
            self.waiting = False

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

        future = None
        seconds = work["timeout_ms"] / 1000
        deadline = time.monotonic() + seconds
        alarm = _Alarm(seconds)
        if alarm.main:
            self.alarm = alarm
        try:
            try:
                data = base64.b64decode(work["input"]["data"])
                args, kwargs, method = _arguments(format, data, self.script)
                value = self._target(method)(*args, **kwargs)
                if hasattr(value, "__await__"):
                    future = self._submit(value)
                    _wait(future, deadline)
                    value = future.result()
            finally:
                self.alarm = None
                alarm.clear()
                # An exception that is still on its way has to arrive in here.
                for _ in range(5 if alarm.fired else 0):
                    time.sleep(0.001)
        except _Ended:
            if future is not None:
                future.cancel()
            return ("timed_out" if self.hand_back_at is None else "handed_back"), None
        except BaseException as error:
            return "raised", _described(error, format == "pickle")

        try:
            return "returned", _returned(format, value)
        except Exception as error:
            # Another attempt would return the same.
            return "fatal", _described(error, format == "pickle")

    def finish(self, work):
        call = work["call"]
        with self.lock:
            self.holding[call] = work
        verdict, payload = self.run(work)
        sys.stdout.flush()
        sys.stderr.flush()
        with self.lock:
            # The sandbox stops and gave the call back.
            if self.holding.pop(call, None) is None:
                return
            self.reporting.add(call)
        self.succeeded = verdict == "returned"
        try:
            self.report(call, verdict, payload, REPORT_SECONDS)
        except (guest.CapsidError, OSError, http.client.HTTPException):
            # A call without a report goes to another sandbox.
            if self.hand_back_at is None:
                raise
        finally:
            with self.lock:
                self.reporting.discard(call)

    def report(self, call, verdict, payload, seconds):
        body = {"verdict": verdict}
        if payload is not None:
            body["payload"] = payload
        try:
            _request(f"/calls/{call}", body, seconds, self._report_until)
        except guest.CapsidError as error:
            # The call was cancelled, or went to another sandbox meanwhile.
            if error.category not in ("conflict", "not_found"):
                raise

    def _report_until(self):
        if self.hand_back_at is None:
            return None
        return self.hand_back_at + HAND_BACK_SECONDS / 2

    def close(self):
        """Wait for the calls that are left, or give them back, and clean up."""
        while self.holding or self.reporting:
            if self.hand_back_at is not None and time.monotonic() >= self.hand_back_at:
                break
            time.sleep(0.05)
        with self.lock:
            left, self.holding = list(self.holding), {}
        for call in left:
            try:
                self.report(call, "handed_back", None, HAND_BACK_SECONDS / 2)
            except (guest.CapsidError, OSError, http.client.HTTPException):
                # It goes back to the queue when the sandbox is gone.
                break
        self._hooks("exit")


def _one_by_one(runner):
    while True:
        answer = runner.next([])
        if answer == "stop":
            return
        if answer != "wait":
            runner.finish(answer["call"])


def _together(runner, most):
    slots = threading.Semaphore(most)

    def finish(work):
        try:
            runner.finish(work)
        finally:
            slots.release()

    while True:
        # A signal handler runs only between two waits.
        while not slots.acquire(timeout=0.2):
            if runner.hand_back_at is not None:
                return
        with runner.lock:
            held = sorted({*runner.holding, *runner.reporting})
        answer = runner.next(held)
        if answer == "stop":
            return
        if answer == "wait":
            slots.release()
            continue
        work = answer["call"]
        with runner.lock:
            runner.holding[work["call"]] = work
        threading.Thread(target=finish, args=(work,), daemon=True).start()


def main():
    if os.environ.get("CAPSID_SERVE"):
        # A web endpoint runs its server until the sandbox stops.
        function, _ = _load(os.environ["CAPSID_FUNCTION"])
        function()
        return 0

    runner = Runner()
    try:
        runner.set_up()
    except BaseException as error:
        import traceback

        text = "".join(traceback.format_exception(error))
        sys.stderr.write(text)
        sys.stderr.flush()
        _request("/calls/setup-failed", {"error": text[-MAX_TEXT:]}, REPORT_SECONDS)
        return 1

    signal.signal(signal.SIGTERM, runner.stop)
    most = int(os.environ.get("CAPSID_CALLS", "1"))
    status = 0
    try:
        if most == 1:
            _one_by_one(runner)
        else:
            _together(runner, most)
        runner.close()
        # What the sandbox wrote becomes a version of a dataset only if it ends
        # well.
        if os.environ.get("CAPSID_PUBLISHES") and not runner.succeeded:
            status = 1
    except BaseException:
        import traceback

        traceback.print_exc()
        status = 1
    sys.stdout.flush()
    sys.stderr.flush()
    # A call that was given back may still run in its thread.
    os._exit(status)


if __name__ == "__main__":
    sys.exit(main())
