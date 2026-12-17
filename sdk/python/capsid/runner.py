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
import contextvars
import http.client
import importlib
import io
import json
import math
import os
import pickle
import random
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from capsid import cls as classes
from capsid import guest, remote, steps
from capsid.errors import CapsidError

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
STREAM_BYTES = 256 * 1024
MAX_OPEN_LINE = 16 * 1024

# The call that a thread or a task works for, in a sandbox that runs several.
_current = contextvars.ContextVar("capsid_call", default=None)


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


def _request(path, body, seconds, until=lambda: None, method="POST"):
    """Ask Capsid, again while the host sets up the sandbox or the controllers pick a leader.

    It gives up after `seconds`, or at the time that `until` returns by then.
    """
    deadline = None if seconds is None else time.monotonic() + seconds
    while True:
        try:
            return guest._client(None).call(method, path, body=body)
        except CapsidError as error:
            if error.status < 500:
                raise
            failure = error
        except (OSError, http.client.HTTPException) as error:
            failure = error
        ends = [at for at in (deadline, until()) if at is not None]
        if ends and time.monotonic() > min(ends):
            raise failure
        time.sleep(RETRY_INTERVAL)


def _connect():
    """Wait until Capsid answers, so that the function's code can rely on it."""
    _request("/self", None, REPORT_SECONDS, method="GET")


def _payload(format, data):
    def keep(part):
        return _request("/call-parts", part, REPORT_SECONDS)

    return remote._payload(format, data, keep)


def _bytes(work):
    """The input of a call."""

    def fetch(index):
        path = f"/calls/{work['call']}/input/{index}"
        return _request(path, None, REPORT_SECONDS, method="GET")

    return remote._data(work["input"], fetch)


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
        if 0 < len(exception) < remote.MAX_PAYLOAD_BYTES // 2:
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


class _Stream:
    """What a call yields, sent to the worker as lines of JSON.

    The worker holds it for the caller, and takes no more when that is behind.
    """

    def __init__(self, call, plain, deadline):
        self.path = f"/calls/{call}/stream"
        # A caller that sent JSON reads JSON; the SDK also takes pickled values.
        self.plain = plain
        self.deadline = deadline
        self.offset = 0

    def send(self, value):
        if self.plain:
            line = value
        else:
            line = {"value": value} if _plain(value) else {"pickle": _pickled(value)}
        data = json.dumps(line).encode() + b"\n"
        for start in range(0, len(data), STREAM_BYTES):
            self._send(data[start : start + STREAM_BYTES], False)

    def close(self):
        """Wait until the caller has everything."""
        self._send(b"", True)

    def _send(self, data, ends):
        body = {
            "offset": self.offset,
            "data": base64.b64encode(data).decode(),
            "ends": ends,
        }
        while True:
            left = self.deadline - time.monotonic()
            if left <= 0:
                raise _Ended
            body["wait_ms"] = min(WAIT_MS, round(left * 1000))
            if _request(self.path, body, left)["done"]:
                break
        self.offset += len(data)


def _pickled(value):
    return base64.b64encode(pickle.dumps(value)).decode()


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


async def _within(attempt, coroutine):
    """Run a call's coroutine in the shared loop, where its steps find the call."""
    steps._attempt.set(attempt)
    return await coroutine


def _wait(future, deadline):
    """Wait for a coroutine. An exception can't reach a thread that waits for a lock."""
    from concurrent import futures

    if not futures.wait([future], max(0, deadline - time.monotonic())).done:
        raise _Ended


class _Marked:
    """An output that starts each line with the call that wrote it.

    A line is written when it ends, so that those of two calls don't mix. What a
    thread of the function's own or another program writes has no mark.
    """

    def __init__(self, stream):
        self._stream = stream
        self._lock = threading.RLock()
        self._open = {}

    def __getattr__(self, name):
        return getattr(self._stream, name)

    def write(self, text):
        call = _current.get()
        with self._lock:
            *lines, rest = (self._open.pop(call, "") + text).split("\n")
            if len(rest) > MAX_OPEN_LINE:
                lines.append(rest)
                rest = ""
            if rest:
                self._open[call] = rest
            self._put(call, lines)
        return len(text)

    def writelines(self, lines):
        for line in lines:
            self.write(line)

    def end(self, call):
        """Write what is left of a call's last line."""
        with self._lock:
            rest = self._open.pop(call, "")
            if rest:
                self._put(call, [rest])
            self._stream.flush()

    def _put(self, call, lines):
        mark = "" if call is None else f"[{call}] "
        self._stream.write("".join(f"{mark}{line}\n" for line in lines))


def _end_output(call):
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, _Marked):
            stream.end(call)
        else:
            stream.flush()


def _cuda(direction):
    """Move what this process has on its GPU into memory, or back."""
    command = [sys.executable, "-m", "capsid.cuda", direction, str(os.getpid())]
    done = subprocess.run(command, stderr=subprocess.PIPE, text=True, check=False)
    return done.stderr.strip() if done.returncode else None


def _uses_cuda():
    """Whether the function's code has loaded the driver's library."""
    with open("/proc/self/maps") as maps:
        return any("libcuda.so" in line for line in maps)


def _pause():
    """Let Capsid save the sandbox. A copy of it goes on from here too."""
    _end_output(None)
    cuda = _uses_cuda()
    if cuda and (error := _cuda("save")):
        sys.stderr.write(f"capsid: no snapshot of this sandbox: {error}\n")
        return
    os.kill(os.getpid(), signal.SIGSTOP)
    if cuda and (error := _cuda("restore")):
        raise RuntimeError(f"the GPU did not get back what was on it: {error}")
    _connect()
    # Copies must not draw the same numbers.
    random.seed()
    if numpy := sys.modules.get("numpy"):
        numpy.random.seed()
    if torch := sys.modules.get("torch"):
        torch.seed()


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
        self.concluded = lambda: None
        self.succeeded = False

    def set_up(self):
        self.function, self.script = _load(os.environ["CAPSID_FUNCTION"])
        if isinstance(self.function, type):
            self.object = classes.create(self.function, classes.given())
            self._hooks("enter")
        if os.environ.get("CAPSID_SNAPSHOT"):
            _pause()
        self._hooks("enter_after_snapshot")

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
            return _request(
                "/calls/next", {"holding": holding, "wait_ms": WAIT_MS}, None
            )
        except _Stopped:
            return "stop"
        except CapsidError as error:
            # The sandbox was told to stop, and the signal is on its way.
            if error.category != "conflict":
                raise
            return "stop"
        finally:
            self.waiting = False

    def _drain(self, work, value, deadline):
        """Run a generator: what it yields is streamed, or returned as a list."""
        if hasattr(value, "__anext__"):
            value = self._synchronous(value, deadline)
        elif not hasattr(value, "__next__"):
            if not work.get("stream"):
                return value
            value = iter((value,))
        if not work.get("stream"):
            return list(value)
        plain = work["input"]["format"] == "json"
        stream = _Stream(work["call"], plain, deadline)
        for part in value:
            stream.send(part)
        stream.close()
        return None

    def _synchronous(self, generator, deadline):
        async def following():
            return await anext(generator)

        while True:
            future = self._submit(following())
            _wait(future, deadline)
            try:
                yield future.result()
            except StopAsyncIteration:
                return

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
        attempt = steps._Attempt(work["call"])
        token = steps._attempt.set(attempt)
        try:
            try:
                data = _bytes(work)
                args, kwargs, method = _arguments(format, data, self.script)
                value = self._target(method)(*args, **kwargs)
                if hasattr(value, "__await__"):
                    future = self._submit(_within(attempt, value))
                    _wait(future, deadline)
                    value = future.result()
                value = self._drain(work, value, deadline)
            finally:
                steps._attempt.reset(token)
                self.alarm = None
                alarm.clear()
                # An exception that is still on its way has to arrive in here.
                for _ in range(5 if alarm.fired else 0):
                    time.sleep(0.001)
        except steps._Suspended:
            return "suspended", None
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
        self.conclude(work, verdict, payload)

    def conclude(self, work, verdict, payload):
        """Report a call that ended, unless it was given back."""
        call = work["call"]
        _end_output(call)
        with self.lock:
            # The sandbox stops and gave the call back.
            if self.holding.pop(call, None) is None:
                return
            self.reporting.add(call)
        self.succeeded = verdict == "returned"
        try:
            self.report(call, verdict, payload, REPORT_SECONDS)
        except (CapsidError, OSError, http.client.HTTPException):
            # A call without a report goes to another sandbox.
            if self.hand_back_at is None:
                raise
        finally:
            with self.lock:
                self.reporting.discard(call)
            self.concluded()

    def report(self, call, verdict, payload, seconds):
        body = {"verdict": verdict}
        if payload is not None:
            body["payload"] = payload
        try:
            _request(f"/calls/{call}", body, seconds, self._report_until)
        except CapsidError as error:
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
            except (CapsidError, OSError, http.client.HTTPException):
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


class _Mixed(Exception):
    """A batch has calls of several methods."""


class _Batches:
    """Hands a function several calls at once.

    A batch starts when it is full, or `seconds` after its first call came. If
    the function fails for a batch, each of its calls runs again alone, so only
    those that can't succeed fail.
    """

    def __init__(self, runner, size, seconds):
        self.runner = runner
        self.size = size
        self.seconds = seconds
        self.waiting = []
        self.changed = threading.Condition()

    def add(self, work):
        with self.changed:
            self.waiting.append((time.monotonic(), work))
            self.changed.notify_all()

    def run(self):
        while True:
            with self.changed:
                self.changed.wait_for(lambda: self.waiting)
                ready = self.waiting[0][0] + self.seconds
                self.changed.wait_for(
                    lambda: len(self.waiting) >= self.size,
                    max(0, ready - time.monotonic()),
                )
                batch = [work for _, work in self.waiting[: self.size]]
                del self.waiting[: self.size]
            self._finish(batch)

    def _finish(self, batch):
        try:
            ended = self._call(batch)
        except _Mixed:
            # Each batch is for one method of a class.
            groups = {}
            for work in batch:
                data = _bytes(work)
                *_, method = _arguments(
                    work["input"]["format"], data, self.runner.script
                )
                groups.setdefault(method, []).append(work)
            for group in groups.values():
                self._finish(group)
            return
        except BaseException as error:
            if len(batch) > 1:
                for work in batch:
                    self._finish([work])
                return
            format = batch[0]["input"]["format"]
            ended = [("raised", _described(error, format == "pickle"))]
        for work, (verdict, payload) in zip(batch, ended, strict=True):
            self.runner.conclude(work, verdict, payload)

    def _call(self, batch):
        items, formats, methods = [], [], set()
        for work in batch:
            format = work["input"]["format"]
            data = _bytes(work)
            args, kwargs, method = _arguments(format, data, self.runner.script)
            if len(args) != 1 or kwargs:
                raise TypeError("a call of a batch function has exactly one argument")
            items.append(args[0])
            formats.append(format)
            methods.add(method)
        if len(methods) > 1:
            raise _Mixed
        values = self.runner._target(method)(items)
        if hasattr(values, "__await__"):
            values = self.runner._submit(values).result()
        values = list(values)
        if len(values) != len(items):
            raise ValueError(
                f"the function returned {len(values)} values for a batch of {len(items)}"
            )
        return [
            ("raised", _described(value, format == "pickle"))
            if isinstance(value, BaseException)
            else ("returned", _returned(format, value))
            for value, format in zip(values, formats, strict=True)
        ]


def _together(runner, most):
    batches = None
    if os.environ.get("CAPSID_BATCH"):
        size, seconds = os.environ["CAPSID_BATCH"].split(":")
        batches = _Batches(runner, int(size), float(seconds))
        threading.Thread(target=batches.run, daemon=True).start()
    slots = threading.Semaphore(most)
    if batches is not None:
        # A slot is free once its call was reported.
        runner.concluded = slots.release

    def finish(work):
        _current.set(work["call"])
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
        if batches is None:
            threading.Thread(target=finish, args=(work,), daemon=True).start()
        else:
            batches.add(work)


def main():
    if os.environ.get("CAPSID_DURABLE"):
        # A durable class serves the calls of its key until the sandbox stops.
        from capsid import durable

        cls, _ = _load(os.environ["CAPSID_FUNCTION"])
        durable.serve(cls)
        return 0

    if os.environ.get("CAPSID_SERVE"):
        # A web endpoint runs its server until the sandbox stops.
        function, _ = _load(os.environ["CAPSID_FUNCTION"])
        function()
        return 0

    most = int(os.environ.get("CAPSID_CALLS", "1"))
    # A batch is one piece of work for all of its calls.
    if most > 1 and not os.environ.get("CAPSID_BATCH"):
        sys.stdout, sys.stderr = _Marked(sys.stdout), _Marked(sys.stderr)

    runner = Runner()
    try:
        _connect()
        runner.set_up()
    except BaseException as error:
        import traceback

        text = "".join(traceback.format_exception(error))
        sys.stderr.write(text)
        _end_output(None)
        _request("/calls/setup-failed", {"error": text[-MAX_TEXT:]}, REPORT_SECONDS)
        return 1

    signal.signal(signal.SIGTERM, runner.stop)
    status = 0
    try:
        if most == 1 and not os.environ.get("CAPSID_BATCH"):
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
    _end_output(None)
    # A call that was given back may still run in its thread.
    os._exit(status)


if __name__ == "__main__":
    sys.exit(main())
