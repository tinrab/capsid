"""Process ownership and accounting shared by acceptance drivers."""

import ctypes
import json
import os
import signal
import sqlite3
import time
from pathlib import Path


def process(identity):
    try:
        stat = (
            Path(f"/proc/{identity['pid']}/stat").read_text().rsplit(")", 1)[1].split()
        )
        return stat[0] not in ("Z", "X") and int(stat[19]) == identity["start_ticks"]
    except (FileNotFoundError, ProcessLookupError):
        return False


def kill(identity):
    # This Python build omits os.pidfd_open; use the libc wrappers with explicit
    # signatures so the check and signal still refer to one pinned process.
    libc = ctypes.CDLL(None, use_errno=True)
    libc.pidfd_open.argtypes = (ctypes.c_int, ctypes.c_uint)
    libc.pidfd_open.restype = ctypes.c_int
    libc.pidfd_send_signal.argtypes = (
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_uint,
    )
    libc.pidfd_send_signal.restype = ctypes.c_int
    descriptor = libc.pidfd_open(identity["pid"], 0)
    if descriptor < 0:
        raise OSError(ctypes.get_errno(), "pidfd_open")
    try:
        assert process(identity)
        if libc.pidfd_send_signal(descriptor, signal.SIGKILL, None, 0):
            raise OSError(ctypes.get_errno(), "pidfd_send_signal")
    finally:
        os.close(descriptor)


def terminate_owned(identities, *, timeout=10):
    """End recorded owners after failed graceful cleanup without following PID reuse."""
    forced = []
    for record in identities:
        if not process(record):
            continue
        try:
            descriptor = os.pidfd_open(record["pid"])
            try:
                if process(record):
                    signal.pidfd_send_signal(descriptor, signal.SIGKILL)
                    forced.append(record)
            finally:
                os.close(descriptor)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + timeout
    live = [record for record in identities if process(record)]
    while live and time.monotonic() < deadline:
        time.sleep(0.05)
        live = [record for record in identities if process(record)]
    return forced, [record for record in identities if process(record)]


def children(pid):
    result = []
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            stat = path.read_text().rsplit(")", 1)[1].split()
            if int(stat[1]) == pid:
                result.append({"pid": int(path.parent.name), "state": stat[0]})
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
    return result


def journal(root, attempt):
    with sqlite3.connect(f"file:{root / 'worker.db'}?mode=ro", uri=True) as connection:
        row = connection.execute(
            "SELECT record FROM attempts WHERE id=?", [attempt]
        ).fetchone()
        return json.loads(row[0]) if row else None


def identity(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return {"pid": pid, "start_ticks": int(fields[19])}


def resources(pid):
    """Sample one process identity, including exit after address-space release."""
    root = Path(f"/proc/{pid}")
    fields = (root / "stat").read_text().rsplit(")", 1)[1].split()
    fd_error = None
    try:
        descriptors = len(list((root / "fd").iterdir()))
    except PermissionError as error:
        fd_error = error
        descriptors = None
    status = dict(
        line.split(":", 1) for line in (root / "status").read_text().splitlines()
    )
    # Linux omits the entire memory section after releasing task->mm, which can
    # happen before the task becomes a zombie. Its resident memory is then zero.
    has_memory = "VmPeak" in status
    if fd_error is not None and has_memory:
        raise fd_error
    rss = int(status["VmRSS"].split()[0]) if has_memory else 0
    peak_rss = int(status["VmHWM"].split()[0]) if has_memory else 0
    final = (root / "stat").read_text().rsplit(")", 1)[1].split()
    if final[19] != fields[19]:
        raise ProcessLookupError(f"process {pid} changed identity during sampling")
    return {
        "pid": pid,
        "start_ticks": int(fields[19]),
        "cpu_seconds": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
        "rss_kib": rss,
        "peak_rss_kib": peak_rss,
        "threads": int(status["Threads"]),
        "descriptors": descriptors,
    }


def wait_until(
    predicate,
    timeout=10,
    interval=0.05,
    *,
    description="expected state",
    ignored=(),
    alive=None,
):
    """Poll until `predicate` returns a true value and return it.

    `ignored` names exceptions that count as "not yet"; `alive`, when given, is
    called before each poll and raises to end the wait early, such as when the
    daemon under test exited.
    """
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        if alive is not None:
            alive()
        try:
            value = predicate()
            if value:
                return value
        except ignored as error:
            last = error
        time.sleep(interval)
    detail = f": {last}" if last is not None else ""
    raise TimeoutError(f"{description} was not observed{detail}")


def remember(root, identities, categories=("attempts", "publishers")):
    """Record every supervisor and VMM process a state directory names, by identity."""
    for category in categories:
        for path in (Path(root) / category).glob("*/status.json"):
            try:
                value = json.loads(path.read_bytes())
            except (FileNotFoundError, json.JSONDecodeError):
                # The record may be gone or still being written.
                continue
            records = (
                [value["process"]] if "process" in value else [value["supervisor"]]
            )
            if value.get("runtime", {}).get("kind") == "running":
                records.append(value["runtime"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record


def terminal(root, categories=("attempts", "publishers", "preparations")):
    return all(
        attempt_terminal(path)
        for category in categories
        for path in (Path(root) / category).glob("*/status.json")
    )


def attempt_terminal(path):
    value = json.loads(path.read_text())
    return (
        value.get("runtime", {}).get("kind") != "running"
        or not process(value["runtime"]["process"])
    ) and not process(value.get("supervisor", value.get("process")))
