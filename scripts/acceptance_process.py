"""Process ownership and accounting shared by acceptance drivers.

Only this module reads `/proc/<pid>/stat`. A process is named by its identity,
its PID and its start time in clock ticks, so a reused PID is never followed.
"""

import json
import os
import signal
import sqlite3
import subprocess
import time
from pathlib import Path


def stat(pid):
    """The fields of `/proc/<pid>/stat` after the command name, from the state on."""
    return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()


def process(identity):
    try:
        fields = stat(identity["pid"])
    except (FileNotFoundError, ProcessLookupError):
        return False
    return fields[0] not in ("Z", "X") and int(fields[19]) == identity["start_ticks"]


def kill(identity, number=signal.SIGKILL):
    """Signal the process `identity` names through a pidfd; return whether it was signalled."""
    try:
        descriptor = os.pidfd_open(identity["pid"])
    except ProcessLookupError:
        return False
    try:
        if not process(identity):
            return False
        signal.pidfd_send_signal(descriptor, number)
        return True
    except ProcessLookupError:
        return False
    finally:
        os.close(descriptor)


def stop(child, timeout=5):
    """End a child process and return whether SIGTERM was enough: one that is
    still there after `timeout` seconds is killed."""
    if child.poll() is not None:
        return True
    child.terminate()
    try:
        child.wait(timeout=timeout)
        return True
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait(timeout=5)
        return False


def terminate_owned(identities, *, timeout=10):
    """End recorded owners after failed graceful cleanup without following PID reuse."""
    forced = [record for record in identities if kill(record)]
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
            fields = stat(path.parent.name)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if int(fields[1]) == pid:
            result.append(
                {
                    "pid": int(path.parent.name),
                    "state": fields[0],
                    "start_ticks": int(fields[19]),
                }
            )
    return result


def descendants(pid):
    """The identities of every process below `pid`."""
    found, pending = [], [pid]
    while pending:
        for child in children(pending.pop()):
            found.append({"pid": child["pid"], "start_ticks": child["start_ticks"]})
            pending.append(child["pid"])
    return found


def journal(root, attempt):
    with sqlite3.connect(f"file:{root / 'worker.db'}?mode=ro", uri=True) as connection:
        row = connection.execute(
            "SELECT record FROM attempts WHERE id=?", [attempt]
        ).fetchone()
        return json.loads(row[0]) if row else None


def identity(pid):
    return {"pid": pid, "start_ticks": int(stat(pid)[19])}


def vmms():
    """The identity of each live Firecracker process, with the arguments of the
    task that supervises it: a VMM's own name paths in its root."""
    for path in Path("/proc").glob("[0-9]*/comm"):
        try:
            if path.read_text().strip() != "firecracker":
                continue
            record = identity(int(path.parent.name))
            supervisor = Path("/proc", stat(record["pid"])[1], "cmdline").read_text()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if process(record):
            yield record, supervisor.split("\0")


def resources(pid):
    """Sample one process identity, including exit after address-space release."""
    root = Path(f"/proc/{pid}")
    fields = stat(pid)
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
    final = stat(pid)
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


def holds(predicate, seconds, interval=0.1, *, description="expected state"):
    """Check that `predicate` stays true for `seconds`, and return its last value."""
    deadline = time.monotonic() + seconds
    while True:
        value = predicate()
        assert value, f"{description} did not hold for {seconds} seconds"
        if time.monotonic() >= deadline:
            return value
        time.sleep(interval)


def remember(root, identities, categories=("attempts", "publishers")):
    """Record every supervisor, VMM, and formatter process a state directory names, by identity."""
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
            for key in ("runtime", "formatter"):
                if value.get(key, {}).get("kind") == "running":
                    records.append(value[key]["process"])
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
