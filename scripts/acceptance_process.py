"""Process identity and read-only state inspection shared by acceptance drivers."""

import json
import os
import sqlite3
from pathlib import Path


def process(identity):
    try:
        stat = (
            Path(f"/proc/{identity['pid']}/stat").read_text().rsplit(")", 1)[1].split()
        )
        return stat[0] not in ("Z", "X") and int(stat[19]) == identity["start_ticks"]
    except (FileNotFoundError, ProcessLookupError):
        return False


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
    """Sample this live process's CPU, memory, threads, and descriptors."""
    root = Path(f"/proc/{pid}")
    fields = (root / "stat").read_text().rsplit(")", 1)[1].split()
    status = dict(
        line.split(":", 1) for line in (root / "status").read_text().splitlines()
    )
    return {
        "pid": pid,
        "start_ticks": int(fields[19]),
        "cpu_seconds": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
        "rss_kib": int(status["VmRSS"].split()[0]),
        "peak_rss_kib": int(status["VmHWM"].split()[0]),
        "threads": int(status["Threads"]),
        "descriptors": len(list((root / "fd").iterdir())),
    }
