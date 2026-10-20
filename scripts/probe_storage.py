#!/usr/bin/env python3
"""Probe a private storage directory without filling or repairing its filesystem."""

import argparse
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import closing
from pathlib import Path


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    selected = args.root.resolve(strict=True)
    if not selected.is_dir():
        parser.error("root must be an existing directory")
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {
        "result": "failed",
        "scope": "bounded filesystem operations; no physical durability qualification",
        "selected_root": str(selected),
        "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "host_kernel": os.uname().release,
        "checks": [],
    }
    work = None

    def checked(name, started):
        report["checks"].append({"name": name, "seconds": time.monotonic() - started})
        print("PASS:", name, flush=True)

    try:
        usage = shutil.disk_usage(selected)
        report["initial_free_bytes"] = usage.free
        if usage.free < 512 * 1024 * 1024:
            raise RuntimeError("probe requires 512 MiB of available headroom")
        work = Path(tempfile.mkdtemp(prefix="cell-sp-", dir=selected))
        report["work"] = str(work)
        started = time.monotonic()
        block = os.urandom(1024 * 1024)
        payload = work / "allocated"
        with payload.open("xb") as stream:
            os.posix_fallocate(stream.fileno(), 0, 32 * len(block))
            for _ in range(32):
                stream.write(block)
            stream.flush()
            os.fsync(stream.fileno())
        with payload.open("rb") as stream:
            observed = hashlib.file_digest(stream, "sha256").hexdigest()
        assert observed == hashlib.sha256(block * 32).hexdigest()
        report["allocated_bytes"] = payload.stat().st_blocks * 512
        checked("allocate_write_sync_and_reopen_32_mib", started)

        started = time.monotonic()
        published = work / "published"
        for generation in range(100):
            stage = work / "stage"
            content = f"generation={generation}\n".encode()
            with stage.open("xb") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(stage, published)
            sync_directory(work)
            assert published.read_bytes() == content
        os.link(published, work / "linked")
        assert (work / "linked").stat().st_ino == published.stat().st_ino
        sync_directory(work)
        checked("100_synced_atomic_replacements_and_hard_link_publication", started)

        started = time.monotonic()
        lock = work / "lock"
        child = """import fcntl, sys
with open(sys.argv[1], 'rb') as stream:
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        blocked = False
    except BlockingIOError:
        blocked = True
    assert blocked == (sys.argv[2] == 'blocked')
"""
        with lock.open("xb") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            subprocess.run(
                [sys.executable, "-c", child, str(lock), "blocked"],
                timeout=10,
                check=True,
            )
        subprocess.run(
            [sys.executable, "-c", child, str(lock), "available"],
            timeout=10,
            check=True,
        )
        checked("exclusive_lock_blocks_another_process_and_releases_on_close", started)

        started = time.monotonic()
        database = work / "state.db"
        with closing(sqlite3.connect(database)) as connection:
            assert connection.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute(
                "CREATE TABLE state (id INTEGER PRIMARY KEY, value TEXT)"
            )
            for generation in range(100):
                connection.execute(
                    "INSERT INTO state VALUES (?, ?)", (generation, "committed")
                )
                connection.commit()
        with closing(sqlite3.connect(database)) as connection:
            assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert connection.execute("SELECT COUNT(*) FROM state").fetchone() == (100,)
        checked("100_sqlite_full_sync_wal_commits_and_reopen_integrity", started)
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain the failing probe and its diagnostic
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        if work is not None and report["result"] == "pass":
            try:
                shutil.rmtree(work)
                sync_directory(selected)
                report["work_removed"] = True
            except OSError:
                report["result"] = "failed"
                report["cleanup_error"] = traceback.format_exc()
        elif work is not None:
            report["retained_work"] = str(work)
        report["final_free_bytes"] = shutil.disk_usage(selected).free
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
