#!/usr/bin/env python3
"""Prove committed SQLite data survives instance replacement and VMM loss."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
PYTHON = "docker.io/library/python@sha256:2d9aefe2fef018a7eb2c13064c89c71929800fd2e5dccdbf52ea5da5bb8d929a"
APPLICATION = """
import sqlite3, time
db = sqlite3.connect('/data/database.db')
assert db.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
db.execute('PRAGMA synchronous=FULL')
db.execute('CREATE TABLE IF NOT EXISTS records (label TEXT PRIMARY KEY, payload BLOB)')
db.commit()
print('database-ready', flush=True)
time.sleep(3600)
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--lease-probe", type=Path, default=REPO / "target/debug/examples/disk_lease"
    )
    parser.add_argument("--reference", default=PYTHON)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if "@sha256:" not in args.reference:
        parser.error("select the Python image by immutable SHA-256 digest")
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-db-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.lease_probe, probe)
    probe.chmod(0o700)
    checks, identities, records = [], [], []
    clean = False
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(probe),
        "reference": args.reference,
        "host_kernel": os.uname().release,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def snapshot(name):
        instance = session.inspect(name)
        status = json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )
        identities.extend([status["supervisor"], status["vmm"]["process"]])
        return instance, status

    def ready(name):
        session.wait(
            lambda: "database-ready\n" in session.command("logs", name), timeout=20
        )

    def run(name, *options):
        argv = [
            str(session.cell),
            "--socket",
            str(session.socket_path),
            "run",
            "-d",
            "--name",
            name,
            "--memory-mib",
            "256",
            "--writable-mib",
            "64",
            "--egress",
            "none",
            "--mount",
            "volume=database,target=/data",
            "--entrypoint",
            "python3",
            *options,
            args.reference,
            "--",
            "-u",
            "-c",
            APPLICATION,
        ]
        started = time.monotonic()
        result = subprocess.run(
            argv, check=False, capture_output=True, text=True, timeout=300
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        ready(name)
        report.setdefault("run_seconds", {})[name] = time.monotonic() - started
        return snapshot(name)

    def python(name, program):
        return session.command("exec", name, "--", "python3", "-c", program)

    def insert(name, label):
        program = f"""
import sqlite3
db = sqlite3.connect('/data/database.db')
db.execute('PRAGMA synchronous=FULL')
db.execute('INSERT INTO records VALUES (?, ?)', ({label!r}, {label!r}.encode() * 4096))
db.commit()
print('committed')
"""
        assert python(name, program) == "committed\n"
        records.append([label, hashlib.sha256(label.encode() * 4096).hexdigest()])

    def verify(name):
        program = """
import hashlib, json, sqlite3
db = sqlite3.connect('/data/database.db')
assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
print(json.dumps([[label, hashlib.sha256(payload).hexdigest()] for label, payload in db.execute('SELECT label, payload FROM records ORDER BY rowid')]))
"""
        assert json.loads(python(name, program)) == records

    def kill(identity):
        subprocess.run(
            [str(probe), "kill", str(identity["pid"]), str(identity["start_ticks"])],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        session.wait(lambda: not process(identity))

    try:
        session.start()
        volume = json.loads(
            session.command("volume", "create", "database", "--size", "64MiB", "--json")
        )
        report["volume"] = volume
        first, _ = run("database-first")
        report["first_instance"] = first
        insert("database-first", "initial-transaction")
        verify("database-first")
        checked(
            "sqlite_full_synchronous_wal_transactions_and_integrity_check_in_real_microvm"
        )

        session.command("stop", "database-first")
        session.command("start", "database-first")
        ready("database-first")
        restarted, _ = snapshot("database-first")
        assert (
            restarted["id"] == first["id"] and restarted["attempt"] != first["attempt"]
        )
        verify("database-first")
        insert("database-first", "after-stop-start")
        checked(
            "committed_database_records_survive_stop_start_with_same_instance_and_volume"
        )

        session.command("stop", "database-first")
        session.command("rm", "database-first")
        assert (
            json.loads(session.command("volume", "inspect", "database"))["instances"]
            == []
        )
        replacement, status = run("database-replacement", "--pull", "never")
        assert replacement["id"] != first["id"]
        verify("database-replacement")
        insert("database-replacement", "after-instance-replacement")
        checked(
            "removing_instance_preserves_named_volume_and_all_database_records_for_replacement"
        )

        session.crash_daemon()
        assert process(status["vmm"]["process"])
        session.start()
        assert (
            session.inspect("database-replacement")["attempt"] == replacement["attempt"]
        )
        verify("database-replacement")
        checked("controller_restart_preserves_running_database_and_its_committed_data")

        # Keep the application's SQLite connection open, leaving committed WAL
        # records to recover after abrupt VMM loss rather than a clean shutdown.
        insert("database-replacement", "before-vmm-loss")
        assert (
            int(
                python(
                    "database-replacement",
                    "import os; print(os.stat('/data/database.db-wal').st_size)",
                )
            )
            > 0
        )
        kill(status["supervisor"])
        assert process(status["vmm"]["process"]), (
            "the orphaned VMM must remain alive for the fencing test"
        )
        session.crash_daemon()
        session.start()
        verify("database-replacement")
        kill(status["vmm"]["process"])
        session.command("stop", "database-replacement")
        session.command("rm", "database-replacement")
        recovered, _ = run("database-recovered", "--pull", "never")
        report["recovered_instance"] = recovered
        verify("database-recovered")
        insert("database-recovered", "after-wal-recovery")
        verify("database-recovered")
        checked(
            "committed_wal_recovers_after_supervisor_and_vmm_loss_without_host_filesystem_mounts"
        )

        session.command("stop", "database-recovered")
        session.command("rm", "database-recovered")
        session.command("volume", "rm", "database")
        assert not (root / "volumes" / volume["id"]).exists()
        assert all(not process(identity) for identity in identities)
        checked(
            "explicit_unreferenced_volume_deletion_collects_data_after_confirmed_vm_termination"
        )
        report["records"] = records
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
                for volume in json.loads(session.command("volume", "ls", "--json")):
                    session.command("volume", "rm", volume["id"])
        except Exception:  # noqa: BLE001 - retain evidence after any cleanup failure.
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
        if any(process(identity) for identity in identities):
            clean = False
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm VM termination before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} database persistence checks through real KVM")
    return 0 if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report failed acceptance runs.
        traceback.print_exc()
        sys.exit(1)
