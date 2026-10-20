#!/usr/bin/env python3
"""Restore controller metadata while a real microVM survives, preserving authority."""

import argparse
import fcntl
import json
import os
import shutil
import sqlite3
import traceback
import uuid
from contextlib import closing
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


def database_copy(source, destination):
    with (
        closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as reader,
        closing(sqlite3.connect(destination)) as writer,
    ):
        reader.backup(writer)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path, help="override the packaged executable")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-authority-", default_dir="/var/tmp"))
    state, node, saved = root / "state", root / "node", root / "old-controller.db"
    state.mkdir(mode=0o700)
    unpack(args.archive.resolve(), node)
    os.environ["PATH"] = str(node / "bin") + os.pathsep + os.environ["PATH"]
    os.environ["CELL_CONFIG_DIR"] = str(root / "client-config")
    session = CliSession(
        args.cell.resolve() if args.cell else node / "bin/cell",
        state,
        args.report_dir,
        True,
        node / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(session)
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "cell_sha256": digest(session.cell),
        "archive_sha256": digest(args.archive),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "scope": "same-host controller-only recovery with surviving real microVM",
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    checks = report["checks"]

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def restore_old():
        assert session.daemon.poll() is not None
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            database_copy(saved, state / "controller.db")

    def running():
        return session.wait(
            lambda: (
                value
                if (value := session.inspect("authority"))["observed"]["kind"]
                == "running"
                else None
            ),
            timeout=30,
        )

    try:
        session.start()
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        database_copy(state / "controller.db", saved)
        request = str(uuid.uuid4())
        launch = (
            "run",
            "-d",
            "--name",
            "authority",
            "--request-id",
            request,
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "sleep",
            3600,
        )
        session.command(*launch)
        first = running()
        session.command(
            "exec",
            "authority",
            "--",
            "/bin/sh",
            "-c",
            "echo retained > /tmp/authority-data; /bin/busybox sync",
        )
        snapshot = json.loads(
            (state / "attempts" / first["attempt"] / "status.json").read_bytes()
        )
        identities = [snapshot["supervisor"], snapshot["vmm"]["process"]]
        report["original_instance"] = first
        report["original_execution"] = identities
        session.crash_daemon()
        assert all(process(identity) for identity in identities)
        restore_old()
        session.start()
        restored = running()
        assert (restored["id"], restored["attempt"]) == (first["id"], first["attempt"])
        assert all(process(identity) for identity in identities)
        assert (
            session.command(
                "exec", "authority", "--", "/bin/cat", "/tmp/authority-data"
            )
            == "retained\n"
        )
        checked("old_controller_replayed_without_replacing_the_live_vm_or_guest_data")
        session.command(*launch)
        assert session.inspect("authority")["attempt"] == first["attempt"]
        checked("lost_creation_receipt_replays_the_original_instance_and_attempt")

        session.stop_daemon()
        authority = state / "controller.db.authority"
        authority.rename(root / "held-authority")
        try:
            session.start()
        except RuntimeError:
            assert "journal is missing" in session.daemon_logs[-1].read_text()
        else:
            raise AssertionError("node started without its accepted history")
        assert all(process(identity) for identity in identities)
        (root / "held-authority").rename(authority)
        session.start()
        assert running()["attempt"] == first["attempt"]
        checked("missing_journal_refuses_startup_and_preserves_the_surviving_vm")

        stop = str(uuid.uuid4())
        session.command("stop", "authority", "--request-id", stop)
        session.wait(
            lambda: not any(process(identity) for identity in identities), timeout=30
        )
        session.stop_daemon()
        restore_old()
        session.start()
        stopped = session.inspect("authority")
        assert (
            stopped["desired"] == "stopped" and stopped["attempt"] == first["attempt"]
        )
        assert stopped["observed"]["kind"] == "stopped"
        session.command("stop", "authority", "--request-id", stop)
        checked("later_stop_and_its_receipt_dominate_an_older_restored_controller")

        start = str(uuid.uuid4())
        session.command("start", "authority", "--request-id", start)
        second = running()
        assert second["attempt"] != first["attempt"]
        session.stop_daemon()
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for suffix in ("", "-wal", "-shm"):
                (state / f"controller.db{suffix}").unlink(missing_ok=True)
        session.start()
        assert running()["attempt"] == second["attempt"]
        session.command("start", "authority", "--request-id", start)
        assert running()["attempt"] == second["attempt"]
        assert (
            session.command(
                "exec", "authority", "--", "/bin/cat", "/tmp/authority-data"
            )
            == "retained\n"
        )
        checked(
            "missing_controller_rebuilt_with_the_original_start_receipt_and_live_attempt"
        )

        session.stop_daemon()
        valid_authority = root / "valid-authority.db"
        database_copy(authority, valid_authority)
        with closing(sqlite3.connect(state / "controller.db")) as connection:
            connection.executescript(
                "PRAGMA user_version=24; DROP INDEX instances_current_attempt;"
            )
        with closing(sqlite3.connect(authority)) as connection:
            connection.execute("UPDATE snapshot SET content=X'00' WHERE id=1")
            connection.commit()
        try:
            try:
                session.start()
            except RuntimeError:
                assert (
                    "checkpoint checksum mismatch"
                    in session.daemon_logs[-1].read_text()
                )
            else:
                raise AssertionError("node started with a damaged authority checkpoint")
            with closing(sqlite3.connect(state / "controller.db")) as connection:
                assert connection.execute("PRAGMA user_version").fetchone()[0] == 24
                assert not connection.execute(
                    "SELECT 1 FROM sqlite_schema WHERE name='instances_current_attempt'"
                ).fetchall()
            current = json.loads(
                (state / "attempts" / second["attempt"] / "status.json").read_bytes()
            )
            assert process(current["supervisor"])
            assert process(current["vmm"]["process"])
            checked(
                "invalid_authority_refused_before_schema_migration_while_the_vm_survives"
            )
        finally:
            # Restore accepted history even when testing an executable with the
            # ordering bug, so the outer cleanup can terminate its owned VM.
            session.stop_daemon()
            database_copy(valid_authority, authority)
            session.start()
        assert running()["attempt"] == second["attempt"]
        assert (
            session.command(
                "exec", "authority", "--", "/bin/cat", "/tmp/authority-data"
            )
            == "retained\n"
        )
        checked(
            "restored_authority_replays_before_schema_work_and_preserves_the_attempt_and_data"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure evidence and clean owned processes
        report["error"] = traceback.format_exc()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                session.command("stop", "authority")
                session.command("rm", "authority")
                session.command("image", "prune")
        except Exception:  # noqa: BLE001 - retain failure evidence and clean owned processes
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        report["processes"] = observer.stop()
        alive = [identity for identity in report["processes"] if process(identity)]
        report["remaining_processes"] = alive
        if alive:
            report["result"] = "failed"
        if report["result"] == "pass":
            shutil.rmtree(root)
            checked("all_observed_process_identities_ended_before_test_state_removal")
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "owned process remains")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
