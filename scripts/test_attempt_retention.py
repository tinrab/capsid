#!/usr/bin/env python3
"""Prove bounded attempt storage, collection recovery, and low-space admission."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import traceback
import uuid
from contextlib import closing
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
CAPACITY = 16
PROGRAM = """n=0; if [ -e /tmp/count ]; then n=$(cat /tmp/count); fi
n=$((n+1)); echo "$n" > /tmp/count
/bin/busybox head -c 70000 /dev/zero
echo "attempt-$n-end"
if [ "$n" -eq 1 ] || [ "$n" -ge 24 ]; then
    while [ ! -e /tmp/exit ]; do sleep 1; done
fi
exit 17
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--faults", action="store_true")
    parser.add_argument(
        "--metadata-pressure",
        action="store_true",
        help="requires a private mount namespace with permission to mount tmpfs",
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-retention-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, args.diagnostic_unjailed)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    identities, checks, samples = {}, [], []
    mounted, clean = False, False
    pressure = root / "metadata-test"
    filler = pressure / "filler"
    report = {
        "result": "failed",
        "checks": checks,
        "samples": samples,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "faults_injected": args.faults,
        "backoff_accelerated": args.faults,
        "metadata_pressure_exercised": args.metadata_pressure,
        "prepared": json.loads(args.prepared.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def api(method, path, body=None, expected=200):
        connection = UnixHTTP(session.socket_path)
        try:
            headers = {"Content-Type": "application/json"} if body is not None else {}
            connection.request(
                method, path, None if body is None else json.dumps(body), headers
            )
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status == expected, (path, response.status, value)
            return value
        finally:
            connection.close()

    def remember():
        for path in (root / "attempts").glob("*/status.json"):
            try:
                snapshot = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = [snapshot["supervisor"]]
            if snapshot["vmm"]["kind"] == "running":
                records.append(snapshot["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def state():
        remember()
        return session.inspect("churn")

    def record_snapshot():
        value = state()
        with closing(
            sqlite3.connect(f"file:{root / 'controller.db'}?mode=ro", uri=True)
        ) as db:
            count = db.execute(
                "SELECT COUNT(*) FROM attempt_history WHERE instance=?", (value["id"],)
            ).fetchone()[0]
            automatic = db.execute(
                "SELECT COUNT(*) FROM operations WHERE json_extract(record,'$.source')='restart'"
            ).fetchone()[0]
            pages = db.execute("PRAGMA page_count").fetchone()[0]
        with closing(
            sqlite3.connect(f"file:{root / 'worker.db'}?mode=ro", uri=True)
        ) as db:
            worker = db.execute(
                "SELECT COUNT(*) FROM attempts WHERE json_extract(record,'$.instance')=?",
                (value["id"],),
            ).fetchone()[0]
        sample = {
            "history": count,
            "automatic_operations": automatic,
            "worker_records": worker,
            "attempt_directories": len(list((root / "attempts").iterdir())),
            "disk_owner_receipts": len(
                list((root / "disk-leases/owners").glob("*.json"))
            ),
            "database_pages": pages,
            "pruned": value.get("pruned_attempts", 0),
        }
        samples.append(sample)
        assert count <= CAPACITY and worker <= CAPACITY + 1, sample
        assert sample["attempt_directories"] <= CAPACITY + 1, sample
        assert sample["disk_owner_receipts"] <= CAPACITY + 1, sample
        assert automatic <= 2 * (CAPACITY + 1), sample
        return value

    def restored_database():
        # Retain a normal-filesystem database even if a failing namespace exits.
        if not (root / "controller.db").is_symlink():
            return
        target = root / "controller-restored.db"
        with (
            closing(sqlite3.connect(pressure / "controller.db")) as source,
            closing(sqlite3.connect(target)) as destination,
        ):
            source.backup(destination)
        os.replace(target, root / "controller.db")

    try:
        session.start()
        health = api("GET", "/v1/health")
        assert health["attempt_retention_version"] == 1
        assert health["historical_attempt_capacity"] == CAPACITY
        if args.faults:
            (faults / "restart_fast_backoff").touch()
            (faults / "history_collecting").touch()
        session.command(
            "run",
            "-d",
            "--name",
            "churn",
            "--restart",
            "on-failure" if args.faults else "never",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--prepared",
            args.prepared,
            "--",
            "/bin/sh",
            "-c",
            PROGRAM,
        )
        first = state()
        assert first["observed"]["kind"] == "running"
        stop_id, start_id = str(uuid.uuid4()), str(uuid.uuid4())
        session.command("stop", "churn", "--request-id", stop_id)
        stop = api("POST", f"/v1/instances/{first['id']}/stop", {"request_id": stop_id})
        start = json.loads(
            session.command("start", "churn", "--request-id", start_id, "--json")
        )
        internal = None
        if args.faults:

            def early_policy_operation():
                value = state()
                if value.get("restart", {}).get("restarts", 0) >= 2:
                    return api("GET", f"/v1/operations/{value['operation']}")
                return None

            internal = session.wait(early_policy_operation, timeout=40)
            previous = None
            for index, name in enumerate(
                ("history_collecting", "history_files_removed", "history_committed")
            ):
                reached = faults / f"{name}.reached"
                session.wait(reached.exists, timeout=180)
                marker = json.loads(reached.read_bytes())
                collected = marker["attempt"]
                assert previous is None or previous == collected
                previous = collected
                remember()
                session.crash_daemon()
                (faults / name).unlink()
                if index == 0:
                    # Withhold a real old attempt's cleanup proof while all
                    # its processes are already dead. No new attempt may escape
                    # the bound, and unrelated lifecycle commands must progress.
                    with closing(sqlite3.connect(root / "worker.db")) as db:
                        old_record = json.loads(
                            db.execute(
                                "SELECT record FROM attempts WHERE id=?", (collected,)
                            ).fetchone()[0]
                        )
                        withheld = dict(old_record, cleanup="pending")
                        db.execute(
                            "UPDATE attempts SET record=? WHERE id=?",
                            (json.dumps(withheld), collected),
                        )
                        db.commit()
                    session.start()

                    def waiting_for_history():
                        value = state()
                        if (
                            value.get("restart", {})
                            .get("phase", {})
                            .get("waiting", {})
                            .get("kind")
                            == "history"
                        ):
                            return value
                        return None

                    waiting = session.wait(waiting_for_history, timeout=30)
                    record_snapshot()
                    assert (
                        session.command(
                            "run",
                            "--rm",
                            "--name",
                            "positive",
                            "--memory-mib",
                            128,
                            "--writable-mib",
                            32,
                            "--prepared",
                            args.prepared,
                            "--",
                            "/bin/sh",
                            "-c",
                            "echo progress",
                        )
                        == "progress\n"
                    )
                    assert state()["attempt"] == waiting["attempt"]
                    session.command("stop", "churn")
                    assert state()["restart"]["phase"]["kind"] == "suspended"
                    session.crash_daemon()
                    with closing(sqlite3.connect(root / "worker.db")) as db:
                        db.execute(
                            "UPDATE attempts SET record=? WHERE id=?",
                            (json.dumps(old_record), collected),
                        )
                        db.commit()
                    checked(
                        "withheld_termination_proof_bounds_restart_growth_while_stop_and_unrelated_work_progress"
                    )
                if index < 2:
                    (
                        faults
                        / (
                            "history_files_removed"
                            if index == 0
                            else "history_committed"
                        )
                    ).touch()
                session.start()
                checked(f"controller_loss_at_{name}_resumes_one_collection")

            session.command("start", "churn")

            def holding_after_churn():
                value = state()
                if (
                    value["observed"]["kind"] != "running"
                    or value.get("pruned_attempts", 0) < 8
                ):
                    return None
                output = session.command("exec", "churn", "--", "cat", "/tmp/count")
                return value if output.strip() == "24" else None

            session.wait(holding_after_churn, timeout=180)
        else:
            for _ in range(2, 24):
                session.wait(
                    lambda: state()["observed"]["kind"] == "stopped", timeout=20
                )
                session.command("start", "churn")
                record_snapshot()
            assert (
                session.command("exec", "churn", "--", "cat", "/tmp/count").strip()
                == "24"
            )
        current = session.wait(
            lambda: (
                record_snapshot() if state().get("pruned_attempts", 0) >= 8 else None
            )
        )
        checked(
            "repeated_real_attempts_bound_history_worker_journal_directories_and_disk_owner_receipts"
        )
        expired = api(
            "GET",
            f"/v1/instances/{current['id']}/attempts/{first['attempt']}",
            expected=404,
        )
        assert "not retained" in expired["error"]
        api(
            "GET",
            f"/v1/instances/{current['id']}/logs?attempt={first['attempt']}",
            expected=404,
        )
        history = json.loads(session.command("attempts", "churn", "--json"))
        assert len(history) <= CAPACITY + 1 and history[-1]["id"] == current["attempt"]
        assert all(
            value["observed"]["outcome"]["value"] == 17 for value in history[:-1]
        )
        for value in history[-3:-1]:
            result = session.execute("logs", "churn", "--attempt", value["id"])
            assert len(result.stdout.encode()) <= 65536
            assert result.stdout.endswith("-end\n") and "truncated" in result.stderr
        checked(
            "expired_attempts_return_not_retained_and_recent_failure_logs_keep_bounded_tails"
        )
        assert (
            api("POST", f"/v1/instances/{current['id']}/stop", {"request_id": stop_id})
            == stop
        )
        replay = json.loads(
            session.command("start", "churn", "--request-id", start_id, "--json")
        )
        assert replay["id"] == start["id"] and replay["attempt"] == start["attempt"]
        assert (
            state()["attempt"] == current["attempt"] and state()["desired"] == "running"
        )
        if internal is not None:
            api("GET", f"/v1/operations/{internal['id']}", expected=404)
            for action in ("start", "stop"):
                error = api(
                    "POST",
                    f"/v1/instances/{current['id']}/{action}",
                    {"request_id": internal["request"]},
                    expected=409,
                )
                assert "automatic restart" in error["error"]
        checked(
            "operator_receipts_survive_attempt_collection_and_expired_internal_ids_cannot_become_mutations"
        )
        session.crash_daemon()
        session.start()
        assert state()["attempt"] == current["attempt"]
        assert state()["pruned_attempts"] == current["pruned_attempts"]
        record_snapshot()
        checked(
            "controller_recovery_preserves_current_vm_disk_counter_and_collection_count"
        )

        if args.metadata_pressure:
            pressure.mkdir(mode=0o700)
            subprocess.run(
                ["mount", "-t", "tmpfs", "-o", "size=64m,mode=0700", "tmpfs", pressure],
                check=True,
            )
            mounted = True
            session.stop_daemon()
            # All readers are closed. SQLite's canonical symlink target keeps
            # its database and WAL on the constrained filesystem.
            with (
                closing(sqlite3.connect(root / "controller.db")) as source,
                closing(sqlite3.connect(pressure / "controller.db")) as destination,
            ):
                source.backup(destination)
            os.replace(root / "controller.db", root / "controller-before-pressure.db")
            (root / "controller.db").symlink_to(pressure / "controller.db")
            session.start()
            assert (pressure / "controller.db-wal").exists()
            with filler.open("wb") as output:
                space = os.statvfs(pressure)
                os.posix_fallocate(
                    output.fileno(),
                    0,
                    space.f_bavail * space.f_frsize - 4 * 1024 * 1024,
                )
                os.fsync(output.fileno())
            report["metadata_available_bytes"] = (
                os.statvfs(pressure).f_bavail * os.statvfs(pressure).f_frsize
            )
            before = state()
            if args.faults:
                session.command("exec", "churn", "--", "touch", "/tmp/exit")

                def waiting_for_metadata():
                    value = state()
                    waiting = (
                        value.get("restart", {}).get("phase", {}).get("waiting", {})
                    )
                    if waiting.get(
                        "kind"
                    ) == "capacity" and "metadata disk headroom" in waiting.get(
                        "reason", ""
                    ):
                        return value
                    return None

                waiting = session.wait(waiting_for_metadata, timeout=30)
                plan = waiting["restart"]["phase"]["plan"]
                session.crash_daemon()
                session.start()
                recovered = session.wait(waiting_for_metadata, timeout=10)
                assert recovered["attempt"] == before["attempt"]
                assert recovered["restart"]["phase"]["plan"] == plan
                record_snapshot()
                checked(
                    "real_metadata_pressure_persists_one_automatic_retry_plan_without_allocating_attempts"
                )
            session.command("stop", "churn")
            stopped = state()
            error = api(
                "POST",
                f"/v1/instances/{current['id']}/start",
                {"request_id": str(uuid.uuid4())},
                expected=503,
            )
            assert "metadata disk headroom" in error["error"]
            assert state()["attempt"] == stopped["attempt"] == before["attempt"]
            # The original receipt still works even though allocating a new
            # attempt is refused, and explicit removal can free owned resources.
            replay = api(
                "POST", f"/v1/instances/{current['id']}/start", {"request_id": start_id}
            )
            assert replay["id"] == start["id"]
            session.command("rm", "churn")
            checked(
                "real_metadata_filesystem_pressure_rejects_new_start_but_preserves_replay_stop_and_removal"
            )
            filler.unlink()
            session.stop_daemon()
            restored_database()
            subprocess.run(["umount", pressure], check=True)
            mounted = False
        else:
            session.command("stop", "churn")
            session.command("rm", "churn")
        assert not list((root / "attempts").iterdir())
        assert not list((root / "disk-leases/owners").glob("*.json"))
        deadline = time.monotonic() + 10
        while any(process(record) for record in identities.values()):
            if time.monotonic() >= deadline:
                raise TimeoutError("owned processes did not terminate")
            time.sleep(0.05)
        checked(
            "explicit_removal_collects_retained_attempt_files_and_disk_owner_receipts_after_actual_process_death"
        )
        clean = True
    except Exception:  # noqa: BLE001 - preserve failed runtime evidence.
        report["error"] = traceback.format_exc()
        traceback.print_exc()
    finally:
        filler.unlink(missing_ok=True)
        for flag in faults.iterdir():
            if not flag.name.endswith(".reached"):
                flag.unlink()
        try:
            if (
                not clean
                and session.daemon is not None
                and session.daemon.poll() is not None
            ):
                session.start()
            if session.daemon is not None and session.daemon.poll() is None:
                remember()
                for value in json.loads(session.command("ps", "--json")):
                    session.command("stop", value["id"])
                    session.command("rm", value["id"])
        except Exception:  # noqa: BLE001 - no deletion when runtime cleanup is unproven.
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
            if mounted:
                try:
                    restored_database()
                    subprocess.run(["umount", pressure], check=True)
                except Exception:  # noqa: BLE001 - keep cleanup errors in the report.
                    clean = False
                    report["cleanup_error"] = traceback.format_exc()
                    traceback.print_exc()
        if any(process(record) for record in identities.values()):
            clean = False
        report["processes"] = list(identities.values())
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"State retained at {root}", file=sys.stderr)
    print(
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} attempt retention checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
