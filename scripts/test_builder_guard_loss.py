#!/usr/bin/env python3
"""Distinguish worker loss from loss of the preparation lifetime authority."""

import argparse
import json
import shutil
import sqlite3
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument(
        "--older",
        type=Path,
        help="also check a genuine controller that cannot open the current schema",
    )
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-gl-", default_dir="/var/tmp"))
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    checks, evidence, clients = [], {}, []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "older_sha256": digest(args.older) if args.older else None,
        "legacy_controller_guard_exercised": args.older is not None,
        "skipped_checks": [] if args.older else ["older_controller_compatibility"],
        "probe_sha256": digest(args.probe),
        "assets_sha256": digest(args.assets),
        "archive_sha256": digest(args.archive),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
    }
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
    ]:
        (args.report_dir / name).write_bytes(source.read_bytes())

    def checked(label):
        checks.append(label)
        print("PASS:", label, flush=True)

    def image(name):
        return json.loads(session.command("image", "inspect", name))["preparation"]

    def record(job, name):
        return json.loads((root / "preparations" / job["id"] / name).read_bytes())

    def kill(identity):
        subprocess.run(
            [
                str(args.probe),
                "kill",
                str(identity["pid"]),
                str(identity["start_ticks"]),
            ],
            capture_output=True,
            timeout=5,
            check=True,
        )

    def begin(name, checkpoint):
        flag = faults / checkpoint
        flag.touch(mode=0o600)
        flag.with_suffix(".reached").unlink(missing_ok=True)
        request = str(uuid.uuid4())
        with (
            (args.report_dir / (name + ".stdout")).open("wb") as stdout,
            (args.report_dir / (name + ".stderr")).open("wb") as stderr,
        ):
            client = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(args.archive),
                    "--name",
                    name,
                    "--request-id",
                    request,
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        clients.append(client)
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
        job = image(name)
        before, guard = record(job, "status.json"), record(job, "guard.json")
        evidence[name] = {
            "original": job,
            "before": before,
            "guard_before": guard,
            "request": request,
        }
        return job, before, guard, flag, request

    try:
        session.start()
        if args.older is not None:
            session.stop_daemon()
            with sqlite3.connect(root / "controller.db") as connection:
                schema = connection.execute("PRAGMA user_version").fetchone()[0]
            older = subprocess.run(
                [
                    str(args.older),
                    "--socket",
                    str(root / "older.sock"),
                    "daemon",
                    "--state-dir",
                    str(root),
                    "--diagnostic-unjailed",
                    "--guest-assets",
                    str(args.assets),
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            evidence["older_controller"] = {
                "code": older.returncode,
                "stdout": older.stdout,
                "stderr": older.stderr,
            }
            assert (
                older.returncode != 0
                and f"unsupported database schema {schema}" in older.stderr
            ), evidence
            assert not (root / "older.sock").exists()
            session.start()
            checked("actual_older_controller_refuses_current_schema_before_binding_api")
        boundaries = (
            "builder_preparation",
            "builder_formatter_authorized",
            "builder_formatter_spawned",
            "builder_formatter_recorded",
            "builder_formatter_reaped",
            "builder_resolved",
            "builder_publication",
            "builder_cached",
            "builder_ready",
        )
        for index, checkpoint in enumerate(boundaries):
            name = f"worker-loss-{index}"
            original, before, guard, flag, request = begin(name, checkpoint)
            evidence[name]["checkpoint"] = checkpoint
            kill(before["supervisor"])
            flag.unlink()
            expected = "ready" if checkpoint == "builder_ready" else "failed"
            completed = session.wait(
                lambda name=name, expected=expected: (
                    job
                    if (job := image(name))["state"]["kind"] == expected
                    and job["cleanup"] == "resources_removed"
                    else None
                ),
                timeout=40,
            )
            if expected == "failed":
                assert completed["state"]["category"] == "interrupted", completed
            assert not process(guard["owner"]) and not process(before["supervisor"])
            if before["vmm"]["kind"] == "running":
                assert not process(before["vmm"]["process"])
            terminal = record(original, "guard.json")
            assert terminal["outcome"]["kind"] == "worker_finished", terminal
            evidence[name].update(completed=completed, terminal_guard=terminal)
            checked(
                f"living_guard_reaps_the_worker_tree_and_confirms_cleanup_at_{checkpoint}"
            )
            replay = session.execute(
                "image",
                "import",
                args.archive,
                "--name",
                name,
                "--request-id",
                request,
                expected=0 if expected == "ready" else 1,
            )
            if expected == "failed":
                assert "[interrupted]" in replay.stderr, replay.stderr
            else:
                assert (
                    session.command(
                        "run",
                        "--name",
                        "committed",
                        "--memory-mib",
                        128,
                        "--writable-mib",
                        32,
                        name,
                    )
                    == "works\n"
                )
                session.command("rm", "committed")
            current = image(name)
            assert (current["id"], current["attempt"], current["state"]) == (
                completed["id"],
                completed["attempt"],
                completed["state"],
            )
            assert clients[-1].wait(timeout=10) == (0 if expected == "ready" else 1)
            checked(f"replaying_{checkpoint}_preserves_the_original_result_and_attempt")
            session.command("image", "prune", "--all", "--json")
            assert not list((root / "images").iterdir())
        original, before, guard, flag, request = begin("guard-loss", "builder_ready")
        assert (
            before["state"]["kind"] == "ready" and before["vmm"]["kind"] == "exited"
        ), before
        assert image("guard-loss")["state"]["kind"] == "preparing"
        session.crash_daemon()
        kill(guard["owner"])
        flag.unlink()
        session.start()
        session.wait(lambda: not process(before["supervisor"]))
        unknown = session.wait(
            lambda: (
                job
                if (job := image("guard-loss"))["state"]["kind"] == "unknown"
                else None
            )
        )
        assert unknown["cleanup"] not in (
            "termination_confirmed",
            "resources_removed",
        ), unknown
        assert record(original, "guard.json")["outcome"] is None
        evidence["guard-loss"]["unknown"] = unknown
        checked(
            "guard_loss_kills_worker_but_never_certifies_ready_or_descendant_termination"
        )
        directory = root / "preparations" / original["id"]
        prepared = root / "images" / before["state"]["image"]["id"] / "prepared.json"
        checksum = digest(prepared)
        session.command("image", "prune", "--all", "--json")
        assert digest(prepared) == checksum and (directory / "vm").exists()
        session.crash_daemon()
        session.start()
        assert image("guard-loss")["state"]["kind"] == "unknown"
        assert image("guard-loss")["cleanup"] == unknown["cleanup"]
        assert record(original, "guard.json")["worker"] == guard["worker"]
        checked(
            "restart_and_pruning_preserve_uncertain_process_receipts_staging_and_committed_image"
        )
        replay = session.execute(
            "image",
            "import",
            args.archive,
            "--name",
            "guard-loss",
            "--request-id",
            request,
            expected=1,
        )
        assert "preparation lifetime guard disappeared" in replay.stderr, replay.stderr
        assert image("guard-loss")["id"] == original["id"]
        checked("guard_loss_replay_returns_unknown_without_automatic_relaunch")
        report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - retain the failed qualification
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        for flag in faults.iterdir():
            if flag.suffix != ".reached":
                flag.unlink()
        for client in clients:
            if client.poll() is None:
                client.kill()
            client.wait(timeout=10)
        session.stop_daemon()
        try:
            records = observer.stop()
            report["observed_processes"] = records
            stopped_by = time.monotonic() + 10
            while (
                any(process(record) for record in records)
                and time.monotonic() < stopped_by
            ):
                time.sleep(0.05)
            if any(process(record) for record in records):
                raise RuntimeError(
                    "guard-loss fixture still has a recorded live process"
                )
        except Exception:  # noqa: BLE001 - retain cleanup failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        clean = report["result"] == "diagnostic_pass"
        # Product recovery deliberately retains this uncertain operation. This
        # controlled fixture created no unrecorded host descendants; removal
        # here is external test teardown after observing all owned processes.
        report["fixture_removed_after_confirming_recorded_process_death"] = clean
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
    return 0 if report["result"] == "diagnostic_pass" else 1


if __name__ == "__main__":
    sys.exit(main())
