#!/usr/bin/env python3
"""Freeze a real builder VMM and verify its unchanged 180-second deadline.

Requires the explicit fault-injection host executable and KVM. The test stops
the VMM after source resolution, releases the supervisor checkpoint, restarts
the daemon, and waits for the production deadline without shortening it.
"""

import argparse
import json
import os
import shutil
import signal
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
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-bt-", default_dir="/var/tmp"))
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    flag = faults / "builder_resolved"
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "archive_sha256": digest(args.archive),
        "host_kernel": os.uname().release,
    }
    checks = report["checks"]
    report["observer_sha256"] = digest(REPO / "scripts/node_observer.py")
    report["assets_sha256"] = digest(args.assets)
    report["prepared_sha256"] = digest(args.prepared)
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
    ]:
        (args.report_dir / name).write_bytes(source.read_bytes())
    client, frozen, clean = None, None, False

    def image():
        return json.loads(session.command("image", "inspect", "deadline"))[
            "preparation"
        ]

    def measured(name, action):
        started = time.monotonic()
        value = action()
        report.setdefault("responsiveness_seconds", {})[name] = (
            time.monotonic() - started
        )
        assert report["responsiveness_seconds"][name] < 5, report
        return value

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "other",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        flag.touch(mode=0o600)
        request = str(uuid.uuid4())
        argv = [
            str(session.cell),
            "--socket",
            str(session.socket_path),
            "image",
            "import",
            str(args.archive),
            "--name",
            "deadline",
            "--request-id",
            request,
        ]
        started = time.monotonic()
        with (
            (args.report_dir / "import.stdout").open("wb") as stdout,
            (args.report_dir / "import.stderr").open("wb") as stderr,
        ):
            client = subprocess.Popen(
                argv, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr
            )
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=30)
        original = image()
        report["original"] = original
        status_path = root / "preparations" / original["id"] / "status.json"
        before = json.loads(status_path.read_bytes())
        report["status_before"] = before
        frozen = before["vmm"]["process"]
        assert process(frozen) and process(before["supervisor"])
        assert os.getsid(before["supervisor"]["pid"]) == before["supervisor"]["pid"]
        assert os.getsid(frozen["pid"]) == before["supervisor"]["pid"]
        os.kill(frozen["pid"], signal.SIGSTOP)
        session.wait(
            lambda: (
                Path(f"/proc/{frozen['pid']}/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[0]
                in ("T", "t")
            )
        )
        flag.unlink()
        session.wait(
            lambda: (
                json.loads(status_path.read_bytes())["state"].get("stage")
                == "unpacking"
            )
        )
        checks.append("real_vmm_frozen_after_durable_source_resolution")
        client.terminate()
        client.wait(timeout=5)
        session.crash_daemon()
        session.start()
        assert (
            image()["id"] == original["id"]
            and image()["attempt"] == original["attempt"]
        )
        after = json.loads(status_path.read_bytes())
        assert (
            after["vmm"] == before["vmm"]
            and after["supervisor"] == before["supervisor"]
        )
        checks.append(
            "client_disconnect_and_daemon_restart_keep_original_supervisor_and_vmm"
        )
        measured("ps", lambda: session.command("ps", "--json"))
        measured("inspect", lambda: session.command("image", "inspect", "deadline"))
        assert (
            measured(
                "exec",
                lambda: session.command(
                    "exec", "other", "--", "/bin/echo", "responsive"
                ),
            )
            == "responsive\n"
        )
        measured("stop", lambda: session.command("stop", "other"))
        session.command("rm", "other")
        checks.append("lifecycle_and_exec_remain_responsive_while_builder_is_frozen")
        deadline, next_progress = started + 230, time.monotonic()
        while True:
            failed = image()
            if (
                failed["state"]["kind"] == "failed"
                and failed["cleanup"] == "resources_removed"
            ):
                break
            assert time.monotonic() < deadline, failed
            if time.monotonic() >= next_progress:
                print(
                    f"Waiting for production builder deadline: {time.monotonic() - started:.1f}s",
                    flush=True,
                )
                next_progress = time.monotonic() + 30
            time.sleep(0.2)
        report["elapsed_seconds"] = time.monotonic() - started
        report["failed"] = failed
        assert 175 <= report["elapsed_seconds"] <= 230, report["elapsed_seconds"]
        assert "image preparation deadline expired" in failed["state"]["reason"], failed
        assert failed["state"]["category"] == "deadline_exceeded", failed
        session.wait(lambda: not process(frozen) and not process(before["supervisor"]))
        assert json.loads(status_path.read_bytes())["vmm"]["kind"] == "exited"
        assert (
            not (status_path.parent / "vm").exists()
            and not (status_path.parent / "input").exists()
        )
        checks.append(
            "production_180_second_deadline_terminates_stopped_vmm_and_releases_builder_resources"
        )
        retry = session.execute(
            "image",
            "import",
            args.archive,
            "--name",
            "deadline",
            "--request-id",
            request,
            expected=1,
        )
        assert "image preparation deadline expired" in retry.stderr, retry.stderr
        assert (
            image()["id"] == original["id"]
            and image()["attempt"] == original["attempt"]
        )
        assert not process(frozen) and not process(before["supervisor"])
        checks.append("same_request_retry_returns_original_failure_without_relaunch")
        session.command(
            "image",
            "import",
            args.archive,
            "--name",
            "deadline",
            "--request-id",
            str(uuid.uuid4()),
        )
        fresh = image()
        assert fresh["id"] != original["id"] and fresh["attempt"] != original["attempt"]
        assert fresh["state"]["kind"] == "ready", fresh
        assert (
            session.command(
                "run",
                "--name",
                "recovered",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "deadline",
            )
            == "works\n"
        )
        session.command("rm", "recovered")
        checks.append("fresh_request_can_reuse_released_capacity_and_run_after_timeout")
        report["fresh"] = fresh
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert (
            usage["used_bytes"] == 0
            and usage["reserved_bytes"] == 0
            and usage["leases"] == 0
        ), usage
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        flag.unlink(missing_ok=True)
        if client is not None and client.poll() is None:
            client.terminate()
            client.wait(timeout=5)
        if not clean and frozen is not None and process(frozen):
            os.kill(frozen["pid"], signal.SIGCONT)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            try:
                records = observer.stop()
                report["observed_processes"] = records
                if any(process(record) for record in records):
                    raise RuntimeError("recorded builder deadline process remains live")
            except Exception:
                report["cleanup_error"] = traceback.format_exc()
                report["result"] = "failed"
                clean = False
            report["state_root"] = str(root) if not clean else None
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm builder termination before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} real builder timeout and recovery checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
