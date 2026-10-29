#!/usr/bin/env python3
"""Crash real workers at durable boundaries and verify bounded VM cleanup.

Build with cargo build -p cell-cli --features fault-injection --target-dir target/faults.
The normal build has no checkpoint controls. Jailed execution is the default.
"""

import argparse
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import children, journal, process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--readiness-file")
    parser.add_argument("--cycles", type=int, default=10)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.cycles <= 100:
        parser.error("cycles must be between 1 and 100")
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-fault-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, args.diagnostic_unjailed)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, evidence, baseline = [], [], None
    clean = False
    observer = NodeObserver(session)
    readiness = ("--readiness-file", args.readiness_file) if args.readiness_file else ()

    def arm(name):
        (faults / name).touch(mode=0o600)
        (faults / f"{name}.reached").unlink(missing_ok=True)

    def reached(name):
        return session.wait(
            lambda: json.loads((faults / f"{name}.reached").read_text())
        )

    def release(name):
        (faults / name).unlink()

    def snapshot(attempt):
        return json.loads((root / "attempts" / attempt / "status.json").read_text())

    def ready(name):
        return session.wait(
            lambda: (
                value
                if (value := session.inspect(name))["observed"].get("application_ready")
                else None
            ),
            timeout=20,
        )

    def create(name, argv=None):
        spec = dict(template, name=name)
        if argv is not None:
            spec["argv"] = argv
        connection = session.send(
            "/v1/instances", {"request_id": str(uuid.uuid4()), "spec": spec}
        )
        response = connection.getresponse()
        body = response.read()
        connection.close()
        assert response.status == 200, body
        return json.loads(body)["instance"]

    def remove(instance):
        name, attempt = instance["spec"]["name"], instance["attempt"]
        session.command("stop", name)
        final = session.wait(
            lambda: (
                value
                if (value := snapshot(attempt))["vmm"]["kind"] == "exited"
                and not process(value["supervisor"])
                else None
            )
        )
        evidence.append({"name": name, "snapshot": final})
        session.command("rm", name)
        assert not (root / "attempts" / attempt).exists()
        assert not (root / "instances" / instance["id"]).exists()
        assert not (root / "jails/firecracker" / attempt).exists()
        assert journal(root, attempt)["cleanup"] == "resources_removed"

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "seed",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            *readiness,
        )
        seed = ready("seed")
        template = seed["spec"]
        remove(seed)
        session.wait(lambda: children(session.daemon.pid) == [])
        baseline = children(session.daemon.pid)
        assert baseline == [], baseline

        for checkpoint in (
            "worker_reserved",
            "worker_launch_intent",
            "worker_adopting",
        ):
            name = checkpoint.removeprefix("worker_")
            arm(checkpoint)
            connection = session.send(
                "/v1/instances",
                {"request_id": str(uuid.uuid4()), "spec": dict(template, name=name)},
            )
            marker = reached(checkpoint)
            assert marker["process"]["pid"] == session.daemon.pid
            attempt = marker["attempt"]
            before = None
            if checkpoint == "worker_adopting":
                before = session.wait(
                    lambda attempt=attempt: (
                        value
                        if (value := snapshot(attempt))["observed"].get(
                            "application_ready"
                        )
                        else None
                    )
                )
                assert process(before["supervisor"])
                assert process(before["vmm"]["process"])
            else:
                assert not (root / "attempts" / attempt / "status.json").exists()
                assert journal(root, attempt)["observed"] == {
                    "kind": "pending",
                    "stage": "preparation",
                }
            session.crash_daemon()
            connection.close()
            release(checkpoint)
            session.start()
            instance = ready(name)
            assert instance["attempt"] == attempt
            after = snapshot(attempt)
            if before:
                assert after["supervisor"] == before["supervisor"]
                assert after["vmm"] == before["vmm"]
            assert (
                session.command("exec", name, "--", "echo", "recovered")
                == "recovered\n"
            )
            # A duplicate supervisor cannot claim an already claimed attempt.
            duplicate = subprocess.run(
                [
                    str(session.cell),
                    "internal",
                    "supervise",
                    "--state-dir",
                    str(root),
                    "--attempt",
                    attempt,
                ],
                capture_output=True,
                timeout=5,
                check=False,
                env=session.environment,
            )
            assert duplicate.returncode != 0
            remove(instance)
            checks.append(f"sigkill_{checkpoint}_recovers_same_attempt")

        for checkpoint in ("worker_deleting", "worker_deleted_attempt"):
            instance = create(checkpoint)
            ready(checkpoint)
            session.command("stop", checkpoint)
            arm(checkpoint)
            connection = session.send(
                f"/v1/instances/{instance['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            marker = reached(checkpoint)
            assert marker["attempt"] == instance["attempt"]
            record = journal(root, instance["attempt"])
            assert record["cleanup"] == "termination_confirmed"
            if checkpoint == "worker_deleted_attempt":
                assert not (root / "attempts" / instance["attempt"]).exists()
                assert (root / "instances" / instance["id"]).exists()
            session.crash_daemon()
            connection.close()
            release(checkpoint)
            session.start()
            session.wait(lambda: json.loads(session.command("ps", "--json")) == [])
            assert journal(root, instance["attempt"])["cleanup"] == "resources_removed"
            assert not (root / "instances" / instance["id"]).exists()
            assert not (root / "attempts" / instance["attempt"]).exists()
            evidence.append({"name": checkpoint, "durable_cleanup_proof": record})
            checks.append(f"sigkill_{checkpoint}_resumes_cleanup")

        instance = create("unresponsive")
        ready("unresponsive")
        attempt = instance["attempt"]
        vm = (
            root / "attempts" / attempt / "vm"
            if args.diagnostic_unjailed
            else root / "jails/firecracker" / attempt / "root"
        )
        blocked = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        blocked.settimeout(2)
        blocked.connect(str(vm / "vsock.sock"))
        blocked.sendall(b"CONNECT 1024\n")
        reply = bytearray()
        while not reply.endswith(b"\n"):
            reply.extend(blocked.recv(1))
            assert len(reply) <= 128
        assert reply.startswith(b"OK "), reply
        blocked.sendall(struct.pack(">I", 64000) + b"{")
        done = threading.Event()

        def trickle():
            while not done.wait(0.1):
                try:
                    blocked.sendall(b" ")
                except OSError:
                    return

        sender = threading.Thread(target=trickle, daemon=True)
        sender.start()
        try:
            started = time.monotonic()
            session.command("stop", "unresponsive")
            duration = time.monotonic() - started
            assert duration < 6, duration
            final = session.wait(
                lambda: (
                    value
                    if (value := snapshot(attempt))["vmm"]["kind"] == "exited"
                    else None
                )
            )
            assert final["observed"] == {"kind": "stopped", "outcome": None}, final
            assert final["vmm"]["code"] is None, final
            evidence.append(
                {"name": "unresponsive", "stop_seconds": duration, "snapshot": final}
            )
        finally:
            done.set()
            blocked.close()
            sender.join(timeout=2)
        remove(instance)
        checks.append("unresponsive_agent_forced_vm_stop")

        # Finite guest writes can exhaust this instance's preallocated disk only.
        instance = create("diskfull")
        ready("diskfull")
        full = session.execute(
            "exec",
            "diskfull",
            "--",
            "/bin/busybox",
            "dd",
            "if=/dev/zero",
            "of=/state/fill",
            "bs=1048576",
            "count=128",
            expected=1,
        )
        assert "No space left on device" in full.stderr, full.stderr
        assert (
            session.command(
                "exec", "diskfull", "--", "/bin/busybox", "rm", "/state/fill"
            )
            == ""
        )
        assert (
            session.command("exec", "diskfull", "--", "echo", "still-responsive")
            == "still-responsive\n"
        )
        remove(instance)
        checks.append("full_private_disk_preserves_management")

        instance = create(
            "logflood",
            [
                "/bin/sh",
                "-c",
                'i=0; while [ "$i" -lt 12000 ]; do echo CELL_FLOOD:$i:abcdefghijklmnopqrstuvwxyz; i=$((i+1)); done; exec /app/hello',
            ],
        )
        ready("logflood")
        log = session.wait(
            lambda: (
                value
                if (
                    value := json.loads(
                        (
                            root
                            / "attempts"
                            / instance["attempt"]
                            / "application-log.json"
                        ).read_text()
                    )
                )["start"]
                > 0
                else None
            )
        )
        assert len(log["bytes"]) <= 65536
        assert log["end"] - log["start"] == len(log["bytes"])
        assert "CELL_APP_READY" in session.command("logs", "logflood")
        evidence.append(
            {
                "name": "logflood",
                "retained_start": log["start"],
                "retained_end": log["end"],
                "retained_bytes": len(log["bytes"]),
            }
        )
        remove(instance)
        checks.append("excessive_application_logs_bounded")

        for cycle in range(args.cycles):
            instance = create(f"cycle-{cycle}")
            ready(f"cycle-{cycle}")
            assert (
                session.command("exec", f"cycle-{cycle}", "--", "echo", "works")
                == "works\n"
            )
            remove(instance)
            session.wait(lambda: children(session.daemon.pid) == baseline)
        assert json.loads(session.command("ps", "--json")) == []
        for directory in ("attempts", "instances"):
            assert not list((root / directory).iterdir())
        checks.append("repeated_create_stop_remove_without_children_or_files")
        clean = True
    finally:
        # Release checkpoints before requesting graceful cleanup on a failure.
        for path in faults.iterdir():
            if path.suffix != ".reached":
                path.unlink(missing_ok=True)
        try:
            if session.daemon is not None and session.daemon.poll() is not None:
                session.start()
            if session.daemon is not None:
                for instance in json.loads(session.command("ps", "--json")):
                    try:
                        remove(instance)
                    except Exception as error:  # noqa: BLE001 - retain cleanup evidence
                        clean = False
                        print(
                            f"cleanup pending for {instance['id']}: {error}",
                            file=sys.stderr,
                        )
        finally:
            session.stop_daemon()
        observed, cleanup_error = [], None
        try:
            observed = observer.stop()
            if any(process(record) for record in observed):
                raise RuntimeError("recorded fault-test process remains live")
        except Exception:  # noqa: BLE001 - retain observer failure evidence
            clean = False
            cleanup_error = traceback.format_exc()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "cycle_count": args.cycles,
            "child_baseline": baseline,
            "evidence": evidence,
            "host_kernel": os.uname().release,
            "cell_sha256": digest(session.cell),
            "prepared_sha256": digest(args.prepared),
            "driver_sha256": digest(Path(__file__)),
            "observer_sha256": digest(REPO / "scripts/node_observer.py"),
            "observed_processes": observed,
            "cleanup_error": cleanup_error,
            "state_root": None if clean else str(root),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"test state retained at {root}; confirm termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS "
        + ("DIAGNOSTIC ONLY (unjailed)" if args.diagnostic_unjailed else "JAILED")
        + f": fault recovery, forced stop, bounded disks/logs, {args.cycles} lifecycle cycles"
    )
    return 0 if clean else 1


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001 - report acceptance failure
        traceback.print_exc()
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
