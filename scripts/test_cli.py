#!/usr/bin/env python3
"""Drive the real local CLI, daemon, supervisor, and application VM together."""

import argparse
import json
import os
import select
import shutil
import signal
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--readiness-file")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-cli-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, args.diagnostic_unjailed)
    socket_path = session.socket_path
    command, wait, inspect = session.command, session.wait, session.inspect
    start, stop_daemon = session.start, session.stop_daemon
    checks = []
    clean = False
    observer = NodeObserver(session)
    readiness = ("--readiness-file", args.readiness_file) if args.readiness_file else ()

    try:
        start()
        assert socket_path.stat().st_mode & 0o777 == 0o600
        checks.append("protected_api_socket")
        request = str(uuid.uuid4())
        command(
            "run",
            "-d",
            "--name",
            "hello",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--request-id",
            request,
            *readiness,
        )
        first = inspect("hello")
        wait(lambda: inspect("hello")["observed"].get("application_ready", False))
        assert command("exec", "hello", "--", "echo", "works") == "works\n"
        assert "CELL_APP_READY" in command("logs", "hello")
        wait(lambda: "CELL_AGENT_READY" in command("logs", "hello", "--serial"))
        checks += ["prepared_import", "run", "inspect", "exec", "logs"]

        follower = subprocess.Popen(
            [str(session.cell), "--socket", str(socket_path), "logs", "-f", "hello"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=session.environment,
        )
        try:
            assert select.select([follower.stdout], [], [], 5)[0], (
                "log follower produced no output"
            )
            assert "CELL_APP_READY" in follower.stdout.readline()
            follower.send_signal(signal.SIGINT)
            assert follower.wait(timeout=5) == 0
        finally:
            if follower.poll() is None:
                follower.kill()
                follower.wait(timeout=5)
        assert (
            command("exec", "hello", "--", "echo", "still-running") == "still-running\n"
        )
        checks.append("log_follower_disconnect_preserves_execution")

        # Drop a creation response, confirm the original request reached durable
        # state, and retry it through the CLI using the same request identity.
        lost_request = str(uuid.uuid4())
        spec = dict(first["spec"], name="lost")
        connection = UnixHTTP(socket_path)
        connection.request(
            "POST",
            "/v1/instances",
            json.dumps({"request_id": lost_request, "spec": spec}),
            {"Content-Type": "application/json"},
        )
        lost = wait(
            lambda: next(
                (
                    i
                    for i in json.loads(command("ps", "--json"))
                    if i["spec"]["name"] == "lost"
                ),
                None,
            )
        )
        connection.close()
        command(
            "run",
            "-d",
            "--name",
            "lost",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--request-id",
            lost_request,
            *readiness,
        )
        assert inspect("lost")["attempt"] == lost["attempt"]
        assert len(json.loads(command("ps", "--json"))) == 2
        checks.append("lost_create_response_deduplication")

        exec_id = str(uuid.uuid4())
        argv = [
            "exec",
            "hello",
            "--request-id",
            exec_id,
            "--",
            "/bin/sh",
            "-c",
            "echo once >> /state/events; echo captured; exit 7",
        ]
        assert command(*argv, expected=7) == "captured\n"
        assert command(*argv, expected=7) == "captured\n"
        assert command("exec", "hello", "--", "cat", "/state/events") == "once\n"
        checks.append("exec_request_deduplication")

        lost_exec_id = str(uuid.uuid4())
        lost_exec_argv = [
            "/bin/sh",
            "-c",
            "echo once >> /state/lost-exec; echo recovered",
        ]
        connection = UnixHTTP(socket_path)
        connection.request(
            "POST",
            "/v1/instances/hello/exec",
            json.dumps({"request_id": lost_exec_id, "argv": lost_exec_argv}),
            {"Content-Type": "application/json"},
        )
        wait(
            lambda: (
                command(
                    "exec",
                    "hello",
                    "--",
                    "/bin/sh",
                    "-c",
                    "if test -f /state/lost-exec; then cat /state/lost-exec; fi",
                )
                == "once\n"
            )
        )
        connection.close()
        assert (
            command(
                "exec", "hello", "--request-id", lost_exec_id, "--", *lost_exec_argv
            )
            == "recovered\n"
        )
        assert command("exec", "hello", "--", "cat", "/state/lost-exec") == "once\n"
        checks.append("lost_exec_response_deduplication")

        snapshot_path = root / "attempts" / first["attempt"] / "status.json"
        before = json.loads(snapshot_path.read_text())
        stop_daemon()
        start()
        after = wait(lambda: inspect("hello"))
        assert after["attempt"] == first["attempt"]
        assert (
            json.loads(snapshot_path.read_text())["supervisor"] == before["supervisor"]
        )
        assert command("exec", "hello", "--", "echo", "survived") == "survived\n"
        checks.append("worker_restart_preserves_vm")

        crashed = inspect("lost")
        crash_snapshot = json.loads(
            (root / "attempts" / crashed["attempt"] / "status.json").read_text()
        )
        assert crash_snapshot["runtime"]["kind"] == "running"
        subprocess.run(
            [
                session.cell,
                "internal",
                "kill-vmm",
                "--state-dir",
                root,
                "--attempt",
                crashed["attempt"],
            ],
            check=True,
            timeout=15,
            env=session.environment,
        )
        unknown = wait(
            lambda: (
                value
                if (value := inspect("lost"))["observed"]["kind"] == "unknown"
                else None
            )
        )
        assert unknown["attempt"] == crashed["attempt"]
        checks.append("vmm_crash_reports_unknown_without_restart")

        for name in ("hello", "lost"):
            command("stop", name)
            stopped = inspect(name)
            assert stopped["observed"]["kind"] == "stopped", stopped
            assert "CELL_APP_READY" in command("logs", name)
            command("rm", name)
        assert json.loads(command("ps", "--json")) == []
        assert not list((root / "attempts").iterdir())
        assert not list((root / "instances").iterdir())
        checks += [
            "stop",
            "retained_logs_after_exit",
            "remove",
            "owned_resource_cleanup",
        ]
        command(
            "run",
            "--name",
            "finite",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--",
            "/app/hello",
            "exit",
            "42",
            expected=42,
        )
        assert inspect("finite")["observed"]["outcome"] == {"kind": "code", "value": 42}
        command("rm", "finite")
        assert not list((root / "attempts").iterdir())
        assert not list((root / "instances").iterdir())
        checks.append("foreground_application_exit_code")
        clean = True
    finally:
        for directory in (root / "attempts").glob("*"):
            destination = args.report_dir / directory.name
            destination.mkdir(exist_ok=True, mode=0o700)
            for name in ("status.json", "application-log.json", "serial-log.json"):
                source = directory / name
                if source.exists():
                    shutil.copyfile(source, destination / name)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(command("ps", "--json")):
                    try:
                        command("stop", instance["id"])
                        command("rm", instance["id"])
                    except Exception as error:  # noqa: BLE001 - retain cleanup evidence
                        print(
                            f"cleanup pending for {instance['id']}: {error}",
                            file=sys.stderr,
                        )
                leftovers = json.loads(command("ps", "--json"))
                if leftovers:
                    clean = False
            else:
                clean = False
        finally:
            stop_daemon()
        observed, cleanup_error = [], None
        try:
            observed = observer.stop()
            if any(process(record) for record in observed):
                raise RuntimeError("recorded lifecycle process remains live")
        except Exception:  # noqa: BLE001 - retain observer failure evidence
            clean = False
            cleanup_error = traceback.format_exc()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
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
                f"test state retained at {root}; verify supervisor and VM termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS "
        + ("DIAGNOSTIC ONLY (unjailed)" if args.diagnostic_unjailed else "JAILED")
        + ": full CLI workflow and worker recovery"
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
