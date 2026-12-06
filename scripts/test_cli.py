#!/usr/bin/env python3
"""Drive the real local CLI, daemon, supervisor, and application VM together."""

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
from acceptance_arguments import suite_parser
from acceptance_process import process, terminate_owned
from acceptance_report import Report
from cli_session import CliSession
from guest_images import digest
from host_prerequisites import block, prerequisites
from node_observer import NodeObserver

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = suite_parser(__doc__, "capsid", "prepared", "diagnostic-unjailed")
    parser.add_argument("--readiness-file")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="capsid-cli-", default_dir="/var/tmp"))
    session = CliSession(args.capsid, root, args.report_dir, args.diagnostic_unjailed)
    socket_path = session.socket_path
    command, wait, inspect = session.command, session.wait, session.inspect
    start, stop_daemon = session.start, session.stop_daemon
    report = Report(
        args.report_dir,
        capsid=session.capsid,
        host_kernel=os.uname().release,
        prepared_sha256=digest(args.prepared),
        observer_sha256=digest(REPO / "scripts/node_observer.py"),
    )
    checks = report.checks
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
        assert "CAPSID_APP_READY" in command("logs", "hello")
        wait(lambda: "CAPSID_AGENT_READY" in command("logs", "hello", "--serial"))
        checks += ["prepared_import", "run", "inspect", "exec", "logs"]

        follower = subprocess.Popen(
            [str(session.capsid), "--socket", str(socket_path), "logs", "-f", "hello"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=session.environment,
        )
        try:
            assert select.select([follower.stdout], [], [], 5)[0], (
                "log follower produced no output"
            )
            assert "CAPSID_APP_READY" in follower.stdout.readline()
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
        connection = session.send(
            "/v1/instances", {"request_id": lost_request, "spec": spec}
        )
        lost = wait(
            lambda: next(
                (i for i in session.json("ps") if i["spec"]["name"] == "lost"),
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
        assert len(session.json("ps")) == 2
        checks.append("lost_create_response_deduplication")

        # A reservation that fails after the instance is committed leaves the
        # attempt to the worker's reconcile, which reserves and launches it.
        if session.json("version").get("fault_injection"):
            faults = root / "faults"
            faults.mkdir(mode=0o700, exist_ok=True)
            flag = faults / "attempt_reservation_failed"
            flag.touch(mode=0o600)
            try:
                command(
                    "run",
                    "-d",
                    "--name",
                    "deferred",
                    "--prepared",
                    args.prepared,
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    *readiness,
                )
            finally:
                flag.unlink()
            assert flag.with_suffix(".reached").exists()
            wait(
                lambda: inspect("deferred")["observed"].get("application_ready", False),
                timeout=60,
            )
            assert command("exec", "deferred", "--", "echo", "reserved") == "reserved\n"
            command("stop", "deferred")
            command("rm", "deferred")
            checks.append("failed_attempt_reservation_is_repaired_by_reconcile")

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
        connection = session.send(
            "/v1/instances/hello/exec-sessions",
            {
                "request_id": lost_exec_id,
                "argv": lost_exec_argv,
                "options": {"tty": False, "stdin": False},
            },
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
        forced, survivors = terminate_owned([crash_snapshot["runtime"]["process"]])
        assert forced and not survivors, (forced, survivors)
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
            assert "CAPSID_APP_READY" in command("logs", name)
            command("rm", name)
        assert session.json("ps") == []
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
                for instance in session.json("ps"):
                    try:
                        command("stop", instance["id"])
                        command("rm", instance["id"])
                    except Exception as error:
                        print(
                            f"cleanup pending for {instance['id']}: {error}",
                            file=sys.stderr,
                        )
                leftovers = session.json("ps")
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
        except Exception:
            clean = False
            cleanup_error = traceback.format_exc()
        report.update(
            observed_processes=observed,
            cleanup_error=cleanup_error,
            state_root=None if clean else str(root),
        )
        if clean:
            report.succeed(diagnostic=args.diagnostic_unjailed)
        report.save()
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
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt) as error:
        traceback.print_exc()
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
