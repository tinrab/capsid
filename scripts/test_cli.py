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

from acceptance_arguments import APP_READINESS, suite_parser
from acceptance_process import process, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver


def main():
    parser = suite_parser(__doc__, "capsid", "app", "assets", "diagnostic-unjailed")
    parser.add_argument("--readiness-file")
    args = parser.parse_args()
    with suite(
        args,
        "capsid-cli-",
        host_kernel=os.uname().release,
        app_sha256=digest(args.app),
        observer_sha256=digest(REPO / "scripts/node_observer.py"),
    ) as report:
        root = report.root
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.diagnostic_unjailed,
            guest_assets=args.assets,
        )
        socket_path = session.socket_path
        command, wait, inspect = session.command, session.wait, session.inspect
        start, stop_daemon = session.start, session.stop_daemon
        observer = NodeObserver(session)

        @report.defer
        def stop_observer():
            observed = observer.stop()
            report["observed_processes"] = observed
            if any(process(record) for record in observed):
                raise RuntimeError("recorded lifecycle process remains live")

        report.defer(stop_daemon)

        @report.defer
        def remove_instances():
            if session.daemon is None or session.daemon.poll() is not None:
                raise RuntimeError("the daemon exited before cleanup")
            for instance in session.json("ps"):
                try:
                    command("stop", instance["id"])
                    command("rm", instance["id"])
                except Exception as error:
                    print(
                        f"cleanup pending for {instance['id']}: {error}",
                        file=sys.stderr,
                    )
            if leftovers := session.json("ps"):
                raise RuntimeError(f"instances outlived the suite: {leftovers}")

        @report.defer
        def keep_attempts():
            for directory in (root / "attempts").glob("*"):
                destination = report.directory / directory.name
                destination.mkdir(exist_ok=True, mode=0o700)
                for name in ("status.json", "application-log.json", "serial-log.json"):
                    source = directory / name
                    if source.exists():
                        shutil.copyfile(source, destination / name)

        readiness = (
            ("--readiness-file", args.readiness_file)
            if args.readiness_file
            else APP_READINESS
        )

        start()
        session.import_image(args.app, "fixture")
        assert socket_path.stat().st_mode & 0o777 == 0o600
        report.check("protected_api_socket")
        request = str(uuid.uuid4())
        command(
            "run",
            "-d",
            "--name",
            "hello",
            "fixture",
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
        for name in ("image_import", "run", "inspect", "exec", "logs"):
            report.check(name)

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
        report.check("log_follower_disconnect_preserves_execution")

        # Drop a creation response by killing the CLI once the instance exists,
        # then retry it through the CLI using the same request identity.
        lost_request = str(uuid.uuid4())
        lost_run = [
            "run",
            "-d",
            "--name",
            "lost",
            "fixture",
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            "--request-id",
            lost_request,
            *readiness,
        ]
        dropped = subprocess.Popen(
            [str(session.capsid), "--socket", str(socket_path), *lost_run],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=session.environment,
        )
        try:
            lost = wait(
                lambda: next(
                    (
                        i
                        for i in session.json("ps")
                        if i["spec"]["name"] == "lost" and i.get("attempt")
                    ),
                    None,
                )
            )
        finally:
            dropped.kill()
            dropped.wait(timeout=5)
        command(*lost_run)
        assert inspect("lost")["attempt"] == lost["attempt"]
        assert len(session.json("ps")) == 2
        report.check("lost_create_response_deduplication")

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
        report.check("exec_request_deduplication")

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
        report.check("lost_exec_response_deduplication")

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
        report.check("worker_restart_preserves_vm")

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
        report.check("vmm_crash_reports_unknown_without_restart")

        for name in ("hello", "lost"):
            command("stop", name)
            stopped = inspect(name)
            assert stopped["observed"]["kind"] == "stopped", stopped
            assert "CAPSID_APP_READY" in command("logs", name)
            command("rm", name)
        assert session.json("ps") == []
        assert not list((root / "attempts").iterdir())
        assert not list((root / "instances").iterdir())
        for name in (
            "stop",
            "retained_logs_after_exit",
            "remove",
            "owned_resource_cleanup",
        ):
            report.check(name)
        command(
            "run",
            "--name",
            "finite",
            "fixture",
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
        report.check("foreground_application_exit_code")
        print(
            "PASS "
            + ("DIAGNOSTIC ONLY (unjailed)" if args.diagnostic_unjailed else "JAILED")
            + ": full CLI workflow and worker recovery"
        )
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        main()
    except (Exception, KeyboardInterrupt) as error:
        traceback.print_exc()
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
