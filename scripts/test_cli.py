#!/usr/bin/env python3
"""One sandbox through the CLI on one host, and what a lost response and a VMM that is
killed do to it."""

import json
import os
import subprocess
import uuid

from acceptance_arguments import APP_READINESS, suite_parser
from acceptance_process import terminate_owned
from acceptance_suite import suite
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver


def main():
    args = suite_parser(__doc__, "capsid", "app", "assets").parse_args()
    with suite(
        args, host_kernel=os.uname().release, app_sha256=digest(args.app)
    ) as report:
        root = report.state()
        session = CliSession(args.capsid, root, report.directory, args.assets)
        socket_path = session.socket_path
        command, wait, inspect = session.command, session.wait, session.inspect
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        report.keep_logs(session)

        def running(name, *options):
            """The arguments that run the application as `name`."""
            return [
                *("run", "-d", "--name", name, "fixture", "--memory-mib", 128),
                *("--writable-mib", 64, *options, *APP_READINESS),
            ]

        session.start()
        session.import_image(args.app, "fixture")
        report.check(
            "only the daemon's user reaches the API socket",
            socket_path.stat().st_mode & 0o777 == 0o600,
        )
        command(*running("hello"))
        wait(lambda: inspect("hello")["observed"].get("application_ready", False))
        assert command("exec", "hello", "--", "echo", "works") == "works\n"
        assert "CAPSID_APP_READY" in command("logs", "hello")
        wait(lambda: "CAPSID_AGENT_READY" in command("logs", "hello", "--serial"))
        report.check("an imported image runs and answers exec, inspect, and logs")

        # Drop a creation response by killing the CLI once the instance exists,
        # then retry it through the CLI using the same request identity.
        lost_run = running("lost", "--request-id", str(uuid.uuid4()))
        dropped = session.spawn(
            *lost_run, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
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
        report.check("a creation sent again finds the sandbox of the first one")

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
        report.check("a command sent again answers without running twice")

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
        report.check(
            "a VMM that is killed leaves an unknown sandbox, not a new one",
            unknown["attempt"] == crashed["attempt"],
        )

        for name in ("hello", "lost"):
            command("stop", name)
            stopped = inspect(name)
            assert stopped["observed"]["kind"] == "stopped", stopped
            assert "CAPSID_APP_READY" in command("logs", name)
            command("rm", name)
        assert session.json("ps") == []
        assert not list((root / "attempts").iterdir())
        assert not list((root / "instances").iterdir())
        report.check("a stopped sandbox keeps its logs and removal leaves nothing")
        report.succeed()


if __name__ == "__main__":
    main()
