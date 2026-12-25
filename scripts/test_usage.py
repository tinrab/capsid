#!/usr/bin/env python3
"""Usage metering and budgets against one daemon.

An instance runs in its own project for a few minutes. The controller moves
usage forward once a minute, so the instance seconds it reports trail the
running time by at most that. An instance that lives for seconds is billed for
them, and prices turn usage into costs. A spent budget then refuses a second
run.
"""

import time

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from node_observer import NodeObserver

# The controller samples once a minute; allow one sample and some scheduling.
TOLERANCE_SECONDS = 75


def main():
    args = suite_parser(__doc__, "capsid", "app", "assets").parse_args()
    with suite(args) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        metered = ("--project", "metered")

        def observed(kind):
            return session.json(*metered, "inspect", "app")["observed"]["kind"] == kind

        def used(meter):
            totals = session.json(*metered, "usage")
            return sum(t["milli"] for t in totals if t["meter"] == meter) / 1000

        session.start()
        session.command("profile", "put", "trial")
        session.command(
            "project",
            "create",
            "metered",
            "--profile",
            "trial",
            "--label",
            "plan=trial",
        )
        session.import_image(args.app, "fixture", *metered)
        session.command(
            *metered,
            "run",
            "-d",
            "--name",
            "app",
            "fixture",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        session.wait(lambda: observed("running"), 120, 1)
        started = time.monotonic()
        session.wait(lambda: used("instance_seconds") >= 120, 300, 1)
        elapsed = time.monotonic() - started
        seconds = used("instance_seconds")
        assert abs(seconds - elapsed) <= TOLERANCE_SECONDS, (seconds, elapsed)
        assert used("memory_mib_seconds") >= 128 * 60, used("memory_mib_seconds")
        assert used("disk_mib_seconds") >= 64 * 60, used("disk_mib_seconds")
        assert not [
            total
            for total in session.json("usage")
            if total["meter"] == "instance_seconds"
        ], "the default project accrued the metered project's usage"
        report.check("a running instance accrues its seconds within a sample")

        session.command("price", "set", "instance_seconds=0.5")
        session.command("price", "set", "--for", "metered", "instance_seconds=2")
        session.command(
            *metered,
            "run",
            "--name",
            "short",
            "--tag",
            "team=red",
            "fixture",
            "--memory-mib",
            128,
            "--",
            "/bin/true",
            expected=None,
        )

        def tagged():
            totals = session.json(*metered, "usage", "--by", "tag", "--tag", "team")
            return [
                total
                for total in totals
                if total.get("name") == "red" and total["meter"] == "instance_seconds"
            ]

        (short,) = session.wait(tagged, 30, 1)
        assert 0 < short["milli"] < 30_000, short
        assert abs(float(short["cost"]) - 2 * short["milli"] / 1000) < 1e-6, short
        report.check("a short instance is billed by its tag and the project's price")

        session.command(
            "profile", "put", "trial", "--budget", "instance_seconds=60/day"
        )
        session.refused(
            *metered,
            "run",
            "-d",
            "--name",
            "second",
            "fixture",
            contains="budget",
        )
        assert observed("running"), "a budget that refuses stopped running work"
        report.check("a spent budget refuses new work")

        session.command("profile", "put", "trial", "--clear-budgets")
        report.succeed()


if __name__ == "__main__":
    main()
