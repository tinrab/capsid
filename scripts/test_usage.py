#!/usr/bin/env python3
"""Usage metering, budgets, the usage export, and metrics against one daemon.

An instance runs in its own project for a few minutes. The controller moves
usage forward once a minute, so the instance seconds it reports trail the
running time by at most that. An instance that lives for seconds is billed for
them, and prices turn usage into costs. A spent budget then refuses a second
run, and one that stops suspends the project until the budget has room again.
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
        by_resource = session.json(*metered, "usage", "--by", "owner")
        assert any(total.get("name") == "instance/app" for total in by_resource), (
            by_resource
        )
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

        export = session.json("usage", "export")
        assert {"buckets", "closed_before", "next"} <= export.keys(), export
        samples = session.metrics()
        assert samples['capsid_instances{project="metered",state="running"}'] == 1
        metric = 'capsid_usage_total{project="metered",meter="instance_seconds"}'
        assert samples[metric] > 0, samples
        assert 1 in {
            value
            for name, value in samples.items()
            if name.startswith("capsid_worker_online{")
        }
        assert any(name.startswith("capsid_api_requests_total{") for name in samples)
        report.check("the export and metrics endpoint answer")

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

        # A tenant's own budget applies on top of its profile's.
        session.command(
            *metered,
            "project",
            "restrict",
            "--budget",
            "instance_seconds=60/day:stop",
        )

        def suspended():
            project = session.json("project", "inspect", "metered")["project"]
            return project.get("suspension")

        suspension = session.wait(suspended, 150, 1)
        assert "under its restriction" in suspension["reason"], suspension
        session.wait(lambda: observed("stopped"), 120, 1)
        sample = 'capsid_project_suspended{project="metered"}'
        report.check(
            "a budget that stops suspends the project", session.metrics()[sample] == 1
        )

        assert suspension["until"] > suspension["suspended_at"], suspension
        states = [
            event["state"]
            for event in session.json(*metered, "events", "--kind", "budget")
        ]
        assert {"100%", "suspended"} <= set(states), states

        session.command("profile", "put", "trial", "--clear-budgets")
        session.command(*metered, "project", "restrict", "--clear-budgets")
        session.wait(lambda: observed("running"), 180, 1)
        report.check(
            "a project goes on when its budget has room again", not suspended()
        )
        report.succeed()


if __name__ == "__main__":
    main()
