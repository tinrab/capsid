#!/usr/bin/env python3
"""Usage metering, budgets, the usage export, and metrics against one daemon.

An instance runs in its own project for a few minutes. The controller samples
usage once a minute, so the instance seconds it reports trail the running time
by at most a sample. A spent budget then refuses a second run, a budget that
stops suspends the project, and resume starts the instance again.
"""

import time
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession, UnixHTTP
from host_prerequisites import block, prerequisites

# The controller samples once a minute; allow one sample and some scheduling.
TOLERANCE_SECONDS = 75


def metrics(session):
    connection = UnixHTTP(session.socket_path, 10)
    try:
        connection.request("GET", "/v1/metrics")
        response = connection.getresponse()
        text = response.read().decode()
        assert response.status == 200, (response.status, text)
        return text
    finally:
        connection.close()


def main():
    parser = suite_parser(__doc__, "capsid", "prepared", "diagnostic-unjailed")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="capsid-usage-", default_dir="/var/tmp"))
    session = CliSession(args.capsid, root, args.report_dir, args.diagnostic_unjailed)
    report = Report(args.report_dir, capsid=session.capsid)
    checked = report.checked
    metered = ("--project", "metered")

    # Each check runs the CLI, so poll once a second rather than at the
    # session's default rate.
    def observed(kind):
        time.sleep(1)
        return session.json(*metered, "inspect", "app")["observed"]["kind"] == kind

    def used(meter):
        time.sleep(1)
        totals = session.json(*metered, "usage")
        return sum(t["milli"] for t in totals if t["meter"] == meter) / 1000

    try:
        session.start()
        session.command("profile", "set", "trial")
        session.command(
            "project",
            "create",
            "metered",
            "--profile",
            "trial",
            "--label",
            "plan=trial",
        )
        session.command(
            *metered,
            "run",
            "-d",
            "--name",
            "app",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            timeout=300,
        )
        session.wait(lambda: observed("running"), 120)
        started = time.monotonic()
        session.wait(lambda: used("instance_seconds") >= 120, 300)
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
        by_resource = session.json(*metered, "usage", "--by", "resource")
        assert any(total.get("name") == "instance/app" for total in by_resource), (
            by_resource
        )
        checked("a_running_instance_accrues_its_seconds_within_a_sample")

        export = session.json("usage", "export")
        assert {"buckets", "closed_before", "next"} <= export.keys(), export
        text = metrics(session)
        assert 'capsid_instances{project="metered",state="running"} 1' in text, text
        assert 'capsid_usage_milli{project="metered",meter="instance_seconds"}' in text
        assert "capsid_api_requests_total{" in text
        checked("the_export_and_metrics_endpoint_answer")

        session.command(
            "profile", "set", "trial", "--budget", "instance_seconds=60/day"
        )
        session.refused(
            *metered,
            "run",
            "-d",
            "--name",
            "second",
            "--prepared",
            args.prepared,
            contains="budget",
        )
        assert observed("running"), "a budget that refuses stopped running work"
        checked("a_spent_budget_refuses_new_work")

        # A tenant's own budget applies on top of its profile's.
        session.command(
            *metered,
            "project",
            "restrict",
            "--budget",
            "instance_seconds=60/day:stop",
        )

        def suspended():
            time.sleep(1)
            project = session.json("project", "inspect", "metered")["project"]
            return project.get("suspension")

        session.wait(suspended, 150)
        suspension = session.json("project", "inspect", "metered")["project"][
            "suspension"
        ]
        assert "under its restriction" in suspension["reason"], suspension
        session.wait(lambda: observed("stopped"), 120)
        assert 'capsid_project_suspended{project="metered"} 1' in metrics(session)
        checked("a_budget_that_stops_suspends_the_project")

        session.command("profile", "set", "trial", "--clear-budgets")
        session.command(*metered, "project", "restrict", "--clear-budgets")
        resumed = session.json("project", "resume", "metered")
        assert resumed["changed"] == ["app"], resumed
        session.wait(lambda: observed("running"), 120)
        checked("resume_starts_what_the_budget_stopped")
        report.succeed()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("--all-projects", "ps"):
                    session.command("--all-projects", "stop", instance["id"])
                    session.command("--all-projects", "rm", instance["id"])
                session.wait(lambda: not session.json("--all-projects", "ps"), 60)
        except Exception:
            report.fail()
            raise
        finally:
            session.stop_daemon()
            report.save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
