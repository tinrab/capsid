#!/usr/bin/env python3
"""The project event stream on one host.

`capsid events --follow`, started before a deploy, prints the service's
creation, its replicas binding, a scale, a new revision with its rollout, and
the removal, in order. A plain read lists the same events, `--after` resumes
without repeats, and another project reads none of them.
"""

import json
import shutil
import subprocess
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block, prerequisites


def details(events, kind):
    return [
        detail
        for event in events
        for detail in event.get("details", [])
        if detail["kind"] == kind
    ]


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "prepared", "diagnostic-unjailed"
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    # Short enough for the guest channel sockets of a jailed attempt.
    root = Path(scratch.mkdtemp(prefix="capsid-e-", default_dir="/var/tmp"))
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        args.capsid.resolve(),
        state,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    report = Report(output, capsid=session.capsid)
    checked = report.checked
    manifest = root / "web.toml"
    follower = None

    def write(replicas, release):
        manifest.write_text(
            'name = "web"\nkind = "service"\ntemplate = "base"\negress = "none"\n'
            f"replicas = {replicas}\n"
            'argv = ["/bin/sh", "-c", "touch /ready; sleep 3600"]\n'
            'readiness = { kind = "file", path = "/ready" }\n'
            f'[environment]\nRELEASE = "{release}"\n'
            "[resources]\nmemory_mib = 128\nwritable_mib = 64\n"
        )

    def events(*extra):
        return session.json("events", "--kind", "workload", "--name", "web", *extra)

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "base",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--",
            "/bin/sh",
            "-c",
            "sleep 600",
            timeout=300,
        )
        session.command("stop", "base", timeout=120)
        session.json("template", "create", "base", "--from", "base", timeout=300)
        session.command("rm", "base", timeout=120)

        followed = (output / "follow.jsonl").open("w")
        follower = subprocess.Popen(
            [
                str(session.capsid),
                "--socket",
                str(session.socket_path),
                "--json",
                "events",
                "--follow",
                "--kind",
                "workload",
                "--name",
                "web",
            ],
            stdout=followed,
            stderr=subprocess.STDOUT,
            env=session.environment,
        )

        write(2, "first")
        session.command("deploy", manifest, timeout=300)
        session.command("scale", "web", "--replicas", 1, timeout=300)
        write(1, "second")
        session.command("deploy", manifest, timeout=300)
        session.command("workload", "rm", "web", timeout=300)
        session.wait(lambda: events()[-1]["state"] == "removed", 120)

        listed = events()
        sequences = [event["sequence"] for event in listed]
        assert sequences == sorted(set(sequences)), sequences
        changes = [event["change"] for event in listed]
        assert changes[0] == "created" and changes[-1] == "removed", changes
        assert len(details(listed, "replica_bound")) >= 3, listed
        assert {"kind": "replicas", "replicas": 1} in details(listed, "replicas")
        assert details(listed, "revision"), listed
        phases = [detail["phase"] for detail in details(listed, "rollout")]
        assert "succeeded" in phases, phases
        checked("a_service_lists_its_creation_replicas_scale_rollout_and_removal")

        def caught_up():
            lines = (output / "follow.jsonl").read_text().splitlines()
            return len(lines) >= len(listed) and lines

        lines = session.wait(caught_up, 30)
        streamed = [json.loads(line) for line in lines]
        assert [event["sequence"] for event in streamed] == sequences, streamed
        checked("follow_prints_each_event_as_it_commits")

        middle = sequences[len(sequences) // 2]
        resumed = events("--after", middle)
        assert [event["sequence"] for event in resumed] == [
            sequence for sequence in sequences if sequence > middle
        ], resumed
        checked("after_resumes_without_repeats")

        session.command("project", "create", "other")
        assert session.json("--project", "other", "events") == []
        everything = session.json("events")
        assert all(event["project_name"] == "default" for event in everything)
        assert {event["kind"] for event in everything} >= {"workload", "instance"}
        checked("another_project_reads_none_of_them")
        report.succeed()
    finally:
        if follower is not None:
            follower.terminate()
            follower.wait(timeout=30)
        session.stop_daemon()
        report.save()
        if report.passed:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
