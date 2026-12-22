#!/usr/bin/env python3
"""The project event stream on one host.

`capsid events --follow`, started before a deploy, prints the service's
creation, its replicas binding, a scale, a new revision with its rollout, and
the removal, in order. A plain read lists the same events, `--after` resumes
without repeats, and another project reads none of them.
"""

import json
import subprocess

from acceptance_arguments import suite_parser
from acceptance_process import stop
from acceptance_suite import suite
from cli_session import CliSession, details
from manifest import write_manifest


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def deploy(replicas, release):
            spec = {
                "name": "web",
                "kind": "service",
                "image": "base",
                "entrypoint": "",
                "egress": "none",
                "replicas": replicas,
                "argv": ["/bin/sh", "-c", "touch /ready; sleep 3600"],
                "readiness": {"kind": "file", "path": "/ready"},
                "environment": {"RELEASE": release},
                "resources": {"memory_mib": 128, "writable_mib": 64},
            }
            session.command("deploy", write_manifest(report.root, spec))

        def events(*extra):
            return session.json("events", "--kind", "workload", "--name", "web", *extra)

        session.start()
        session.import_image(args.layout, "base")

        output = report.directory / "follow.jsonl"
        with output.open("w") as followed:
            follower = subprocess.Popen(
                [
                    *(session.capsid, "--socket", session.socket_path, "--json"),
                    *("events", "--follow", "--kind", "workload", "--name", "web"),
                ],
                stdout=followed,
                stderr=subprocess.STDOUT,
                env=session.environment,
            )
        report.defer(stop, follower)

        deploy(2, "first")
        session.command("scale", "web", "--replicas", 1)
        deploy(1, "second")
        session.command("workload", "rm", "web")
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
        report.check(
            "a service lists its creation, replicas, scale, rollout, and removal"
        )

        def caught_up():
            lines = output.read_text().splitlines()
            return len(lines) >= len(listed) and lines

        lines = session.wait(caught_up, 30)
        streamed = [json.loads(line) for line in lines]
        assert [event["sequence"] for event in streamed] == sequences, streamed
        report.check("--follow prints each event as it commits")

        middle = sequences[len(sequences) // 2]
        resumed = events("--after", middle)
        assert [event["sequence"] for event in resumed] == [
            sequence for sequence in sequences if sequence > middle
        ], resumed
        report.check("--after resumes without repeats")

        session.command("project", "create", "other")
        assert session.json("--project", "other", "events") == []
        everything = session.json("events")
        assert all(event["project_name"] == "default" for event in everything)
        assert {event["kind"] for event in everything} >= {"workload", "instance"}
        report.check("another project reads none of the events")
        report.succeed()


if __name__ == "__main__":
    main()
