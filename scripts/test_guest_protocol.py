#!/usr/bin/env python3
"""Run the guest protocol examples in real VMs.

The image comes from `just build-ledger-image`.
"""

import json
import tomllib

from acceptance_arguments import LEDGER_IMAGE, suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from guest_images import digest
from host_prerequisites import runtime
from manifest import write_manifest
from node_observer import NodeObserver
from repository import REPO

EXAMPLES = REPO / "examples/ledgers"
IMAGE = "ledger-examples"


class Examples:
    """The daemon, the image of the examples, and the jobs that run in it."""

    def __init__(self, report, session, runtime):
        self.report = report
        self.session = session
        self.runtime = runtime

    def example(self, name):
        return tomllib.loads((EXAMPLES / f"{name}.toml").read_text())

    def deploy(self, spec):
        manifest = write_manifest(self.report.root, {"runtime": self.runtime, **spec})
        self.session.command("deploy", manifest)

    def finished(self, name):
        """Wait for the job `name` to succeed, and return what it wrote."""
        run = self.session.json("workload", "wait", name)
        workload = self.session.json("workload", "inspect", name)
        output = self.session.command("logs", workload["instance"]["id"])
        outcome = run["state"]["result"]["outcome"]
        assert outcome == {"kind": "code", "value": 0}, (run, output)
        return output

    def entries(self, ledger):
        """The data entries of `ledger`, each with its JSON data decoded."""
        output = self.session.command("--json", "ledger", "read", ledger)
        lines = [json.loads(line) for line in output.splitlines() if line.strip()]
        return [
            dict(entry, data=json.loads(entry["data"]))
            for entry in lines
            if entry.get("kind") == "data"
        ]


def resumes_a_session(examples):
    report, session = examples.report, examples.session
    examples.deploy(examples.example("session"))
    first = examples.entries("session")
    assert [entry["data"]["step"] for entry in first] == [1, 2, 3, 4, 5], first
    session.command("workload", "retry", "session", "-d")
    examples.finished("session")
    resumed = examples.entries("session")
    steps = [entry["data"]["step"] for entry in resumed]
    assert steps == list(range(1, 11)), resumed
    before, after = (
        {entry["writer"]["attempt"] for entry in half}
        for half in (resumed[:5], resumed[5:])
    )
    report.check(
        "a session resumes from its ledger in a new attempt",
        len(before) == len(after) == 1 and before != after,
    )


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "runtime", "docker-socket", image=LEDGER_IMAGE
    )
    args = parser.parse_args()
    docker = ("--docker-socket", args.docker_socket) if args.runtime == "docker" else ()
    with suite(
        args,
        requires=lambda: runtime(args.runtime, args.docker_socket),
        runtime=args.runtime,
        image_sha256=digest(args.image),
    ) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=docker,
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        session.start()
        report.defer(session.remove_everything)
        session.import_image(args.image, IMAGE, runtime=args.runtime)
        session.command("ledger", "create", "session")
        examples = Examples(report, session, args.runtime)
        resumes_a_session(examples)
        report.succeed()


if __name__ == "__main__":
    main()
