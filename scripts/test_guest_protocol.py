#!/usr/bin/env python3
"""Run the guest protocol examples in real VMs, locally or on an enrolled worker.

The image comes from `just build-ledger-image`. The swarm coordinator starts its
workers as children, which measure each item, so the scenario needs no egress.
"""

import json
import tomllib

from acceptance_arguments import LEDGER_IMAGE, suite_parser
from acceptance_suite import suite
from cli_session import CliSession, details
from cluster_fixture import Cluster
from guest_images import digest
from host_prerequisites import runtime
from manifest import write_manifest
from node_observer import NodeObserver
from repository import REPO

EXAMPLES = REPO / "examples/ledgers"
IMAGE = "ledger-examples"
ITEMS = ["https://example.com", "https://example.org", "https://example.net"]

CHATTY = """import sys
sys.path.insert(0, "/app")
import capsid
for _ in range(150):
    capsid.identity()
print("done")
"""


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


def calls_the_host_often(examples):
    # Each connection of the sandbox to its host must end.
    examples.deploy(
        {
            "name": "chatty",
            "kind": "job",
            "image": IMAGE,
            "egress": "none",
            "argv": ["python", "-c", CHATTY],
        }
    )
    examples.report.check(
        "a sandbox makes many local socket calls",
        "done" in examples.finished("chatty"),
    )


def supervises_a_child(examples):
    """A parent follows a running child's output and runs a command in it, on the
    child's worker when enrolled."""
    examples.deploy(
        {
            "name": "supervisor",
            "kind": "job",
            "image": IMAGE,
            "egress": "none",
            "argv": ["python", "/app/supervise.py", IMAGE],
            "children": {"max": 1, "vcpus": 1, "memory_mib": 256, "images": [IMAGE]},
        }
    )
    output = examples.finished("supervisor")
    summary = json.loads(
        next(line for line in output.splitlines() if line.startswith("{"))
    )
    result = summary["exec"]
    assert result["state"] == "exited", summary
    assert result["outcome"] == {"kind": "code", "value": 3}, summary
    assert result["stdout"].startswith("hello from ticker-"), summary
    assert result["stderr"] == "oops\n", summary
    for repeated in (summary["retried"], summary["status"]):
        assert repeated["outcome"] == result["outcome"], summary
        assert repeated["stdout"] == result["stdout"], summary
    examples.report.check(
        "a parent follows and runs commands in a running child",
        summary["followed"] >= 4,
    )


def coordinates_a_swarm(examples):
    report, session = examples.report, examples.session
    coordinator = examples.example("swarm-coordinator")
    # Offline workers measure each item instead of fetching it.
    coordinator["argv"] = [*coordinator["argv"][:5], *ITEMS]
    coordinator["egress"] = "none"
    coordinator["environment"] = {"SWARM_OFFLINE": "1"}
    examples.deploy(coordinator)
    tasks = {
        entry["index"]: entry["data"]["item"] for entry in examples.entries("tasks")
    }
    assert sorted(tasks.values()) == sorted(ITEMS), tasks
    winners = {}
    for claim in examples.entries("claims"):
        winners.setdefault(claim["data"]["task"], claim["data"]["worker"])
    results = examples.entries("results")
    assert sorted(result["data"]["task"] for result in results) == sorted(tasks)
    for result in results:
        task = result["data"]["task"]
        assert result["data"]["worker"] == winners[task], (result, winners)
        assert result["data"]["result"] == len(tasks[task]), result
    # Workers that boot after the tasks are done never claim one.
    report.check(
        "a coordinator spawns its workers and completes each task once",
        winners and all(name.startswith("workers-") for name in winners.values()),
    )

    def workers_gone():
        return all(
            not entry["name"].startswith("workers-")
            or entry["state"]["kind"] == "removed"
            for entry in session.json("workload", "ls")
        )

    session.wait(workers_gone, 120, description="the end of the children")
    report.check("children end with their coordinator")
    events = session.json("events", "--kind", "workload", "--name", coordinator["name"])
    report.check(
        "workload events record the coordinator binding",
        details(events, "replica_bound"),
    )
    examples.deploy(coordinator)
    report.check(
        "a coordinator that runs again replays its task appends",
        len(examples.entries("tasks")) == len(ITEMS)
        and len(examples.entries("results")) == len(results),
    )


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "runtime", "docker-socket", image=LEDGER_IMAGE
    )
    parser.add_argument("--enrolled", action="store_true")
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
            worker=not args.enrolled,
        )
        if args.enrolled:
            cluster = Cluster(report, session, 1, cpus=None)
            cluster.up(arguments=(*docker, "--guest-assets", args.assets))
        else:
            report.defer(NodeObserver(session).close)
            report.defer(session.stop_daemon)
            session.start()
        report.defer(session.remove_everything)
        session.import_image(args.image, IMAGE, runtime=args.runtime)
        for name in ("tasks", "claims", "results", "session"):
            session.command("ledger", "create", name)
        examples = Examples(report, session, args.runtime)
        resumes_a_session(examples)
        calls_the_host_often(examples)
        supervises_a_child(examples)
        coordinates_a_swarm(examples)
        report.succeed()


if __name__ == "__main__":
    main()
