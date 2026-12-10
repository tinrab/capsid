#!/usr/bin/env python3
"""Run the crawler example on two workers, and lose one of them in the middle.

The agent calls a browser function for each page of the local sites. The
cluster starts sandboxes for the calls, moves the calls of the lost worker to
the other one, and has no sandbox left when the report is written.

Build the image first with `just fixtures`, which writes `fixtures/oci/crawler.oci.tar`.
Everything runs in a disposable user and network namespace, where the workers
may manage the public egress of their guests.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_network import namespaced
from acceptance_process import kill, wait_until
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint
from guest_images import digest
from host_prerequisites import block, prerequisites
from local_internet import DNS, PAGES, LocalInternet, site, title

EXAMPLE = REPO / "examples/crawler/crawler.py"
SITES = 8
VISITS = SITES * (1 + PAGES)
# The worker goes while it has calls and most pages are still to come.
QUEUED_AT_LOSS = 20
RUNNING_AT_LOSS = 4
FROZEN_SECONDS = 12


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument(
        "--image", type=Path, default=REPO / "fixtures/oci/crawler.oci.tar"
    )
    parser.add_argument(
        "--jailed",
        action="store_true",
        help="run as real root with the jailer; only the network is private",
    )
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.inside:
        return swarm(args)
    if args.jailed and os.geteuid() != 0:
        parser.error("--jailed needs real root, as in the test VM")
    if reason := prerequisites(not args.jailed):
        return block(reason)
    argv, env = namespaced(
        __file__,
        [
            "--inside",
            "--capsid",
            str(args.capsid.resolve()),
            "--assets",
            str(args.assets.resolve()),
            "--image",
            str(args.image.resolve()),
            *(["--jailed"] if args.jailed else []),
            "--report-dir",
            str(args.report_dir.resolve()),
        ],
        map_root=not args.jailed,
    )
    return subprocess.run(argv, env=env, check=False).returncode


def swarm(args):
    with suite(args, "cswarm", unjailed=not args.jailed, requires=None) as report:
        report["image_sha256"] = digest(args.image)
        internet = LocalInternet(report.directory / "internet.log")
        report.defer(internet.close)
        session = CliSession(
            args.capsid,
            report.root,
            report.directory,
            not args.jailed,
            args.assets,
            default_egress=None,
            worker=False,
        )
        cluster = Cluster(report, session, 2, cpus=4)
        session.start()
        session.initialize_cluster(free_endpoint())
        options = {
            "unjailed": not args.jailed,
            "arguments": ["--dns-upstream", DNS, "--guest-assets", args.assets],
        }
        for index in range(2):
            cluster.join(index)
            cluster.start(index, **options)
        session.command("image", "import", "--name", "crawler", args.image, timeout=900)
        crawl(report, session, cluster, options)
        report.succeed(diagnostic=not args.jailed)


def crawl(report, session, cluster, options):
    # The example talks to whichever daemon `capsid` does.
    command = report.root / "capsid"
    command.write_text(
        f'#!/bin/sh\nexec "{session.capsid}" --socket "{session.socket_path}" "$@"\n'
    )
    command.chmod(0o700)
    subprocess.run(
        [sys.executable, EXAMPLE, "deploy"],
        env={
            **session.environment,
            "CAPSID": str(command),
            "PYTHONPATH": str(REPO / "sdk/python"),
        },
        check=True,
        timeout=300,
    )
    assert session.json("ps") == []
    report.check("a deployed crawler holds no sandbox")

    started = time.monotonic()
    call = session.command(
        "function",
        "call",
        "--detach",
        "crawler-research",
        json.dumps([site(number) for number in range(SITES)]),
        "--arg",
        f"pages={PAGES}",
    ).strip()
    timeline = report["timeline"] = []

    def top():
        """How many sandboxes of the browser function each worker runs."""
        seen = session.json("top")
        browsers = next(
            (group for group in seen["groups"] if group["name"] == "crawler-visit"),
            {"workers": {}},
        )
        running = {
            node: held["starting"] + held["running"]
            for node, held in browsers["workers"].items()
        }
        timeline.append(
            {
                "seconds": round(time.monotonic() - started, 1),
                "sandboxes": running,
                "calls": browsers.get("calls"),
                "waiting": browsers.get("waiting", 0),
                "offline": browsers.get("offline", 0),
            }
        )
        return running

    def swarming():
        running = top()
        calls = timeline[-1]["calls"] or {"queued": 0, "running": 0}
        return (
            set(running) == set(cluster.nodes)
            and calls["queued"] >= QUEUED_AT_LOSS
            and calls["running"] >= RUNNING_AT_LOSS
        )

    wait_until(swarming, 300, 0.5)
    report.check("the sandboxes of the swarm are on both workers")

    # Long enough that the workers drop their connections.
    os.kill(session.daemon.pid, signal.SIGSTOP)
    time.sleep(FROZEN_SECONDS)
    os.kill(session.daemon.pid, signal.SIGCONT)

    worker = cluster.workers[0]
    worker.daemon.kill()
    worker.daemon.wait()
    for path in (worker.root / "attempts").glob("*/status.json"):
        status = json.loads(path.read_bytes())
        if status.get("runtime", {}).get("kind") == "running":
            kill(status["runtime"]["process"])
    report["lost_at"] = round(time.monotonic() - started, 1)

    def finished():
        top()
        calls = session.json("function", "inspect", "crawler-research")["calls"]
        return calls[0] if calls[0]["state"]["kind"] == "finished" else None

    ended = wait_until(finished, 900, 1)
    assert not ended.get("errors"), ended
    report.check("the agent waits while the controller answers nothing")
    assert any(entry["offline"] for entry in timeline), timeline
    report["seconds"] = round(time.monotonic() - started, 1)
    text = session.command("function", "result", call)
    (report.directory / "report.md").write_text(text)
    print(text, flush=True)
    assert text.startswith(f"# {VISITS} pages of {SITES} sites"), text
    missing = [
        title(number, page)
        for number in range(SITES)
        for page in range(PAGES + 1)
        if f"> {title(number, page)} (" not in text
    ]
    assert not missing, missing
    report.check("the report has every page, also those of the lost worker")

    def gone():
        return cluster.workers[1].node not in top()

    wait_until(gone, 120, 1)
    cluster.start(0, **options)
    session.wait(lambda: session.json("ps") == [], 180)
    seen = session.json("top")
    assert seen["groups"] == [], seen
    assert all(entry["held"]["vcpus"] == 0 for entry in seen["workers"]), seen
    report.check("no sandbox is left, also on the worker that came back")


if __name__ == "__main__":
    raise SystemExit(main())
