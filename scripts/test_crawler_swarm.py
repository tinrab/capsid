#!/usr/bin/env python3
"""Run a browser-agent swarm on real public websites.

A coordinator sandbox starts headless-Chromium crawler workers as its children
through the guest protocol, and they report through ledgers. The daemon runs
in a disposable user and network namespace, where it may manage guest public
egress; slirp4netns gives that namespace the host's internet access.

Build the image first with `just fixtures`, which writes `fixtures/oci/crawler.oci.tar`.
With `--runtime docker`, sandboxes are containers that reach websites through
the egress proxy on their loopback.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

import scratch
from acceptance_arguments import REPO, suite_parser
from acceptance_network import namespaced
from acceptance_process import process, remember, wait_until
from acceptance_report import Report
from cli_session import CliSession
from cluster_fixture import enroll
from guest_images import digest
from host_prerequisites import block, prerequisites

URLS = [
    "https://example.com",
    "https://www.wikipedia.org",
    "https://www.rust-lang.org",
    "https://www.python.org",
    "https://news.ycombinator.com",
    "https://lobste.rs",
    "https://docs.rs",
    "https://www.kernel.org",
]


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument(
        "--image", type=Path, default=REPO / "fixtures/oci/crawler.oci.tar"
    )
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--pages", type=int, default=1, help="load each site this many times"
    )
    parser.add_argument(
        "--leads",
        type=int,
        default=0,
        help="start this many team leads, each starting --workers crawlers",
    )
    parser.add_argument(
        "--kill-worker",
        action="store_true",
        help="kill one crawler VM after the first report and require the swarm to finish",
    )
    parser.add_argument(
        "--enrolled",
        action="store_true",
        help="run the swarm on an enrolled worker instead of the controller",
    )
    parser.add_argument(
        "--runtime", choices=["firecracker", "docker"], default="firecracker"
    )
    parser.add_argument(
        "--docker-socket", type=Path, default=Path("/var/run/docker.sock")
    )
    parser.add_argument(
        "--isolation", choices=["standard", "gvisor"], default="standard"
    )
    parser.add_argument(
        "--jailed",
        action="store_true",
        help="run as real root with the jailer; only the network is private",
    )
    parser.add_argument("--gvisor-runtime", default="runsc")
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.inside:
        return swarm(args)
    if args.jailed and os.geteuid() != 0:
        parser.error("--jailed needs real root, as in the test VM")
    if reason := prerequisites(not args.jailed):
        return block(reason)
    if shutil.which("slirp4netns") is None:
        return block("missing slirp4netns; enter nix develop")
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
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
            "--workers",
            str(args.workers),
            "--pages",
            str(args.pages),
            "--leads",
            str(args.leads),
            *(["--kill-worker"] if args.kill_worker else []),
            *(["--enrolled"] if args.enrolled else []),
            *(["--jailed"] if args.jailed else []),
            "--runtime",
            args.runtime,
            "--docker-socket",
            str(args.docker_socket),
            "--isolation",
            args.isolation,
            "--gvisor-runtime",
            args.gvisor_runtime,
            "--report-dir",
            str(args.report_dir.resolve()),
        ],
        map_root=not args.jailed,
    )
    inside = subprocess.Popen(argv, env=env)
    # Give the namespace the host's internet through a user-mode network stack.
    time.sleep(1)
    slirp = subprocess.Popen(
        [
            "slirp4netns",
            "--configure",
            "--mtu=65520",
            "--disable-host-loopback",
            str(inside.pid),
            "tap0",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        return inside.wait()
    finally:
        slirp.terminate()
        slirp.wait(timeout=10)


def swarm(args):
    wait_until(
        lambda: (
            not subprocess.run(
                ["ip", "route", "get", "1.1.1.1"], capture_output=True
            ).returncode
        ),
        30,
        0.2,
        description="the namespace's route to the internet",
    )
    Path("/proc/sys/net/ipv4/ip_forward").write_text("1\n")
    root = Path(scratch.mkdtemp(prefix="capsid-swarm-", default_dir="/var/tmp"))
    docker = args.runtime == "docker"
    docker_args = [
        "--docker-socket",
        args.docker_socket,
        *(
            ["--gvisor-runtime", args.gvisor_runtime]
            if args.isolation == "gvisor"
            else []
        ),
    ]
    session = CliSession(
        args.capsid,
        root,
        args.report_dir,
        not args.jailed,
        args.assets,
        default_egress=None,
        daemon_args=docker_args if docker else (),
    )
    # VMs run where the worker keeps its state.
    # Jailed VM sockets live below the state directory; keep it short.
    execution = root / "w" if args.enrolled else root
    worker = None
    identities = {}
    timings = {}
    clean = False
    # A worker loss needs enough pages that the swarm is still working.
    pages = max(args.pages, 3) if args.kill_worker else args.pages
    urls = (
        [f"{url}/?capsid={n}" for n in range(pages) for url in URLS]
        if pages > 1
        else URLS
    )
    report = Report(
        args.report_dir,
        capsid=session.capsid,
        urls=urls,
        workers=args.workers,
        execution="enrolled" if args.enrolled else "local",
        runtime=args.runtime,
        isolation=args.isolation,
        leads=args.leads,
        timings=timings,
        image_sha256=digest(args.image),
    )

    def timed(name, action):
        started = time.monotonic()
        result = action()
        timings[name] = round(time.monotonic() - started, 2)
        print(f"{name}: {timings[name]}s", flush=True)
        return result

    def entries(ledger):
        output = session.command("ledger", "read", ledger)
        return [json.loads(line) for line in output.splitlines() if line.strip()]

    timelines, watching = {}, threading.Event()

    def watch():
        """Keep crawler start timelines: their attempts are removed with them."""
        while not watching.wait(0.2):
            for path in (execution / "attempts").glob("*/startup.json"):
                try:
                    config = json.loads((path.parent / "supervisor.json").read_bytes())
                    timeline = json.loads(path.read_bytes())
                except (FileNotFoundError, json.JSONDecodeError):
                    continue
                replica = (
                    config.get("spec", {})
                    .get("environment", {})
                    .get("CAPSID_REPLICA", "")
                )
                if replica.startswith("crawlers-"):
                    timelines[replica] = timeline

    threading.Thread(target=watch, daemon=True).start()
    try:
        session.start()
        if args.enrolled:
            worker = enroll(
                session,
                root,
                execution,
                args.report_dir,
                worker_args=(
                    [*docker_args, "--guest-assets", args.assets] if docker else ()
                ),
                diagnostic_unjailed=not args.jailed,
            )
        timed(
            "image_import",
            lambda: session.command(
                "image",
                "import",
                "--runtime",
                args.runtime,
                "--name",
                "crawler",
                args.image,
                timeout=900,
            ),
        )
        for name in ("tasks", "claims", "reports"):
            session.command("ledger", "create", name)
        if args.leads:
            # Each lead runs on 1 vCPU and 256 MiB and starts its own crawlers.
            command = ["coordinate-tree", "crawler", str(args.leads), str(args.workers)]
            cpu = args.leads * (1 + args.workers)
            memory = args.leads * (256 + 1024 * args.workers)
        else:
            command = ["coordinate", "crawler", str(args.workers)]
            cpu, memory = args.workers, args.workers * 1024
        definition = root / "coordinator.toml"
        definition.write_text(
            'name = "coordinator"\nkind = "job"\nimage = "crawler"\n'
            f'runtime = "{args.runtime}"\nisolation = "{args.isolation}"\n'
            f"argv = {json.dumps(['python', '/app/crawler.py', *command, *urls])}\n"
            'egress = "public"\n'
            'ledgers = [{ name = "tasks", access = "append" }, '
            '{ name = "claims", access = "append" }, { name = "reports", access = "append" }]\n'
            f'children = {{ max = 1, vcpus = {cpu}, memory_mib = {memory}, images = ["crawler"] }}\n\n'
            "[resources]\nvcpus = 1\nmemory_mib = 256\nwritable_mib = 128\n\n"
            "[job]\ntimeout_ms = 900000\n"
            + ('\n[placement]\nmode = "cluster"\n' if args.enrolled else "")
        )
        if args.kill_worker:
            started = time.monotonic()
            session.command("deploy", "-d", definition)

            def busy():
                """A crawler that won a task it has not reported yet."""
                winners = {}
                for claim in entries("claims"):
                    winners.setdefault(claim["data"]["task"], claim["data"]["worker"])
                reported = {entry["data"]["task"] for entry in entries("reports")}
                pending = [w for t, w in winners.items() if t not in reported]
                return pending[0] if pending else None

            killed = kill_crawler(execution, session.wait(busy, 300), docker)
            report["killed"] = killed
            print(f"killed {killed['name']}", flush=True)

            def finished():
                job = session.json("workload", "inspect", "coordinator")
                state = (job.get("job") or {}).get("state", {})
                return job["job"] if state.get("kind") == "finished" else None

            run = {"job_submission": session.wait(finished, 600)}
            timings["swarm"] = round(time.monotonic() - started, 2)
        else:
            run = timed(
                "swarm",
                lambda: session.json("deploy", definition, timeout=1000),
            )
        remember(execution, identities, ("attempts",))
        report["run"] = run
        coordinator = session.json("workload", "inspect", "coordinator")
        report["coordinator_logs"] = session.command(
            "logs", coordinator["instance"]["id"]
        )[-4000:]
        reports = [entry["data"] for entry in entries("reports")]
        report["reports"] = reports
        watching.set()
        report["startup"] = startup(timelines, report["coordinator_logs"], reports)
        print(json.dumps(report["startup"], indent=1), flush=True)
        report["claims"] = len(entries("claims"))
        report["events"] = session.json(
            "events", "--kind", "workload", "--name", "coordinator"
        )
        for item in reports:
            print(
                f"{'ok ' if item['ok'] else 'ERR'} {item['url']} "
                f"{item.get('title') or item.get('error', '')[:80]!r} "
                f"{item.get('seconds', '')}s by {item['worker']}",
                flush=True,
            )
        assert sorted({item["url"] for item in reports}) == sorted(urls), reports
        assert run["job_submission"]["state"]["result"]["outcome"] == {
            "kind": "code",
            "value": 0,
        }, run

        def crawlers_gone():
            return all(
                not entry["name"].startswith(("crawlers-", "leads-"))
                or entry["state"]["kind"] == "removed"
                for entry in session.json("workload", "ls")
            )

        session.wait(crawlers_gone, 120)
        for workload in session.json("workload", "ls"):
            session.command("workload", "rm", workload["id"])
        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: all(not process(r) for r in identities.values()), 60)
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        if worker is not None:
            worker.terminate()
            worker.wait(timeout=30)
        session.stop_daemon()
        if clean:
            report.succeed(diagnostic=not args.jailed)
        report["state_root"] = None if clean else str(root)
        report.save()
        if clean:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    return 0 if clean else 1


def startup(timelines, logs, reports):
    """Seconds from the coordinator's spawn to each stage of each crawler's start."""
    summary = next(
        (json.loads(line) for line in logs.splitlines() if line.startswith("{")), {}
    )
    spawned = summary.get("spawned")
    if spawned is None:
        return {}
    # Supervisor timelines use the boot clock; reports use wall time.
    offset = time.time() - time.clock_gettime(time.CLOCK_BOOTTIME)
    stages = {}
    for replica, timeline in timelines.items():
        stages[replica] = {
            name: round(timeline[name]["ms"] / 1000 + offset - spawned, 2)
            for name in (
                "preparation_started",
                "files_ready",
                "runtime_started",
                "management_ready",
            )
            if timeline.get(name)
        }
    for item in reports:
        stage = stages.setdefault(item["worker"], {})
        stage["process_started"] = round(item["worker_started"] - spawned, 2)
        stage["first_report"] = min(
            stage.get("first_report", 1e9), round(item["reported"] - spawned, 2)
        )
    return stages


def kill_crawler(root, replica, docker):
    """SIGKILL the VMM or container of the running crawler `replica`."""
    for path in sorted((root / "attempts").glob("*/status.json")):
        status = json.loads(path.read_bytes())
        config = json.loads((path.parent / "supervisor.json").read_bytes())
        environment = config.get("spec", {}).get("environment", {})
        if (
            environment.get("CAPSID_REPLICA") == replica
            and status.get("runtime", {}).get("kind") == "running"
        ):
            if docker:
                subprocess.run(
                    ["docker", "kill", f"capsid-{config['instance']}"],
                    capture_output=True,
                    check=True,
                    timeout=30,
                )
            else:
                os.kill(status["runtime"]["process"]["pid"], signal.SIGKILL)
            return {"name": replica, "attempt": path.parent.name}
    raise RuntimeError(f"crawler {replica} is not running")


if __name__ == "__main__":
    raise SystemExit(main())
