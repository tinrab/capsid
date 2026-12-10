#!/usr/bin/env python3
"""Run hostile code in Capsid instances and check that the host stays out of reach.

With `--runtime gvisor` (the default), every containment check must pass.
With `--runtime docker`, the run documents what a plain container exposes and
exits 0. The suite runs jailed as root and unjailed otherwise; unjailed, nothing
on the host bounds processes and memory, so those checks are left out.
"""

import json
import os
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import CliSession

IMAGE = "docker.io/library/python:3.13-alpine"
CHECKS = REPO / "scripts/containment_checks.py"
UNBOUNDED = 42


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--runtime", choices=["docker", "gvisor"], default="gvisor")
    args = parser.parse_args()
    gvisor = args.runtime == "gvisor"
    jailed = os.geteuid() == 0
    with suite(
        args, "capsid-gvisor-", requires=None, runtime=args.runtime, jailed=jailed
    ) as report:
        root = report.root / "state"
        root.mkdir(mode=0o700)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            diagnostic_unjailed=not jailed,
            guest_assets=args.assets,
            daemon_args=[] if gvisor else ["--docker-socket", args.docker_socket],
        )
        report.defer(session.stop_daemon)
        program = CHECKS.read_text()
        # Each entry records one containment check and whether it held.
        results = report.checks

        @report.defer
        def print_results():
            for result in results:
                print(
                    f"{'PASS' if result['ok'] else 'FAIL'}: {result['check']} ({result['detail']})",
                    flush=True,
                )

        def run(*argv, detach=False):
            return session.execute(
                "run",
                "--runtime",
                args.runtime,
                "--egress",
                "none",
                "--memory-mib",
                "256",
                *(["-d"] if detach else ["--rm"]),
                *argv,
                expected=None,
                timeout=600,
            )

        session.start()
        session.command("pull", "--runtime", args.runtime, IMAGE, timeout=600)
        run("--name", "canary", IMAGE, "--", "sleep", "3600", detach=True)
        static = run(IMAGE, "--", "python", "-c", program, "static")
        assert static.returncode == 0, static
        for line in static.stdout.splitlines():
            if line.startswith("{"):
                results.append(json.loads(line))
        limits = [
            ("processes", "process_count_is_bounded"),
            ("memory", "memory_is_bounded"),
        ]
        if gvisor and not jailed:
            limits = []
        for mode, name in limits:
            outcome = run(IMAGE, "--", "python", "-c", program, mode)
            results.append(
                {
                    "check": name,
                    "ok": outcome.returncode != UNBOUNDED,
                    "detail": f"exit {outcome.returncode}",
                }
            )
        serving = session.execute(
            "exec", "canary", "--", "echo", "alive", expected=None, timeout=60
        )
        results.append(
            {
                "check": "other_instances_keep_running",
                "ok": serving.stdout.strip() == "alive",
                "detail": serving.stdout.strip() or serving.stderr.strip(),
            }
        )
        session.command("stop", "canary", timeout=120)
        session.command("rm", "canary", timeout=120)
        failed = [result["check"] for result in results if not result["ok"]]
        if gvisor and failed:
            raise AssertionError(f"containment failed: {', '.join(failed)}")
        report.succeed()


if __name__ == "__main__":
    main()
