#!/usr/bin/env python3
"""Run hostile code in Capsid instances and check that the host stays out of reach.

With `--isolation gvisor` (the default), every containment check must pass.
With `--isolation standard`, the run documents what a plain `runc` container
exposes and exits 0.
"""

import json
import sys
from pathlib import Path

import scratch
from acceptance_arguments import REPO, suite_parser
from acceptance_report import Report
from cli_session import CliSession

IMAGE = "docker.io/library/python:3.13-alpine"
CHECKS = REPO / "scripts/containment_checks.py"
UNBOUNDED = 42


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--isolation", choices=["standard", "gvisor"], default="gvisor")
    parser.add_argument("--gvisor-runtime", default="runsc")
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    gvisor = args.isolation == "gvisor"
    base = Path(scratch.mkdtemp(prefix="capsid-gvisor-", default_dir="/var/tmp"))
    root = base / "state"
    root.mkdir(mode=0o700)
    session = CliSession(
        args.capsid,
        root,
        args.report_dir,
        diagnostic_unjailed=True,
        guest_assets=args.assets,
        daemon_args=[
            "--docker-socket",
            args.docker_socket,
            *(["--gvisor-runtime", args.gvisor_runtime] if gvisor else []),
        ],
    )
    program = CHECKS.read_text()
    report = Report(args.report_dir, capsid=session.capsid, isolation=args.isolation)
    # Each entry records one containment check and whether it held.
    results = report.checks
    completed = False

    def run(*argv, detach=False):
        return session.execute(
            "run",
            "--runtime",
            "docker",
            "--isolation",
            args.isolation,
            "--egress",
            "none",
            "--memory-mib",
            "256",
            *(["-d"] if detach else ["--rm"]),
            *argv,
            expected=None,
            timeout=600,
        )

    try:
        session.start()
        session.command("pull", "--runtime", "docker", IMAGE, timeout=600)
        run("--name", "canary", IMAGE, "--", "sleep", "3600", detach=True)
        static = run(IMAGE, "--", "python", "-c", program, "static")
        assert static.returncode == 0, static
        for line in static.stdout.splitlines():
            if line.startswith("{"):
                results.append(json.loads(line))
        for mode, name in [
            ("processes", "process_count_is_bounded"),
            ("memory", "memory_is_bounded"),
        ]:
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
        completed = True
    finally:
        session.stop_daemon()
        failed = [result["check"] for result in results if not result["ok"]]
        if completed and not (gvisor and failed):
            report.succeed()
        report.save()
    for result in results:
        print(
            f"{'PASS' if result['ok'] else 'FAIL'}: {result['check']} ({result['detail']})",
            flush=True,
        )
    if gvisor and failed:
        print(f"containment failed: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
