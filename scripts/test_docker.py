#!/usr/bin/env python3
"""Run instances in Docker containers through the Cell CLI and daemon."""

import argparse
import json
import subprocess
import sys
from pathlib import Path

import scratch
from cli_session import CliSession

REPO = Path(__file__).resolve().parent.parent
IMAGE = "docker.io/library/alpine:3.22"


def containers():
    """Names of Cell containers on this Docker host."""
    output = subprocess.run(
        [
            "docker",
            "ps",
            "--all",
            "--filter",
            "label=cell.instance",
            "--format",
            "{{.Names}}",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return set(output.split())


def run(session, *argv, expected=0, timeout=300):
    return session.execute(
        "run",
        "--runtime",
        "docker",
        "--egress",
        "none",
        *argv,
        expected=expected,
        timeout=timeout,
    )


def inspect(session, name):
    return json.loads(session.command("inspect", name))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    before = containers()
    # Docker bind-mounts state below this root, so the daemon must see it.
    root = Path(scratch.mkdtemp(prefix="cell-docker-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        diagnostic_unjailed=True,
        guest_assets=args.assets,
        daemon_args=["--docker-socket", args.docker_socket],
    )
    checks = []

    def check(name):
        checks.append(name)
        print(f"PASS: {name}", flush=True)

    try:
        session.start()
        session.command("pull", "--runtime", "docker", IMAGE, timeout=600)
        check("image_pulls_and_loads_into_docker")

        result = run(
            session,
            "--rm",
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            "echo hello; exit 3",
            expected=None,
        )
        assert result.returncode == 3, result
        assert "hello" in result.stdout, result
        check("run_reports_output_and_exit_code")
    finally:
        session.stop_daemon()
        leaked = containers() - before
        if leaked:
            subprocess.run(["docker", "rm", "-f", *leaked], check=False)
        (args.report_dir / "report.json").write_text(
            json.dumps(
                {"checks": checks, "leaked_containers": sorted(leaked)}, indent=2
            )
            + "\n"
        )
    return 0 if not leaked else 1


if __name__ == "__main__":
    sys.exit(main())
