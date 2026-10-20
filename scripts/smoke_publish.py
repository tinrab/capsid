#!/usr/bin/env python3
"""Cold-run pinned public nginx, publish HTTP, and retain a stream across daemon loss."""

import argparse
import hashlib
import http.client
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import available, unused_port
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
REFERENCE = "docker.io/library/nginx@sha256:892bb2152464f0c5d8972593a5f5afaf8054552580b699d95f8ff4af08c2d33d"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--reference", default=REFERENCE)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-pn-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "reference": args.reference,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "host_kernel": os.uname().release,
    }
    checks, clean, connection = report["checks"], False, None
    try:
        session.start()
        port = unused_port()
        started = time.monotonic()
        result = subprocess.run(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "run",
                "-d",
                "--name",
                "web",
                "--request-id",
                str(uuid.uuid4()),
                "--memory-mib",
                "256",
                "--writable-mib",
                "64",
                "-p",
                f"{port}:80",
                args.reference,
            ],
            capture_output=True,
            text=True,
            timeout=420,
            env=session.environment,
        )
        report["cold_run_seconds"] = time.monotonic() - started
        report["run_stdout"], report["run_stderr"] = result.stdout, result.stderr
        assert result.returncode == 0, result.stderr
        checks.append(
            "single_run_acquires_prepares_and_launches_public_nginx_with_tcp_publication"
        )
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)

        def request():
            connection.request("GET", "/")
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200 and b"nginx" in body.lower(), (
                response.status,
                body,
            )
            return {
                "status": response.status,
                "server": response.getheader("Server"),
                "body_sha256": hashlib.sha256(body).hexdigest(),
                "bytes": len(body),
            }

        report["http"] = session.wait(request, timeout=20)
        checks.append("published_http_returns_real_nginx_default_page")
        report["dev_stdio"] = session.command(
            "exec",
            "web",
            "--",
            "/bin/sh",
            "-c",
            "ls -l /dev/fd /dev/stdin /dev/stdout /dev/stderr",
        )

        def access_logged():
            report["logs"] = session.command("logs", "web")
            return "GET / HTTP/" in report["logs"]

        session.wait(access_logged)
        checks.append("nginx_access_logs_are_captured_from_application_stdout")
        instance = session.inspect("web")
        report["instance"] = instance
        status_path = root / "attempts" / instance["attempt"] / "status.json"
        before = json.loads(status_path.read_bytes())
        connected = connection.sock
        assert connected is not None
        session.crash_daemon()
        assert request() == report["http"]
        assert connection.sock is connected, (
            "existing HTTP connection must survive daemon death"
        )
        session.start()
        after = json.loads(status_path.read_bytes())
        assert (
            after["vmm"] == before["vmm"]
            and after["supervisor"] == before["supervisor"]
        )
        assert request() == report["http"] and connection.sock is connected
        checks.append(
            "existing_keepalive_stream_and_vmm_survive_daemon_loss_and_restart"
        )
        connection.close()
        session.command("stop", "web")
        session.command("rm", "web")
        available(port)
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append(
            "stop_removal_and_collection_release_listener_and_owned_resources"
        )
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        if connection is not None:
            connection.close()
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["state_root"] = str(root) if not clean else None
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm VM termination before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} public nginx cold-run and TCP publication checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
