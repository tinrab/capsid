#!/usr/bin/env python3
"""Reject private networking before acquisition on a node without network privileges."""

import shutil
import sqlite3
import uuid
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_report import Report
from cli_session import CliSession


def main():
    parser = suite_parser(__doc__, "capsid")
    args = parser.parse_args()
    caps = next(
        line.split()[1]
        for line in Path("/proc/self/status").read_text().splitlines()
        if line.startswith("CapEff:")
    )
    if int(caps, 16) & ((1 << 12) | (1 << 21)) == (1 << 12) | (1 << 21):
        parser.error("run this check without CAP_NET_ADMIN and CAP_SYS_ADMIN")
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-pnc-", default_dir="/var/tmp"))
    session = CliSession(args.capsid, root, args.report_dir, True)
    report = Report(args.report_dir, capsid=session.capsid)
    clean = False
    try:
        session.start()
        assert "private_networks" not in session.json("node", "inspect").get(
            "capabilities", []
        )
        network = session.json("network", "create", "app", "--service", "db:5432")
        attachment = {"network": network["id"], "allow": ["db:5432"]}
        run = {
            "name": "unsupported",
            "image": "docker.io/library/alpine:latest",
            "private_network": attachment,
            "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
        }
        workload = {
            "name": "unsupported",
            "kind": "service",
            "image": run["image"],
            "egress": "none",
            "private_network": attachment,
        }
        for route, spec in (("/v1/runs", run), ("/v1/workloads", workload)):
            request = {
                "request_id": str(uuid.uuid4()),
                "run" if route.endswith("runs") else "spec": spec,
            }
            connection = session.send(route, request)
            try:
                response = connection.getresponse()
                body = response.read().decode()
                assert (
                    response.status >= 400
                    and "private networking requires CAP_NET_ADMIN" in body
                ), (response.status, body)
            finally:
                connection.close()
        assert session.command("--json", "ps").strip() == "[]"
        assert session.command("--json", "image", "ls").strip() == "[]"
        with sqlite3.connect(root / "controller.db") as database:
            for table in (
                "run_intents",
                "instances",
                "workloads",
                "workload_revisions",
            ):
                assert (
                    database.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
                )
        assert not list((root / "attempts").iterdir())
        report.checked(
            "run_and_deploy_reject_unavailable_host_capability_before_acquisition_or_allocation"
        )
        clean = True
    finally:
        session.stop_daemon()
        if clean:
            report.succeed()
        report["state_root"] = None if clean else str(root)
        report.save()
        if clean:
            shutil.rmtree(root)
    print("PASS: private network host-capability rejection")
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
