#!/usr/bin/env python3
"""Reject private networking before acquisition on a node without network privileges."""

import argparse
import json
import shutil
import sqlite3
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    caps = next(
        line.split()[1]
        for line in Path("/proc/self/status").read_text().splitlines()
        if line.startswith("CapEff:")
    )
    if int(caps, 16) & ((1 << 12) | (1 << 21)) == (1 << 12) | (1 << 21):
        parser.error("run this check without CAP_NET_ADMIN and CAP_SYS_ADMIN")
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-pnc-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, True)
    report = {
        "result": "failed",
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "checks": [],
    }
    clean = False
    try:
        session.start()
        assert (
            json.loads(session.command("node", "inspect")).get(
                "private_network_version"
            )
            is None
        )
        network = json.loads(
            session.command("network", "create", "app", "--service", "db:5432")
        )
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
        assert session.command("ps", "--json").strip() == "[]"
        assert session.command("image", "ls", "--json").strip() == "[]"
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
        report["checks"].append(
            "run_and_deploy_reject_unavailable_host_capability_before_acquisition_or_allocation"
        )
        clean = True
    finally:
        session.stop_daemon()
        report["result"] = "pass" if clean else "failed"
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
    print("PASS: private network host-capability rejection")


if __name__ == "__main__":
    main()
