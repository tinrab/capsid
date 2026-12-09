#!/usr/bin/env python3
"""Reject private networking before acquisition on a node without network privileges."""

import sqlite3
import uuid
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession


def network_privileges(unjailed):
    caps = next(
        line.split()[1]
        for line in Path("/proc/self/status").read_text().splitlines()
        if line.startswith("CapEff:")
    )
    if int(caps, 16) & ((1 << 12) | (1 << 21)) == (1 << 12) | (1 << 21):
        return "run this check without CAP_NET_ADMIN and CAP_SYS_ADMIN"
    return None


def main():
    parser = suite_parser(__doc__, "capsid")
    args = parser.parse_args()
    with suite(args, "capsid-pnc-", requires=network_privileges) as report:
        root = report.root
        session = CliSession(args.capsid, root, report.directory, True)
        report.defer(session.stop_daemon)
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
        report.check(
            "run_and_deploy_reject_unavailable_host_capability_before_acquisition_or_allocation"
        )
        report.succeed()
        print("PASS: private network host-capability rejection")


if __name__ == "__main__":
    main()
