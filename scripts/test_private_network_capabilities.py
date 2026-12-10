#!/usr/bin/env python3
"""Hold work that needs private networking on a node without network privileges, and say why."""

import json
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
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "capsid-pnc-", requires=network_privileges) as report:
        root = report.root
        session = CliSession(
            args.capsid.resolve(), root, report.directory, True, args.assets.resolve()
        )
        report.defer(session.stop_daemon)
        session.start()
        assert "private_networks" not in session.json("node", "inspect").get(
            "capabilities", []
        )
        session.command(
            "image", "import", args.layout.resolve(), "--name", "base", timeout=300
        )
        network = session.json("network", "create", "app", "--service", "db:5432")
        manifest = root / "unsupported.toml"
        for kind in ("service", "job"):
            manifest.write_text(
                f'name = "private-{kind}"\nkind = "{kind}"\nimage = "base"\n'
                'egress = "none"\n[private_network]\n'
                f'network = "{network["id"]}"\nallow = ["db:5432"]\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            )
            session.command("deploy", "--detach", manifest)

        def held():
            listed = session.json("pending")
            return listed if len(listed) == 2 else None

        report["pending"] = session.wait(held, 30)
        for entry in report["pending"]:
            assert "CAP_NET_ADMIN" in entry["blocked"]["reason"], json.dumps(entry)
        assert session.json("ps") == []
        assert not list((root / "attempts").iterdir())
        report.check("work_waits_for_a_worker_with_network_privileges_and_says_so")

        for kind in ("service", "job"):
            session.command("workload", "rm", f"private-{kind}", timeout=60)
        session.wait(lambda: session.json("pending") == [], 30)
        report.check("removed_work_no_longer_waits")
        report.succeed()


if __name__ == "__main__":
    main()
