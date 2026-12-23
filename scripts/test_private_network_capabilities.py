#!/usr/bin/env python3
"""Hold work that needs private networking on a node without the network tools, and say why."""

import json
import os
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from manifest import write_manifest


def path_without(tool, links):
    """A search path with every program but `tool`, as links in `links`: the
    directory that has the tool may be the one that has all of them."""
    links.mkdir()
    for directory in os.environ["PATH"].split(os.pathsep):
        for program in Path(directory).glob("*"):
            link = links / program.name
            if program.name != tool and not link.is_symlink():
                link.symlink_to(program)
    return str(links)


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args) as report:
        root = report.state()
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            environment={"PATH": path_without("dnsmasq", report.root / "programs")},
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        assert "private_networks" not in session.json("node", "inspect").get(
            "capabilities", []
        )
        session.import_image(args.layout, "base")
        network = session.json("network", "create", "app", "--service", "db:5432")
        for kind in ("service", "job"):
            spec = {
                "name": f"private-{kind}",
                "kind": kind,
                "image": "base",
                "egress": "none",
                "private_network": {"network": network["id"], "allow": ["db:5432"]},
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
            }
            session.command("deploy", "--detach", write_manifest(root, spec))

        def held():
            listed = session.json("pending")
            return listed if len(listed) == 2 else None

        report["pending"] = session.wait(held, 30)
        for entry in report["pending"]:
            assert "dnsmasq" in entry["blocked"]["reason"], json.dumps(entry)
        assert session.json("ps") == []
        assert not list((root / "attempts").iterdir())
        report.check("work waits for a worker with network tools and says so")

        for kind in ("service", "job"):
            session.command("workload", "rm", f"private-{kind}")
        session.wait(lambda: session.json("pending") == [], 30)
        report.check("removed work no longer waits")
        report.succeed()


if __name__ == "__main__":
    main()
