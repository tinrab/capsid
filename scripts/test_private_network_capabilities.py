#!/usr/bin/env python3
"""Hold work that needs private networking on a node without the network tools, and say why."""

import json
import os
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession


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
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "capsid-pnc-") as report:
        root = report.root
        session = CliSession(
            args.capsid.resolve(),
            root,
            report.directory,
            args.assets.resolve(),
            environment={"PATH": path_without("dnsmasq", root / "programs")},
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
            assert "dnsmasq" in entry["blocked"]["reason"], json.dumps(entry)
        assert session.json("ps") == []
        assert not list((root / "attempts").iterdir())
        report.check("work_waits_for_a_worker_with_network_tools_and_says_so")

        for kind in ("service", "job"):
            session.command("workload", "rm", f"private-{kind}", timeout=60)
        session.wait(lambda: session.json("pending") == [], 30)
        report.check("removed_work_no_longer_waits")
        report.succeed()


if __name__ == "__main__":
    main()
