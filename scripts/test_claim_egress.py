#!/usr/bin/env python3
"""Claim warm sandboxes of a pool with public egress, with and without `--no-egress`.

A claim that refuses the network also ends it for the program that was already
running. Everything runs in a disposable user and network namespace, where a
second one plays the internet.
"""

import argparse
import json
import subprocess
import time

from acceptance_arguments import suite_parser
from acceptance_network import namespaced
from acceptance_suite import suite
from cli_session import CliSession
from committed_image import commit
from host_prerequisites import block, prerequisites
from local_internet import DNS, WEB, LocalInternet, site

FETCH = f"/bin/busybox wget -T 5 -q -O - {site(1)}"
FETCH_BY_ADDRESS = (
    f"/bin/busybox wget -T 5 -q -O - --header 'Host: site1.capsid.test' http://{WEB}/"
)
# Adds a line for every page that the waiting program gets.
PROGRAM = (
    f"while true; do {FETCH} > /dev/null && echo page >> /tmp/seen; sleep 0.2; done"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.inside:
        return claims(args)
    if reason := prerequisites(True):
        return block(reason)
    argv, env = namespaced(
        __file__,
        [
            "--inside",
            *("--capsid", args.capsid.resolve()),
            *("--assets", args.assets.resolve()),
            *("--layout", args.layout.resolve()),
            *("--report-dir", args.report_dir.resolve()),
        ],
    )
    return subprocess.run(argv, env=env, check=False).returncode


def claims(args):
    with suite(args, "cclaim", requires=None) as report:
        internet = LocalInternet(report.directory / "internet.log")
        report.defer(internet.close)
        session = CliSession(
            args.capsid,
            report.root,
            report.directory,
            True,
            args.assets,
            default_egress=None,
            daemon_args=("--dns-upstream", DNS),
        )
        report.defer(session.stop_daemon)
        session.start()

        # Sandboxes outlive the daemon, so they go before it does.
        def clear():
            for instance in session.json("ps"):
                session.execute("stop", instance["id"], expected=None)
            session.execute("pool", "rm", "warm", "--force", expected=None)
            session.wait(
                lambda: not list(report.root.glob("attempts/*/vm/api.sock")), 60
            )

        report.defer(clear)
        session.command("image", "import", args.layout, "--name", "base", timeout=300)
        # The layout's own entrypoint would print the program instead of running it.
        session.command(
            *("run", "-d", "--name", "source", "--memory-mib", "128"),
            *("--writable-mib", "32", "--egress", "none"),
            *("--entrypoint", "/bin/sh", "base", "--", "-c", "sleep 3600"),
            timeout=120,
        )
        commit(session, "source", "prepared")
        session.command("stop", "source", timeout=60)
        session.command("rm", "source", timeout=60)
        pool = report.root / "pool.toml"
        pool.write_text(
            'name = "warm"\nimage = "prepared"\nready = 2\nmax_total = 2\n'
            f'egress = "public"\nargv = {json.dumps(["/bin/sh", "-c", PROGRAM])}\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        )
        session.json("pool", "deploy", pool)

        def filled():
            report["pool"] = session.json("pool", "inspect", "warm")
            return report["pool"]["counts"]["ready"] == 2

        session.wait(filled, 120)

        def claim(*options):
            claimed = session.json("pool", "claim", "warm", *options, timeout=120)
            return claimed["state"]["selection"]["instance"]

        def shell(sandbox, command, expected=0):
            return session.execute(
                *("exec", sandbox, "--", "/bin/sh", "-c", command), expected=expected
            )

        def pages(sandbox):
            return int(shell(sandbox, "/bin/busybox wc -l < /tmp/seen").stdout)

        opened = claim()
        session.wait(lambda: pages(opened) > 0, 30, 0.5, ignored=(AssertionError,))
        for fetch in (FETCH, FETCH_BY_ADDRESS):
            assert "Site 1" in shell(opened, fetch).stdout
        report.check("a claim keeps the network of its pool")

        closed = claim("--no-egress")
        assert closed != opened
        report["refused"] = []
        for fetch in (FETCH, FETCH_BY_ADDRESS):
            refused = shell(closed, fetch, expected=None)
            report["refused"].append(refused.stderr)
            assert refused.returncode != 0 and "Site" not in refused.stdout, refused
        report.check("a claim with --no-egress has no network")

        before = [pages(opened), pages(closed)]
        time.sleep(5)
        after = [pages(opened), pages(closed)]
        report["pages"] = {"before": before, "after": after}
        assert before[1] > 0 and after[1] == before[1], report["pages"]
        assert after[0] > before[0], report["pages"]
        report.check("the program that was already running loses it too")

        report.succeed(diagnostic=True)


if __name__ == "__main__":
    raise SystemExit(main())
