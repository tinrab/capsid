#!/usr/bin/env python3
"""Keep a service's published port open while the daemon is stopped and started again.

As root, publishers run in systemd units of their own, so stopping the daemon's
unit, which ends every process in it, doesn't reach them. Run it in the test VM.
"""

import json
import os
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_http import fetch, fetch_ready, unused_port
from acceptance_suite import suite
from cli_session import CliSession
from service_programs import SERVER

SERVICE = """name = "web"
kind = "service"
image = "base"
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {server}]
published_ports = ["127.0.0.1:{port}:8080"]
[environment]
VALUE = "served"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
"""


def cgroup(pid):
    return Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::")


def publishers():
    """The cgroup of each publisher's unit, by process."""
    return {
        int(pid): str(path.parent)
        for path in Path("/sys/fs/cgroup").glob("**/capsid-publisher-*/cgroup.procs")
        for pid in path.read_text().split()
    }


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "cpub", unjailed=False) as report:
        report["uid"] = os.geteuid()
        known = set(publishers())
        session = CliSession(
            args.capsid.resolve(),
            report.root,
            report.directory,
            False,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()
        # The sandbox and the publisher outlive the daemon.
        report.defer(lambda: session.execute("workload", "rm", "web", expected=None))
        session.command(
            "image", "import", args.layout.resolve(), "--name", "base", timeout=300
        )
        port = unused_port()
        manifest = report.root / "web.toml"
        manifest.write_text(SERVICE.format(port=port, server=json.dumps(SERVER)))
        session.command("deploy", manifest, timeout=120)
        session.wait(lambda: fetch_ready(port), 60)

        started = {pid: path for pid, path in publishers().items() if pid not in known}
        report["publishers"] = started
        assert started, "no publisher has a unit"
        daemon = cgroup(session.daemon.pid)
        assert all(cgroup(pid) != daemon for pid in started), (daemon, started)
        report.check("a publisher runs in a unit of its own")

        session.stop_daemon()
        for _ in range(10):
            fetch(port, "/data")
        report.check("the port answers while the daemon is stopped")

        session.start()
        for _ in range(10):
            fetch(port, "/data")
        assert set(started) <= set(publishers()), publishers()
        report.check("the next daemon keeps the publisher")

        session.command("workload", "rm", "web", timeout=60)
        session.wait(lambda: not set(started) & set(publishers()), 30)
        report.check("removing the service ends its publisher")
        report.succeed()


if __name__ == "__main__":
    raise SystemExit(main())
