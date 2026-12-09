#!/usr/bin/env python3
"""Traffic split between revisions on one host.

An update with `canary_traffic` gives its canaries that share of new requests
and connections while it waits for promotion, `capsid workload traffic`
changes the share, and promotion ends the split. The HTTP publisher and a TCP
published port each count their own picks, so the shares are exact over a
run of sequential requests.
"""

import json

from acceptance_arguments import suite_parser
from acceptance_http import fetch, fetch_ready, unused_port
from acceptance_suite import REPO, suite
from cli_session import CliSession
from registry_fixture import RegistryFixture

# Serves `VALUE` at /data.
PROGRAM = (
    "mkdir -p /tmp/www; "
    'printf "%s\\n" "$VALUE" > /tmp/www/data; '
    "exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
)

REQUESTS = 200

# The picks are counted per publisher, but a request that races a route change
# may still land on the old order.
TOLERANCE = 6


def details(events, kind):
    return [
        detail
        for event in events
        for detail in event.get("details", [])
        if detail["kind"] == kind
    ]


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-ts-") as report:
        root = report.root
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(session.stop_daemon)

        # Leave no VM behind when a check failed midway.
        @report.defer
        def remove_workloads():
            if not report.passed and session.daemon and session.daemon.poll() is None:
                for workload in session.json("workload", "ls"):
                    session.command("workload", "rm", workload["id"], timeout=300)

        def manifest(name, value, port, *, http, traffic=None):
            update = "ready_timeout_ms = 15000\ncanary = 1\n"
            if traffic:
                update += f"canary_traffic = {traffic}\n"
            path = root / f"{name}-{value}.toml"
            path.write_text(
                f'name = "{name}"\nkind = "service"\n'
                f'image = "{registry.authority}/test/app:latest"\n'
                f'entrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(PROGRAM)}]\n'
                f'published_ports = ["{port}:8080"]\n'
                f'user = "0:0"\negress = "none"\nreplicas = 4\n'
                'readiness = { kind = "http", port = 8080, path = "/data", '
                "interval_ms = 200, timeout_ms = 100 }\n"
                f'[environment]\nVALUE = "{value}"\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
                f"{'[http]' if http else ''}\n"
                f"[update]\n{update}"
            )
            return path

        def inspect(name):
            return session.json("workload", "inspect", name)

        def status(name):
            return inspect(name)["workload"].get("update_status") or {}

        def events(name):
            return session.json("events", "--kind", "workload", "--name", name)

        def publication(name):
            return inspect(name).get("publication") or {}

        def generation(name):
            return publication(name).get("generation") or 0

        def routed(name, revision, after):
            current = publication(name)
            targets = current.get("targets") or []
            return (
                len(targets) == 4
                and any(target["revision"] == revision for target in targets)
                and (current.get("generation") or 0) > after
            )

        def share(port, value):
            answers = [fetch(port, "/data").decode().strip() for _ in range(REQUESTS)]
            return answers.count(value)

        def near(count, percent):
            expected = REQUESTS * percent // 100
            assert abs(count - expected) <= TOLERANCE, (count, expected)

        def split(name, port, http):
            session.json("deploy", manifest(name, "one", port, http=http), timeout=300)
            session.wait(lambda: fetch_ready(port) == b"one\n", 60)
            before = generation(name)
            paused = session.execute(
                "deploy",
                manifest(name, "two", port, http=http, traffic=25),
                timeout=300,
            )
            assert "capsid workload promote" in paused.stderr, paused.stderr
            assert status(name)["state"]["kind"] == "paused"
            assert status(name)["traffic"] == 25
            two = inspect(name)["workload"]["revision"]
            session.wait(lambda: routed(name, two, before), 60)
            near(share(port, "two"), 25)

            before = generation(name)
            moved = session.command("workload", "traffic", name, "50")
            assert "traffic: 50" in moved, moved
            session.wait(lambda: generation(name) > before, 30)
            near(share(port, "two"), 50)
            return two

        session.start()
        port = unused_port()
        two = split("web", port, http=True)
        report.check("an_http_canary_takes_its_share_and_traffic_changes_it")

        percents = [
            detail.get("percent")
            for detail in details(events("web"), "traffic")
            if detail["revision"] == two
        ]
        assert percents[:2] == [25, 50], percents

        session.json("workload", "promote", "web", timeout=300)
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        assert share(port, "two") == REQUESTS
        percents = [
            detail.get("percent")
            for detail in details(events("web"), "traffic")
            if detail["revision"] == two
        ]
        assert percents[-1] is None, percents
        refused = session.execute("workload", "traffic", "web", "30", expected=1)
        assert "no canary update waiting" in refused.stderr, refused.stderr
        report.check("promotion_ends_the_split")
        session.command("workload", "rm", "web", timeout=300)

        split("tcp", unused_port(), http=False)
        report.check("a_tcp_published_port_takes_the_same_share")
        session.command("workload", "rm", "tcp", timeout=300)

        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
