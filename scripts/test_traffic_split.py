#!/usr/bin/env python3
"""Traffic split between revisions on one host.

An update with `canary_traffic` gives its canaries that share of new requests
and connections while it waits for promotion, `capsid workload traffic`
changes the share, and promotion ends the split. A published port counts its
picks, so its shares are exact over a run of sequential requests. An edge draws
each request, so its shares are only near.
"""

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_http import fetch, fetch_ready, unused_port
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, details
from manifest import write_manifest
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

# Four standard deviations of the draws at an edge.
DRAWN_TOLERANCE = 28


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args) as report:
        root = report.state()
        edge = unused_port()
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=(
                *("--registry-http-loopback", registry.authority),
                *("--edge", f"127.0.0.1:{edge}"),
            ),
        )
        report.defer(session.stop_daemon)

        report.defer(session.remove_everything)

        def manifest(name, value, port, *, traffic=None):
            update = {"ready_timeout_ms": 15000, "canary": 1}
            if traffic:
                update["canary_traffic"] = traffic
            readiness = {
                "kind": "http",
                "port": 8080,
                "path": "/data",
                "interval_ms": 200,
                "timeout_ms": 100,
            }
            spec = {
                "name": name,
                "kind": "service",
                "image": f"{registry.authority}/test/app:latest",
                "entrypoint": "/bin/sh",
                "argv": ["-c", PROGRAM],
                "published_ports": [f"{port}:8080"],
                "exposed_ports": [8080],
                "user": "0:0",
                "egress": "none",
                "replicas": 4,
                "readiness": readiness,
                "environment": {"VALUE": value},
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
                "update": update,
            }
            return write_manifest(root, spec)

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

        def near(port, percent):
            expected = REQUESTS * percent // 100
            count = share(port, "two")
            assert abs(count - expected) <= TOLERANCE, (count, expected)
            drawn = share(edge, "two")
            assert abs(drawn - expected) <= DRAWN_TOLERANCE, (drawn, expected)

        def split(name, port):
            session.json("deploy", manifest(name, "one", port))
            route = ["--service", name, "--port", "8080", "--host", "127.0.0.1"]
            session.command("route", "put", name, *route, "--access", "public")
            session.wait(lambda: fetch_ready(edge) == b"one\n", 60)
            session.wait(lambda: fetch_ready(port) == b"one\n", 60)
            before = generation(name)
            paused = session.execute(
                "deploy",
                manifest(name, "two", port, traffic=25),
            )
            assert "capsid workload promote" in paused.stderr, paused.stderr
            assert status(name)["state"]["kind"] == "paused"
            assert status(name)["traffic"] == 25
            two = inspect(name)["workload"]["revision"]
            session.wait(lambda: routed(name, two, before), 60)
            near(port, 25)

            before = generation(name)
            session.command("workload", "traffic", name, "50")
            assert status(name)["traffic"] == 50
            session.wait(lambda: generation(name) > before, 30)
            near(port, 50)
            return two

        session.start()
        port = unused_port()
        two = split("web", port)
        report.check("a canary takes its share of connections and of requests")

        percents = [
            detail.get("percent")
            for detail in details(events("web"), "traffic")
            if detail["revision"] == two
        ]
        assert percents[:2] == [25, 50], percents

        session.json("workload", "promote", "web")
        session.wait(
            lambda: status("web").get("state", {}).get("kind") == "succeeded", 60
        )
        assert share(port, "two") == share(edge, "two") == REQUESTS
        percents = [
            detail.get("percent")
            for detail in details(events("web"), "traffic")
            if detail["revision"] == two
        ]
        assert percents[-1] is None, percents
        refused = session.execute("workload", "traffic", "web", "30", expected=FAILURE)
        assert "no canary update waiting" in refused.stderr, refused.stderr
        report.check("promotion ends the split")
        report.succeed()


if __name__ == "__main__":
    main()
