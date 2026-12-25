#!/usr/bin/env python3
"""Exercise declared replica counts, routing, draining, and recovery through real KVM."""

import http.client
from collections import Counter

from acceptance_arguments import IDENTITY_LAYOUT, LAYOUT, suite_parser
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import terminal
from acceptance_suite import suite
from cli_session import CliSession
from manifest import write_manifest
from node_observer import NodeObserver
from patched_text import patched
from registry_fixture import RegistryFixture
from service_programs import PROGRAM

PROGRAM = patched(
    PROGRAM,
    {
        "echo served > /tmp/www/data": 'printf "%s\\n" "$VALUE" > /tmp/www/data; cat /proc/sys/kernel/random/boot_id >> /tmp/www/data',
        "while :; do echo tick": "cat /tmp/www/data; while :; do echo tick",
    },
)


def main():
    args = suite_parser(__doc__, "capsid", "assets").parse_args()
    with suite(args) as report:
        root = report.state()
        registry = RegistryFixture(LAYOUT, IDENTITY_LAYOUT)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        clients = []

        @report.defer
        def close_clients():
            for connection, response, _ in clients:
                response.close()
                connection.close()

        def inspect():
            return session.json("workload", "inspect", "web")

        def definition(count):
            spec = {
                "name": "web",
                "kind": "service",
                "image": f"{registry.authority}/test/app:latest",
                "replicas": count,
                "entrypoint": "/bin/sh",
                "argv": ["-c", PROGRAM],
                "published_ports": [f"{port}:8080"],
                "user": "0:0",
                "egress": "none",
                "restart": "never",
                "environment": {"VALUE": "first"},
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
                "update": {"ready_timeout_ms": 30000, "drain_timeout_ms": 10000},
                "readiness": {
                    "kind": "http",
                    "port": 8080,
                    "path": "/data",
                    "interval_ms": 100,
                    "timeout_ms": 100,
                    "success_threshold": 1,
                    "failure_threshold": 1,
                },
            }
            return write_manifest(root, spec)

        def deploy(path):
            return session.json("deploy", path)

        def scale(count, *options):
            return session.json("scale", "web", "--replicas", str(count), *options)

        def active(value):
            return [
                entry
                for entry in value["replicas"]
                if entry["replica"]["state"]["kind"]
                not in ("retiring", "deleting", "removed")
            ]

        def settled(count):
            value = inspect()
            entries = active(value)
            if len(entries) != count or len(value["replicas"]) != count:
                return None
            if not all(
                entry["instance"]
                and entry["instance"]["observed"]["kind"] == "running"
                and entry["instance"]["observed"].get("application_ready")
                for entry in entries
            ):
                return None
            if len(value["publication"]["targets"]) != count:
                return None
            return value

        session.start()
        port = unused_port()
        zero = deploy(definition(0))
        publisher = session.wait(lambda: inspect()["publication"]["process"])
        assert zero["replicas"] == [] and zero["source"]["state"]["kind"] == "deferred"
        assert registry.records == []
        assert fetch(port) is None
        report.check(
            "declaring no replicas holds the port without pulling an image or starting a VM"
        )

        first = scale(1)
        session.wait(lambda: settled(1), timeout=40)
        first = inspect()
        original = first["replicas"][0]["instance"]
        source = first["source"]
        image = original["spec"]["image"]
        three = scale(3)
        three = session.wait(lambda: settled(3), timeout=40)
        assert three["workload"]["revision"] == first["workload"]["revision"]
        assert (
            three["workload"]["template_generation"]
            == first["workload"]["template_generation"]
        )
        assert three["replicas"][0]["instance"]["attempt"] == original["attempt"]
        assert all(
            entry["instance"]["spec"]["image"] == image for entry in three["replicas"]
        )
        assert three["publication"]["process"] == publisher
        counts = Counter(fetch(port) for _ in range(18))
        assert len(counts) == 3 and set(counts.values()) == {6}, counts
        report.check(
            "scaling from one to three keeps the first attempt and the revision, and requests go to the VMs in turn"
        )

        for _ in range(3):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            assert response.status == 200
            assert response.readline() == b"first\n"
            boot = response.readline().strip()
            assert response.readline() == b"tick\n"
            clients.append((connection, response, boot))
        assert len({boot for _, _, boot in clients}) == 3
        scale(1, "-d")

        def draining(count):
            value = inspect()
            retired = [
                entry
                for entry in value["replicas"]
                if entry["replica"]["state"]["kind"] == "retiring"
            ]
            if len(retired) != count or not all(
                entry["replica"]["state"]["phase"]["kind"] == "draining"
                for entry in retired
            ):
                return None
            return value

        one = session.wait(lambda: draining(2))
        assert len(one["publication"]["targets"]) == 1
        survivor = active(one)[0]["instance"]
        survivor_boot = (
            session.command(
                "exec",
                survivor["id"],
                "--",
                "/bin/cat",
                "/proc/sys/kernel/random/boot_id",
            )
            .strip()
            .encode()
        )
        assert all(
            entry["instance"]["observed"]["kind"] == "running"
            for entry in one["replicas"]
        )
        for connection, response, boot in clients:
            assert response.readline() == b"tick\n"
            if boot != survivor_boot:
                response.close()
                connection.close()
        clients = [item for item in clients if item[2] == survivor_boot]
        session.wait(lambda: settled(1), timeout=20)
        report.check(
            "scaling down takes no new requests on the retired replicas, whose streams go on until clients close them"
        )

        scale(0, "-d")
        pending = session.wait(lambda: draining(1))
        deadline_at = pending["replicas"][0]["replica"]["state"]["phase"]["deadline_at"]
        assert pending["publication"]["targets"] == []
        assert fetch(port) is None
        assert clients[0][1].readline() == b"tick\n"
        session.crash_daemon()
        assert clients[0][1].readline() == b"tick\n"
        session.start()
        recovered = inspect()
        assert recovered["publication"]["process"] == publisher
        assert (
            recovered["replicas"][0]["replica"]["state"]["phase"]["deadline_at"]
            == deadline_at
        )
        for connection, response, _ in clients:
            response.close()
            connection.close()
        clients.clear()
        session.wait(lambda: settled(0), timeout=20)
        report.check(
            "after a daemon crash, scaling to zero keeps its drain deadline and its publisher, then removes every VM",
            session.json("ps") == [],
        )

        registry.selected = registry.other
        before = len(registry.records)
        session.command("image", "prune", "--all")
        session.crash_daemon()
        session.start()
        two = scale(2)
        two = session.wait(lambda: settled(2), timeout=40)
        assert two["source"] == source
        assert all(
            entry["instance"]["spec"]["image"] == image for entry in two["replicas"]
        )
        assert not {entry["instance"]["id"] for entry in two["replicas"]} & {
            entry["instance"]["id"] for entry in three["replicas"]
        }
        assert len(registry.records) == before
        assert two["publication"]["process"] == publisher
        report.check(
            "scaling up from zero after a prune, a moved tag, and a crash uses the pinned image in new instances"
        )

        stopped = two["replicas"][0]["instance"]
        session.command("stop", stopped["id"])
        session.crash_daemon()
        session.start()
        value = scale(2)
        assert {entry["instance"]["id"] for entry in value["replicas"]} == {
            entry["instance"]["id"] for entry in two["replicas"]
        }
        assert session.inspect(stopped["id"])["desired"] == "stopped"
        session.command("start", stopped["id"])
        session.wait(lambda: settled(2), timeout=30)
        report.check(
            "a replica stopped by hand stays stopped through a scale and a daemon crash"
        )

        session.command("workload", "rm", "web")
        session.wait(lambda: terminal(root, ["attempts", "publishers"]), timeout=20)
        report.check(
            "removing the workload ends every process it had", session.json("ps") == []
        )
        report.succeed()


if __name__ == "__main__":
    main()
