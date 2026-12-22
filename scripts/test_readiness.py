#!/usr/bin/env python3
"""Readiness checks of a sandbox, over HTTP and of a file: what they publish and
withdraw, how a daemon that restarts takes them up, and what a deploy waits for."""

import http.client
import json
import subprocess
import time
import uuid

from acceptance_arguments import suite_parser
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import stop, wait_until
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from manifest import write_manifest
from node_observer import NodeObserver
from service_programs import PROGRAM


def main():
    args = suite_parser(__doc__, "capsid", "app", "assets").parse_args()
    with suite(args) as report:
        root = report.state()
        session = CliSession(args.capsid, root, report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def ready(name, expected):
            value = session.inspect(name)
            return (
                value
                if value["observed"]["kind"] == "running"
                and value["observed"]["application_ready"] == expected
                else None
            )

        def run(name, port, *readiness):
            return session.command(
                "run",
                "-d",
                "--name",
                name,
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                *readiness,
                "-p",
                f"{port}:8080",
                "fixture",
                "--",
                "/bin/sh",
                "-c",
                PROGRAM,
            )

        def served(name):
            """What the application answers inside the sandbox."""
            return shell(name, "/bin/busybox wget -qO- http://127.0.0.1:8080/data")

        def shell(name, command):
            return session.command("exec", name, "--", "/bin/sh", "-c", command)

        def remove(name):
            session.command("stop", name)
            session.command("rm", name)

        session.start()
        for value in ("0:/health", "8080:http://other/", "8080:/a\r\nX: value"):
            failed = session.execute(
                "run",
                "--readiness-http",
                value,
                "fixture",
                expected=FAILURE,
            )
            assert "readiness" in failed.stderr, failed.stderr
        assert session.json("ps") == []
        assert not list((root / "images").iterdir())
        report.check("an invalid check fails before anything is transferred or created")
        session.import_image(args.app, "fixture")

        port = unused_port()
        run("web", port, "--readiness-http", "8080:/health", "--restart", "on_failure")
        initial = session.wait(lambda: ready("web", False))
        assert served("web") == "served\n"
        assert fetch(port) is None
        marker = report.root / "marker"
        marker.write_text("debugging while unready\n")
        session.command("cp", marker, "web:/tmp/marker")
        assert shell("web", "cat /tmp/marker") == marker.read_text()
        assert session.command("logs", "web") == ""
        report.check(
            "an application that listens stays unpublished until its check passes, while exec, cp, and logs work"
        )
        shell("web", "echo ok > /tmp/www/health")
        good = session.wait(lambda: ready("web", True))
        assert good["observed"]["readiness"]["last_result"] == {"kind": "success"}
        session.wait(lambda: fetch(port) == b"served\n")
        report.check(
            "a check that passes publishes the port and reports the sandbox ready"
        )

        held = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        report.defer(held.close)
        held.request("GET", "/cgi-bin/stream")
        stream = held.getresponse()
        assert stream.status == 200 and stream.read(5) == b"tick\n"
        shell("web", "/bin/busybox rm /tmp/www/health")
        bad = session.wait(lambda: ready("web", False), timeout=10)
        assert bad["observed"]["readiness"]["failures"] == 3
        assert bad["observed"]["readiness"]["last_result"] == {
            "kind": "http_status",
            "code": 404,
        }
        assert fetch(port) is None
        assert served("web") == "served\n"
        # Read beyond the ticks that could have buffered before withdrawal.
        for _ in range(5):
            assert stream.read(5) == b"tick\n"
        held.close()
        assert session.inspect("web")["attempt"] == initial["attempt"]
        shell("web", "echo recovered > /tmp/www/health")
        session.wait(lambda: ready("web", True))
        session.wait(lambda: fetch(port) == b"served\n")
        report.check(
            "a check that fails refuses new connections, keeps open ones, and recovers in the same VM"
        )

        response = session.request(
            "POST",
            f"/v1/instances/{initial['id']}/exec",
            {
                "request_id": str(uuid.uuid4()),
                "argv": [
                    "/bin/sh",
                    "-c",
                    "sleep 1; /bin/busybox rm /tmp/www/health; sleep 5; echo restored > /tmp/www/health",
                ],
            },
        )
        assert response["kind"] == "exec"
        session.crash_daemon()
        # Both phases share one bound: the daemon is down, so session.wait cannot run.
        deadline = time.monotonic() + 10
        wait_until(
            lambda: fetch(port) is None,
            deadline - time.monotonic(),
            description="publication withdrawal during controller outage",
        )
        wait_until(
            lambda: fetch(port) == b"served\n",
            deadline - time.monotonic(),
            description="publication recovery during controller outage",
        )
        session.start()
        assert session.inspect("web")["attempt"] == initial["attempt"]
        session.wait(lambda: ready("web", True))
        report.check("checks and publication go on without the daemon")
        session.command("stop", "web")
        session.command("start", "web")
        restarted = session.wait(lambda: ready("web", True))
        assert restarted["attempt"] != initial["attempt"]
        assert (
            restarted["spec"]["process"]["readiness"]
            == initial["spec"]["process"]["readiness"]
        )
        remove("web")
        report.check("a sandbox that stops and starts keeps its check and its files")
        port = unused_port()
        run("file", port, "--readiness-file", "/tmp/ready")
        session.wait(lambda: ready("file", False))
        assert served("file") == "served\n"
        assert fetch(port) is None
        session.command("cp", marker, "file:/tmp/ready")
        session.wait(lambda: ready("file", True))
        session.wait(lambda: fetch(port) == b"served\n")
        shell("file", "/bin/busybox rm /tmp/ready; mkdir /tmp/ready")
        session.wait(lambda: ready("file", False))
        assert fetch(port) is None
        remove("file")
        report.check("a file check wants a regular file and controls publication")

        # A deploy waits until its replica is ready.
        port = unused_port()
        definition = write_manifest(
            report.root,
            {
                "name": "slow",
                "kind": "service",
                "image": "fixture",
                "entrypoint": "/bin/sh",
                "argv": ["-c", PROGRAM],
                "published_ports": [f"{port}:8080"],
                "egress": "none",
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
                "readiness": {
                    "kind": "http",
                    "port": 8080,
                    "path": "/cgi-bin/slow",
                    "interval_ms": 200,
                    "timeout_ms": 100,
                    "success_threshold": 2,
                    "failure_threshold": 2,
                },
            },
        )
        child = subprocess.Popen(
            [
                str(session.capsid),
                "--socket",
                str(session.socket_path),
                "deploy",
                str(definition),
                "--json",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=session.environment,
        )
        report.defer(stop, child)

        def bound():
            if not any(
                value["name"] == "slow" for value in session.json("workload", "ls")
            ):
                return None
            value = session.json("workload", "inspect", "slow")
            instance = value.get("instance")
            return (
                instance
                if instance and instance["observed"]["kind"] == "running"
                else None
            )

        instance = session.wait(bound, timeout=30)
        name = instance["id"]
        session.wait(
            lambda: (
                session.inspect(name)["observed"]
                .get("readiness", {})
                .get("last_result")
                == {"kind": "timeout"}
            )
        )
        assert child.poll() is None and fetch(port) is None
        start = time.monotonic()
        assert shell(name, "echo responsive") == "responsive\n"
        assert time.monotonic() - start < 2
        assert served(name) == "served\n"
        report.check(
            "slow checks time out, and neither block commands nor end a deploy"
        )
        shell(
            name,
            "printf '#!/bin/sh\\necho Content-Type: text/plain\\necho\\necho recovered\\n' > /tmp/www/cgi-bin/slow",
        )
        output, error = child.communicate(timeout=15)
        assert child.returncode == 0, (output, error)
        deployed = json.loads(output)
        assert deployed["instance"]["observed"]["application_ready"]
        equivalent = session.json("deploy", definition)
        assert equivalent["workload"]["revision"] == deployed["workload"]["revision"]
        assert equivalent["instance"]["attempt"] == deployed["instance"]["attempt"]
        shell(
            name,
            "printf '#!/bin/sh\\nsleep 3\\necho Content-Type: text/plain\\necho\\necho slow\\n' > /tmp/www/cgi-bin/slow",
        )
        session.wait(lambda: ready(name, False))
        start = time.monotonic()
        session.command("workload", "rm", "slow")
        assert time.monotonic() - start < 8
        report.check(
            "a deploy ends once its replica is ready, and deploying it again changes nothing"
        )
        report.succeed()


if __name__ == "__main__":
    main()
