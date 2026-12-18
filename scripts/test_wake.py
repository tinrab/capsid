#!/usr/bin/env python3
"""Put the replica of a service to sleep, and wake it with the traffic it gets.

One service with one replica and `sleep_after_ms` sits behind a route, a
published port, and a private service. The suite puts it to sleep before each
call: ten requests at once through the edge get ten answers from one new
attempt, and a connection to the published port, a private call by the
service's name, and one by its ordinal each wake it. An open WebSocket keeps it
awake past its idle time.

A second service, with a volume, has a TCP probe and a connection of its own,
and sleeps all the same. `exec` wakes it with its volume and its processes; a
wake over its project's quota is refused and keeps its memory; and a new
revision and a removal each take it while it sleeps.

A plain sandbox with a published port, which also provides a private service,
wakes for five connections to the port at once, and for a private call.
"""

import concurrent.futures
import http.client
import json
import shlex
import socket
import time
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, suite
from cli_session import CliSession
from service_programs import SERVER

# Answers one upgrade on each connection, and then says what it hears.
UPGRADE = r"""#!/bin/sh
while read -r line && [ "$line" != "$(printf '\r')" ]; do :; done
printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n'
exec /bin/busybox cat
"""

PROGRAM = (
    f"printf %s {shlex.quote(UPGRADE)} > /tmp/upgrade; "
    "/bin/busybox chmod +x /tmp/upgrade; "
    "/bin/busybox nc -lk -p 8081 -e /tmp/upgrade & " + SERVER
)

SERVICE = """
name = "web"
kind = "service"
image = "base"
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {program}]
sleep_after_ms = {sleep_after_ms}
published_ports = ["127.0.0.1:{published}:8080"]
exposed_ports = [8080, 8081]

[environment]
VALUE = "web"

[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32

[readiness]
kind = "tcp"
port = 8080

[private_network]
network = "{network}"
provide = ["web:8080"]
"""

# Keeps a connection between two of its own programs open.
DATABASE = """
name = "db"
kind = "service"
image = "base"
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {program}]
sleep_after_ms = 60000

[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32

[readiness]
kind = "tcp"
port = 8080
interval_ms = 1000

[volumes.data]
size_mib = 32
path = "/data"
"""

DATABASE_PROGRAM = (
    "/bin/busybox nc -lk -p 8081 -e /bin/busybox cat & "
    "(/bin/busybox sleep 1; /bin/busybox sleep 86400 | "
    "/bin/busybox nc 127.0.0.1 8081) & "
    "echo {value} > /data/value; " + SERVER
)

SLEEP_AFTER = 60

# The idle time, the worker's two-second reports, and the capture.
SLEEP_WAIT = 180

WAKE_WAIT = 150


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args, "cwk") as report:
        root, output = report.root, report.directory
        edge, published, box_port = unused_port(), unused_port(), unused_port()
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.assets.resolve(),
            daemon_args=["--edge", f"127.0.0.1:{edge}"],
        )
        report.defer(session.stop_daemon)
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=10)
        report.defer(lambda: pool.shutdown(wait=False, cancel_futures=True))
        session.start()
        session.import_image(REPO / "fixtures/oci/hello", "base")
        network = session.json(
            "network",
            "create",
            "backend",
            "--service",
            "web:8080",
            "--service",
            "box:8080",
            "--ordinals",
            "web=1",
        )
        manifest = root / "web.toml"
        manifest.write_text(
            SERVICE.format(
                program=json.dumps(PROGRAM),
                sleep_after_ms=SLEEP_AFTER * 1000,
                published=published,
                network=network["id"],
            )
        )
        session.command("deploy", manifest, timeout=WAKE_WAIT)
        session.command(
            "route",
            "put",
            "web",
            "--service",
            "web",
            "--port",
            "8080",
            "--access",
            "public",
        )
        session.command(
            "route",
            "put",
            "echo",
            "--service",
            "web",
            "--port",
            "8081",
            "--access",
            "public",
        )

        def replica(service="web", *scope):
            inspection = session.json(*scope, "workload", "inspect", service)
            bound = [
                entry["instance"]
                for entry in inspection["replicas"]
                if entry["replica"]["state"]["kind"] == "bound"
            ]
            return bound[0]

        first = replica()

        # One replica's memory, so it can't wake beside another sandbox.
        session.command("profile", "set", "team", "--memory", "128")
        session.command("project", "create", "team", "--profile", "team")
        team = ("--project", "team")
        session.import_image(REPO / "fixtures/oci/hello", "base", *team)
        database = root / "db.toml"

        def deploy_database(value):
            program = json.dumps(DATABASE_PROGRAM.replace("{value}", value))
            database.write_text(DATABASE.format(program=program))
            session.command(*team, "deploy", database, timeout=WAKE_WAIT)
            return replica("db", *team)

        def in_database(command, expected=0):
            return session.execute(
                *team,
                "exec",
                replica("db", *team)["id"],
                "--",
                "/bin/sh",
                "-c",
                command,
                expected=expected,
                timeout=WAKE_WAIT,
            )

        before = deploy_database("one")
        database_idle = time.monotonic()

        def get(port, host, timeout=WAKE_WAIT):
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
            try:
                client.request("GET", "/data", headers={"Host": host})
                response = client.getresponse()
                return response.status, response.read().decode()
            finally:
                client.close()

        def asleep(*service):
            instance = replica(*service)
            return (
                instance.get("sleep") is not None
                and instance["observed"]["kind"] == "stopped"
            )

        # Returns the attempt that fell asleep.
        def put_to_sleep(service="web", *scope):
            instance = replica(service, *scope)["id"]
            attempt = session.wait(
                lambda: (
                    session.execute(
                        *scope, "sleep", instance, expected=None, timeout=WAKE_WAIT
                    ).returncode
                    == 0
                    and replica(service, *scope)["attempt"]
                ),
                60,
                1,
                description="a sleep request",
            )
            session.wait(
                lambda: asleep(service, *scope), SLEEP_WAIT, 0.5, description="a sleep"
            )
            return attempt

        # Whether one wake brought the replica back since `slept`.
        def woke_once(slept):
            current = replica()
            return (
                current["id"] == first["id"]
                and current["attempt"] != slept
                and current["previous_attempt"] == slept
            )

        session.command(
            "run",
            "-d",
            "--name",
            "caller",
            "--network",
            "backend",
            "--allow-service",
            "web:8080",
            "--allow-service",
            "box:8080",
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            "exec /bin/busybox sleep 86400",
            timeout=WAKE_WAIT,
        )

        def call(name):
            return session.execute(
                "exec",
                "caller",
                "--",
                "/bin/busybox",
                "wget",
                "-q",
                "-T",
                "60",
                "-O",
                "-",
                f"http://{name}:8080/data",
                expected=None,
                timeout=WAKE_WAIT,
            ).stdout

        session.wait(
            lambda: get(edge, "web.localhost", timeout=10) == (200, "web\n"),
            60,
            1,
            ignored=(OSError,),
            description="the route",
        )
        session.wait(
            lambda: call("web") == "web\n", 60, 1, description="the private service"
        )

        slept = put_to_sleep()
        started = time.monotonic()
        requests = [pool.submit(get, edge, "web.localhost") for _ in range(10)]
        answers = [request.result(timeout=WAKE_WAIT) for request in requests]
        report["edge_wake_seconds"] = round(time.monotonic() - started, 3)
        report["edge_answers"] = answers
        report.check(
            "ten requests at the edge wake a sleeping service once, and each is answered",
            answers == [(200, "web\n")] * 10 and woke_once(slept),
        )

        slept = put_to_sleep()
        started = time.monotonic()
        answer = get(published, "127.0.0.1")
        report["published_wake_seconds"] = round(time.monotonic() - started, 3)
        report.check(
            "a connection to the published port waits for the service to wake",
            answer == (200, "web\n") and woke_once(slept),
        )

        for name, what in (("web", "the service's name"), ("0.web", "its ordinal")):
            slept = put_to_sleep()
            started = time.monotonic()
            answer = call(name)
            report[f"{name}_wake_seconds"] = round(time.monotonic() - started, 3)
            report.check(
                f"a private call by {what} wakes the service",
                answer == "web\n" and woke_once(slept),
            )

        # The socket closes only once its file has too.
        with (
            socket.create_connection(("127.0.0.1", edge), timeout=30) as upgraded,
            upgraded.makefile("rb") as reply,
        ):
            upgraded.sendall(
                b"GET / HTTP/1.1\r\nHost: echo.localhost\r\n"
                b"Connection: upgrade\r\nUpgrade: echo\r\n\r\n"
            )
            status = reply.readline()
            while reply.readline().strip():
                pass
            opened = time.monotonic()
            while time.monotonic() - opened < SLEEP_AFTER + 20:
                assert replica()["desired"] == "running", replica()
                time.sleep(2)
            upgraded.sendall(b"still here\n")
            heard = reply.readline()
        report.check(
            "an open WebSocket keeps the service awake past its idle time",
            b" 101 " in status and heard == b"still here\n",
        )
        closed = time.monotonic()
        session.wait(asleep, SLEEP_WAIT, 1, description="a sleep after the socket")
        report["sleep_after_socket_seconds"] = round(time.monotonic() - closed, 3)
        report.check("the service sleeps again once the socket is closed")

        session.wait(
            lambda: asleep("db", *team),
            SLEEP_WAIT,
            1,
            description="the database's idle sleep",
        )
        sleeping = replica("db", *team)
        report["database_sleep_seconds"] = round(time.monotonic() - database_idle, 3)
        report.check(
            "a replica with a probe and a connection of its own sleeps when idle",
            sleeping["id"] == before["id"]
            and sleeping["sleep"]["reason"] == "idle"
            and "sleeping" in session.command(*team, "ps"),
        )
        read = in_database("/bin/busybox cat /data/value /tmp/starts")
        report.check(
            "exec wakes the replica in its place, with its volume and processes",
            read.stdout == "one\nonce\n" and replica("db", *team)["id"] == before["id"],
        )

        put_to_sleep("db", *team)
        session.command(
            *team,
            "run",
            "-d",
            "--name",
            "tenant",
            "--memory-mib",
            "128",
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            "exec /bin/busybox sleep 86400",
            timeout=WAKE_WAIT,
        )
        refused = in_database("true", expected=None)
        report["quota_refusal"] = refused.stderr
        report.check(
            "a wake over the project's quota is refused, and the replica stays asleep",
            refused.returncode != 0
            and "memory" in refused.stderr
            and asleep("db", *team),
        )
        session.command(*team, "stop", "tenant", timeout=WAKE_WAIT)
        session.command(*team, "rm", "tenant", timeout=WAKE_WAIT)
        read = session.wait(
            lambda: (
                (result := in_database("/bin/busybox cat /tmp/starts", None)).returncode
                == 0
                and result.stdout
            ),
            60,
            1,
            description="a wake once the project has room",
        )
        report.check(
            "the replica wakes where it was once the project has room",
            read == "once\n",
        )

        put_to_sleep("db", *team)
        volume = replica("db", *team)["spec"]["mounts"][0]["volume"]
        session.command(
            *team,
            "run",
            "--name",
            "writer",
            "--memory-mib",
            "128",
            "--mount",
            f"volume={volume},target=/data",
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            "echo changed > /data/value",
            timeout=WAKE_WAIT,
        )
        session.command(*team, "rm", "writer", timeout=WAKE_WAIT)
        read = in_database("/bin/busybox cat /tmp/starts")
        report.check(
            "a replica boots afresh when its volume was written to while it slept",
            read.stdout == "once\nonce\n",
        )

        put_to_sleep("db", *team)
        after = deploy_database("two")
        report.check(
            "a new revision replaces a sleeping replica with a running one",
            after["id"] != before["id"]
            and in_database("/bin/busybox cat /data/value").stdout == "two\n",
        )
        put_to_sleep("db", *team)
        session.command(*team, "workload", "rm", "db", "--volumes", timeout=WAKE_WAIT)
        session.wait(
            lambda: session.json(*team, "workload", "ls") == [],
            120,
            description="the sleeping service's removal",
        )
        report.check("a service can be removed while its replica sleeps")

        session.command(
            "run",
            "-d",
            "--name",
            "box",
            "--sleep-after",
            "10m",
            "-p",
            f"127.0.0.1:{box_port}:8080",
            "--network",
            "backend",
            "--private-service",
            "box:8080",
            "--env",
            "VALUE=box",
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            SERVER,
            timeout=WAKE_WAIT,
        )
        session.wait(
            lambda: (
                get(box_port, "127.0.0.1", timeout=10) == (200, "box\n")
                and call("box") == "box\n"
            ),
            60,
            1,
            ignored=(OSError,),
            description="the sandbox's ports",
        )

        def put_box_to_sleep():
            session.command("sleep", "box", timeout=WAKE_WAIT)

            def asleep():
                sandbox = session.json("inspect", "box")
                return (
                    sandbox["observed"]["kind"] == "stopped"
                    and accepts(box_port)
                    and sandbox["attempt"]
                )

            return session.wait(
                asleep, SLEEP_WAIT, 0.5, description="the sandbox's sleep"
            )

        def accepts(port):
            listeners = Path("/proc/net/tcp").read_text().splitlines()[1:]
            return any(
                line.split()[1].endswith(f":{port:04X}") and line.split()[3] == "0A"
                for line in listeners
            )

        def box_woke_once(slept):
            sandbox = session.json("inspect", "box")
            starts = session.command(
                "exec", "box", "--", "/bin/busybox", "cat", "/tmp/starts"
            )
            return sandbox["previous_attempt"] == slept and starts == "once\n"

        slept = put_box_to_sleep()
        started = time.monotonic()
        requests = [pool.submit(get, box_port, "127.0.0.1") for _ in range(5)]
        answers = [request.result(timeout=WAKE_WAIT) for request in requests]
        report["box_wake_seconds"] = round(time.monotonic() - started, 3)
        report["box_answers"] = answers
        report.check(
            "five connections to a sleeping sandbox's published port wake it once, and each is answered",
            answers == [(200, "box\n")] * 5 and box_woke_once(slept),
        )
        report.check(
            "the sandbox takes its published port back",
            session.wait(
                lambda: get(box_port, "127.0.0.1", timeout=10) == (200, "box\n"),
                30,
                0.5,
                ignored=(OSError,),
            ),
        )

        slept = put_box_to_sleep()
        report.check(
            "a private call wakes the sandbox that provides the service",
            call("box") == "box\n" and box_woke_once(slept),
        )
        put_box_to_sleep()
        session.command("rm", "box", timeout=WAKE_WAIT)
        report.check(
            "a sandbox removed in its sleep gives its port up",
            session.wait(lambda: not accepts(box_port), 30, 0.5) is True,
        )

        session.command("workload", "rm", "web", timeout=WAKE_WAIT)
        session.command("stop", "caller", timeout=WAKE_WAIT)
        session.command("rm", "caller", timeout=WAKE_WAIT)
        session.wait(lambda: session.json("ps") == [], 120)
        report.succeed()


if __name__ == "__main__":
    main()
