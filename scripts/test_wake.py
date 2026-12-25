#!/usr/bin/env python3
"""Put the replica of a service with a volume to sleep, and write to the volume.

The replica boots afresh when `exec` wakes it, since its memory no longer
matches its disk.
"""

import json

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from service_programs import SERVER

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

DATABASE_PROGRAM = "echo one > /data/value; " + SERVER

# The idle time, the worker's two-second reports, and the capture.
SLEEP_TIMEOUT = 180


def main():
    args = suite_parser(__doc__, "capsid", "assets").parse_args()
    with suite(args) as report:
        root = report.state()
        session = CliSession(args.capsid, root, report.directory, args.assets)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        session.import_image(LAYOUT, "base")

        def replica():
            inspection = session.json("workload", "inspect", "db")
            bound = [
                entry["instance"]
                for entry in inspection["replicas"]
                if entry["replica"]["state"]["kind"] == "bound"
            ]
            return bound[0]

        database = root / "db.toml"
        database.write_text(DATABASE.format(program=json.dumps(DATABASE_PROGRAM)))
        session.command("deploy", database)

        def asleep():
            instance = replica()
            return (
                instance.get("sleep") is not None
                and instance["observed"]["kind"] == "stopped"
            )

        def put_to_sleep():
            instance = replica()["id"]
            session.wait(
                lambda: (
                    session.execute("sleep", instance, expected=None).returncode == 0
                ),
                60,
                1,
                description="a sleep request",
            )
            session.wait(asleep, SLEEP_TIMEOUT, 0.5, description="a sleep")

        put_to_sleep()
        volume = replica()["spec"]["mounts"][0]["volume"]
        session.command(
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
        )
        session.command("rm", "writer")
        read = session.execute(
            "exec",
            replica()["id"],
            "--",
            "/bin/sh",
            "-c",
            "/bin/busybox cat /tmp/starts",
        )
        report.check(
            "a replica boots afresh when its volume was written to while it slept",
            read.stdout == "once\nonce\n",
        )
        report.succeed()


if __name__ == "__main__":
    main()
