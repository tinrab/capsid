#!/usr/bin/env python3
"""Named volumes of Firecracker sandboxes on one host: one owner at a time, and
only ciphertext on the host, in a volume and in its backup."""

import json
import os
import uuid

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from guest_images import holds_text
from node_observer import NodeObserver


def main():
    args = suite_parser(__doc__, "capsid", "app", "assets").parse_args()
    with suite(args, host_kernel=os.uname().release) as report:
        root = report.state()
        session = CliSession(args.capsid, root, report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def create(name):
            return session.json("volume", "create", name, "--size", "32MiB")

        def run(name, mounts, expected=0):
            options = [option for mount in mounts for option in ("--mount", mount)]
            result = session.execute(
                "run",
                "-d",
                "--name",
                name,
                "fixture",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                *options,
                expected=expected,
            )
            instance = session.inspect(name)
            if expected != 0:
                snapshot = json.loads(
                    (
                        root / "attempts" / instance["attempt"] / "status.json"
                    ).read_bytes()
                )
                assert snapshot["runtime"] == {"kind": "exited", "code": None}, (
                    result.stderr,
                    snapshot,
                )
            return instance

        def shell(name, script):
            return session.command("exec", name, "--", "sh", "-c", script)

        def read(name, path):
            return session.command("exec", name, "--", "cat", path)

        def stop_remove(name):
            session.command("stop", name)
            session.command("rm", name)

        session.start()
        session.import_image(args.app, "fixture")
        volume = create("data")
        backing = root / "volumes" / volume["id"] / "data.ext4"

        run("writer", ["volume=data,target=/data"])
        shell("writer", "echo persisted > /data/marker; /bin/busybox sync")

        # The guest formats the volume inside dm-crypt, so the host's file
        # holds neither the marker nor ext4's zeroed first kilobyte.
        probe = f"capsid-plaintext-probe-{uuid.uuid4()}"
        shell("writer", f"echo {probe} > /data/probe; /bin/busybox sync")
        assert probe.encode() not in backing.read_bytes()
        with backing.open("rb") as disk:
            assert any(disk.read(4096))
        report.check("the host holds only the ciphertext of a VM's volume")

        for mode in ("rw", "ro"):
            name = f"competing-{mode}"
            failed = run(
                name, [f"volume=data,target=/data,mode={mode}"], expected=FAILURE
            )
            assert failed["observed"]["kind"] == "failed", failed["observed"]
            session.command("rm", name)
        report.check(
            "a second sandbox can't mount the volume, writable or read-only",
            read("writer", "/data/marker") == "persisted\n",
        )

        stop_remove("writer")
        create("kept")
        run("writer", ["volume=kept,target=/data"])
        shell("writer", f"echo {probe} > /data/probe")
        backup = session.json("volume", "backup", "create", "kept", "--name", "kept-1")
        assert backup["state"] == {"kind": "ready"}, backup
        stored = root / "volume-backups" / backup["id"]
        assert any(stored.iterdir()) and not holds_text(stored, probe)
        report.check("a backup of a volume in use holds ciphertext")

        report.succeed()


if __name__ == "__main__":
    main()
