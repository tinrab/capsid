#!/usr/bin/env python3
"""Named volumes of Firecracker sandboxes on one host: their creation and removal,
one owner at a time, ownership, eight in one sandbox, and backups."""

import json
import os
import uuid

from acceptance_arguments import IDENTITY_LAYOUT, suite_parser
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

        def create(name, *options, request=None):
            request = request or str(uuid.uuid4())
            return session.json(
                "volume",
                "create",
                name,
                "--size",
                "32MiB",
                "--request-id",
                request,
                *options,
            )

        def info(target):
            return session.json("volume", "inspect", target)

        def run(name, mounts, expected=0, memory=128):
            options = [option for mount in mounts for option in ("--mount", mount)]
            result = session.execute(
                "run",
                "-d",
                "--name",
                name,
                "fixture",
                "--memory-mib",
                memory,
                "--writable-mib",
                64,
                *options,
                expected=expected,
            )
            instance = session.inspect(name)
            snapshot = json.loads(
                (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
            )
            if expected == 0:
                private = root / "instances" / instance["id"] / "private.ext4"
                assert private.stat().st_blocks * 512 >= 64 * 1024 * 1024
            else:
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
        request = str(uuid.uuid4())
        volume = create("data", request=request)
        report["first_volume"] = volume
        backing = root / "volumes" / volume["id"] / "data.ext4"
        metadata = backing.stat()
        assert metadata.st_size == 32 * 1024 * 1024
        assert metadata.st_blocks * 512 >= metadata.st_size
        assert volume["state"] == {"kind": "ready"}
        assert create("data", request=request) == volume
        assert info("data")["volume"]["id"] == volume["id"]
        assert info("data")["instances"] == []
        assert len(session.json("volume", "ls")) == 1
        report["allocated_bytes"] = metadata.st_blocks * 512
        report.check(
            "creation is idempotent and a ready volume keeps its full allocation"
        )

        for value in [
            "volume=data,target=/data,mode=shared",
            "source=/home/user,target=/data",
            "volume=data,target=/proc/data",
            "volume=data,target=/data/../escape",
        ]:
            session.execute(
                "run",
                "-d",
                "--name",
                "invalid",
                "fixture",
                "--mount",
                value,
                expected=2,
            )
        session.execute(
            "run",
            "-d",
            "--name",
            "duplicate",
            "fixture",
            "--mount",
            "volume=data,target=/data",
            "--mount",
            "volume=data,target=/other",
            expected=FAILURE,
        )
        session.execute(
            "volume", "create", "oversize", "--size", "1TiB", expected=FAILURE
        )
        assert session.json("ps") == []
        assert len(session.json("volume", "ls")) == 1
        report.check(
            "unsupported sharing, host paths, escaping targets, and capacity fail before anything starts"
        )

        writer = run("writer", ["volume=data,target=/data"])
        assert (
            session.command("exec", "writer", "--", "/bin/busybox", "ls", "-A", "/data")
            == "lost+found\n"
        )
        shell("writer", "echo persisted > /data/marker; /bin/busybox sync")
        assert read("writer", "/data/marker") == "persisted\n"
        parent = json.loads(
            (root / "attempts" / writer["attempt"] / "status.json").read_bytes()
        )["supervisor"]
        group_path = (
            root
            / "disk-leases/owners"
            / f"{writer['attempt']}-{parent['pid']}-{parent['start_ticks']}.json"
        )
        group = json.loads(group_path.read_bytes())
        assert {"kind": "volume", "id": volume["id"]} in group["disks"]
        assert {"kind": "instance", "id": writer["id"]} in group["disks"]
        before_group = group_path.read_bytes()
        report.check(
            "an empty volume is mounted before launch and shares one lease record with the private disk",
            info("data")["instances"] == [writer["id"]],
        )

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

        denied = session.execute("volume", "rm", "--yes", "data", expected=FAILURE)
        assert "referenced" in denied.stderr
        assert info("data")["instances"] == [writer["id"]]
        session.crash_daemon()
        session.start()
        assert session.inspect("writer")["attempt"] == writer["attempt"]
        assert group_path.read_bytes() == before_group
        assert read("writer", "/data/marker") == "persisted\n"
        report.check(
            "a daemon that restarts keeps the VM, the volume's owner, and its data"
        )

        session.command("stop", "writer")
        assert (
            "referenced"
            in session.execute("volume", "rm", "--yes", "data", expected=FAILURE).stderr
        )
        output = report.root / "download"
        session.command("cp", "writer:/data/marker", output)
        assert output.read_bytes() == b"persisted\n"
        output.write_bytes(b"managed\n")
        session.command("cp", output, "writer:/data/marker")
        session.command("start", "writer")
        assert read("writer", "/data/marker") == "managed\n"
        assert session.inspect("writer")["id"] == writer["id"]
        stop_remove("writer")
        assert info("data")["instances"] == []
        assert backing.stat().st_ino == metadata.st_ino
        report.check(
            "a stopped sandbox still blocks the removal, and cp and start keep the volume's data"
        )

        replacement = run("replacement", ["volume=data,target=/data"])
        assert replacement["id"] != writer["id"]
        assert read("replacement", "/data/marker") == "managed\n"
        stop_remove("replacement")
        report.check("a volume outlives its instance and serves the next one")

        run("reader", ["volume=data,target=/data,mode=ro"])
        assert read("reader", "/data/marker") == "managed\n"
        denied = session.execute(
            "exec", "reader", "--", "sh", "-c", "echo denied > /data/marker", expected=1
        )
        assert "Read-only" in denied.stderr, denied.stderr
        assert read("reader", "/data/marker") == "managed\n"
        stop_remove("reader")
        report.check(
            "a read-only mount reads the data and rejects writes even as guest root"
        )

        removal = str(uuid.uuid4())
        session.command("volume", "rm", "--yes", "data", "--request-id", removal)
        assert not backing.parent.exists()
        assert info(volume["id"])["volume"]["state"] == {"kind": "removed"}
        session.command("volume", "rm", "--yes", "data", "--request-id", removal)
        newer = create("data")
        assert newer["id"] != volume["id"]
        session.command("volume", "rm", "--yes", "data", "--request-id", removal)
        assert info("data")["volume"]["id"] == newer["id"]
        old = session.execute(
            "volume",
            "create",
            "data",
            "--size",
            "32MiB",
            "--request-id",
            request,
            expected=FAILURE,
        )
        assert "was removed" in old.stderr
        session.command("volume", "rm", "--yes", "data")
        report.check(
            "an old request sent again doesn't reach a new volume with the same name"
        )

        create("owned", "--uid", "1001", "--gid", "1002")
        session.import_image(IDENTITY_LAYOUT, "identity")
        session.command(
            "run",
            "-d",
            "--name",
            "nonroot",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--mount",
            "volume=owned,target=/workspace/data",
            "identity",
        )
        assert (
            shell(
                "nonroot",
                "id -u; /bin/busybox stat -c %u:%g /workspace/data; echo owned > /workspace/data/marker",
            )
            == "1001\n1001:1002\n"
        )
        session.command("stop", "nonroot")
        session.command("start", "nonroot")
        assert read("nonroot", "/workspace/data/marker") == "owned\n"
        stop_remove("nonroot")
        session.command("volume", "rm", "--yes", "owned")
        report.check(
            "a volume with an owner serves an image without root across a restart"
        )

        mounts = []
        for index in range(8):
            create(f"disk-{index}")
            mounts.append(f"volume=disk-{index},target=/vol-{index}")
        maximum = run("maximum", mounts, memory=256)
        shell(
            "maximum",
            "for i in 0 1 2 3 4 5 6 7; do echo value-$i > /vol-$i/marker; done",
        )
        stop_remove("maximum")
        run("maximum-reader", [mount + ",mode=ro" for mount in mounts], memory=256)
        for index in range(8):
            assert read("maximum-reader", f"/vol-{index}/marker") == f"value-{index}\n"
        stop_remove("maximum-reader")
        report["maximum_attempt"] = maximum["attempt"]
        for index in range(8):
            session.command("volume", "rm", "--yes", f"disk-{index}")
        report.check("eight volumes map to their drives and mount again read-only")

        create("kept")
        run("writer", ["volume=kept,target=/data"])
        shell("writer", f"echo first > /data/marker; echo {probe} > /data/probe")
        backup = session.json("volume", "backup", "create", "kept", "--name", "kept-1")
        assert backup["state"] == {"kind": "ready"}, backup
        assert [item["id"] for item in info("kept")["backups"]] == [backup["id"]]
        stored = root / "volume-backups" / backup["id"]
        assert any(stored.iterdir()) and not holds_text(stored, probe)
        # The guest thawed the volume: it takes writes after the copy.
        shell("writer", "echo second > /data/marker")
        report.check(
            "a backup of a volume in use holds ciphertext, and the guest writes on"
        )

        copy = session.json("volume", "create", "copy", "--from-backup", "kept-1")
        assert copy["spec"]["size_mib"] == 32
        assert info("copy")["restored_from"]["id"] == backup["id"]
        run("reader", ["volume=copy,target=/data"])
        assert (
            session.command("exec", "reader", "--", "cat", "/data/marker") == "first\n"
        )
        stop_remove("reader")
        session.command("volume", "rm", "--yes", "copy")
        report.check("a new volume from a backup holds the data at the backup")

        old = info("kept")["volume"]["id"]
        session.execute(
            "volume", "restore", "kept", "--backup", "kept-1", expected=FAILURE
        )
        session.command("stop", "writer")
        restored = session.json("volume", "restore", "kept", "--backup", "kept-1")
        assert restored["id"] != old
        assert info("kept")["volume"]["id"] == restored["id"]
        session.command("start", "writer")
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker") == "first\n"
        )
        stop_remove("writer")
        report.check(
            "a restore replaces the volume of a stopped sandbox under its mount"
        )

        session.command(
            "volume",
            "backup",
            "schedule",
            "kept",
            "--schedule",
            "* * * * * *",
            "--keep",
            "2",
        )

        def scheduled():
            return [
                item
                for item in session.json("volume", "backup", "ls", "kept")
                if item["scheduled"]
            ]

        seen = set()

        def rotated():
            current = scheduled()
            seen.update(item["id"] for item in current)
            ready = [item for item in current if item["state"] == {"kind": "ready"}]
            assert len(ready) <= 2, current
            return len(seen) >= 4 and len(ready) == 2

        session.wait(rotated, 60, 0.5, description="the rotation of scheduled backups")
        session.command("volume", "backup", "schedule", "kept", "--off")
        report.check(
            "scheduled backups rotate and keep manual ones",
            any(
                item["id"] == backup["id"]
                for item in session.json("volume", "backup", "ls", "kept")
            ),
        )

        session.command("volume", "rm", "--yes", "kept")
        for item in session.json("volume", "backup", "ls"):
            session.command("volume", "backup", "rm", item["id"])
        assert session.json("volume", "backup", "ls") == []

        report.check(
            "everything removed leaves no directory behind",
            session.json("ps") == []
            and session.json("volume", "ls") == []
            and not list((root / "attempts").iterdir())
            and not list((root / "volumes").iterdir()),
        )
        report.succeed()


if __name__ == "__main__":
    main()
