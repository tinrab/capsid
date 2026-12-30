#!/usr/bin/env python3
"""Named volumes of Firecracker sandboxes on one host: one owner at a time, only
ciphertext on the host, in a volume and in its backup, and growth that keeps the
data, also when the supervisor or the VM is killed while it happens."""

import json
import os
import signal
import uuid

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import ENDED, FAILURE, CliSession, fault_injection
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
        stored = root / "volume-backups"
        assert any(stored.iterdir()) and not holds_text(stored, probe)
        report.check("a backup of a volume in use holds ciphertext")

        def grow(size_mib):
            session.command("stop", "writer")
            session.json("volume", "grow", "kept", "--size", f"{size_mib}MiB")

        def grown(size_mib):
            """The data is there, and the filesystem has the new size without what
            ext4 keeps for itself."""
            assert read("writer", "/data/probe") == f"{probe}\n"
            total = shell(
                "writer", "/bin/busybox df -Pk /data | /bin/busybox tail -n 1"
            ).split()[1]
            assert int(total) > size_mib * 1024 * 0.85, total
            shell(
                "writer",
                f"/bin/busybox head -c {size_mib * 4 // 5 << 20} /dev/zero > /data/filler",
            )
            shell("writer", "/bin/busybox rm /data/filler")

        def observed():
            return session.inspect("writer")["observed"]["kind"]

        grow(96)
        session.command("start", "writer")
        grown(96)

        def measured():
            entry = next(
                entry
                for entry in session.json("volume", "ls")
                if entry["volume"]["spec"]["name"] == "kept"
            )
            usage = entry.get("usage")
            return (
                usage is not None
                and usage["filesystem"]["size_bytes"] > 80 << 20
                and not entry["volume"].get("growing")
            )

        session.wait(measured, 90, description="the use of the grown volume")
        report.check("a volume grows with its data in it, and shows its use")

        if fault_injection(args.capsid):
            grow(160)
            flag = session.pause("volume_grown")
            session.execute("start", "writer", "--timeout", "1s", expected=None)
            supervisor = session.reached(flag, 60)["process"]["pid"]
            os.kill(supervisor, signal.SIGKILL)
            session.resume(flag)
            session.wait(
                lambda: observed() == "unknown",
                60,
                description="the loss of the supervisor",
            )
            session.command("stop", "writer")
            session.command("start", "writer")
            grown(160)
            report.check("a supervisor killed after it extended the file loses nothing")

        grow(224)
        session.command("start", "writer")
        session.command("fault", "kill", "writer")
        session.wait(
            lambda: observed() in ENDED, 60, description="the end of the killed VM"
        )
        session.command("start", "writer")
        grown(224)
        report.check("a VM killed right after its volume grew loses nothing")

        report.succeed()


if __name__ == "__main__":
    main()
