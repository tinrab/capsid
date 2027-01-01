#!/usr/bin/env python3
"""Faults of the disks of a Firecracker sandbox: a slow volume, a full one, one
that fails, and writes that no program synced and that are gone after a kill."""

import os
import time

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession

# Each sync takes several requests to the disk.
SYNCS = "for i in 1 2 3 4 5 6 7 8 9 10; do echo $i > /data/slow; busybox sync; done"

PER_SECOND = 4


def main():
    args = suite_parser(__doc__, "capsid", "app", "assets").parse_args()
    with suite(args, host_kernel=os.uname().release) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        report.diagnose(session, {"db": ("inspect", "db"), "faults": ("fault", "ls")})

        def shell(script, expected=0):
            return session.execute(
                *("exec", "db", "--", "sh", "-c", script), expected=expected
            )

        def inject(kind, *options):
            return session.json("fault", kind, "db", *options)["id"]

        def ended(fault):
            """Waits until the fault killed the sandbox and it runs again."""
            session.wait(
                lambda: (
                    session.json("fault", "inspect", fault)["state"]["kind"] == "ended"
                    and session.inspect("db")["attempt"] != attempt
                    and session.inspect("db")["observed"]["kind"] == "running"
                ),
                timeout=60,
                description="another attempt after the fault",
            )

        def applied(script, fault):
            """Waits until the script, which a fault makes fail, does so."""
            session.wait(
                lambda: shell(script, expected=None).returncode != 0,
                timeout=20,
                description=f"the effect of {fault}",
            )

        session.start()
        session.import_image(args.app, "fixture")
        session.json("volume", "create", "data", "--size", "32MiB")
        session.command(
            *("run", "-d", "--name", "db", "--restart", "unless_stopped"),
            *("--mount", "volume=data,target=/data", "fixture"),
        )

        def syncing():
            started = time.monotonic()
            shell(SYNCS)
            return time.monotonic() - started

        usual = syncing()
        slow = inject("disk-slow", "--per-second", PER_SECOND)
        session.wait(
            lambda: syncing() > usual + 2,
            timeout=60,
            description="a slow volume",
        )
        session.command("fault", "rm", slow)
        session.wait(
            lambda: syncing() < usual + 1,
            timeout=60,
            description="the volume's usual speed",
        )
        report.check("a slow volume is as fast as before once the fault ends")

        full = inject("disk-full", "--volume", "/data")
        write = "file=/data/new.$$; echo x > $file && busybox fsync $file"
        applied(write, "disk-full")
        refused = shell(write, expected=None)
        assert "No space left" in refused.stderr, refused
        session.command("fault", "rm", full)
        session.wait(
            lambda: shell(write, expected=None).returncode == 0,
            timeout=20,
            description="free space",
        )
        report.check("a full volume takes no data until the fault ends")

        attempt = session.inspect("db")["attempt"]
        lost = inject("lose-writes", "--for", "20s")
        session.wait(
            lambda: (
                shell(
                    "busybox cat /proc/sys/vm/dirty_writeback_centisecs"
                ).stdout.strip()
                == "0"
            ),
            timeout=20,
            description="the start of lose-writes",
        )
        # Usually ext4 and the kernel would write these files within 5 and 30
        # seconds of their own accord.
        shell("echo kept > /data/synced; busybox sync")
        shell("echo gone > /data/unsynced; echo gone > /unsynced")
        ended(lost)
        assert shell("busybox cat /data/synced").stdout == "kept\n"
        assert shell("busybox ls /data/unsynced /unsynced", expected=None).stdout == ""
        report.check("only what a program synced is there after lose-writes")

        attempt = session.inspect("db")["attempt"]
        failing = inject("disk-fail", "--for", "15s")
        applied("echo lost > /data/failed && busybox fsync /data/failed", "disk-fail")
        ended(failing)
        assert shell("busybox cat /data/synced").stdout == "kept\n"
        shell("echo again > /data/after; busybox sync")
        report.check("a volume that failed works again in the next attempt")

        session.refused(
            *("fault", "disk-full", "db", "--volume", "/other"),
            contains="mounts no volume at /other",
        )
        report.succeed()


if __name__ == "__main__":
    main()
