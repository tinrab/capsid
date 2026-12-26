#!/usr/bin/env python3
"""Fit more sandboxes on a host than their sizes would allow.

The suite starts a disposable daemon that may use 6 GiB and promise it four
times. Sandboxes that reserve less than their size start although their sizes
add up to more than that. One that takes memory fast gets it while there is
some. When the others want theirs too, some stand still and `inspect` says so,
nothing is killed, and a sandbox that reserves all of its memory gets all of it.
Once one is stopped, the others go on with their memory whole.
"""

import subprocess

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession, details

MEMORY_MIB = 6144

SIZE_MIB = 1536

RESERVE_MIB = 512

FULL_MIB = 1024

TAKEN_MIB = 1150

RESERVING = ("one", "two", "three", "four")

# Takes as many MiB as it is told, checks that they are what it wrote, and keeps
# them.
TAKE = """
import os, sys, time, zlib
MIB = 1 << 20
piece = os.urandom(MIB)
taken = []
for number in range(int(sys.argv[1])):
    taken.append(number.to_bytes(4, "big") + piece[4:])
for number, memory in enumerate(taken):
    if memory != number.to_bytes(4, "big") + piece[4:]:
        sys.exit("the memory changed")
open("/root/taken", "w").close()
time.sleep(1 << 20)
"""

TAKE_TIMEOUT = 60

# One that comes to a stand meanwhile answers no more.
EXEC_TIMEOUT = 10


class Sandboxes:
    def __init__(self, session, image):
        self.session = session
        self.image = image

    def start(self, name, size, *options):
        self.session.command(
            *("run", "-d", "--name", name, "--memory-mib", size, "-w", "/root"),
            *(*options, self.image, "--", "sleep", "infinity"),
        )
        self.session.command("fs", "write", name, "/root/take.py", input=TAKE)

    def take(self, name, mib):
        self.session.command(
            *("exec", name, "--", "sh", "-c"),
            f"setsid python3 /root/take.py {mib} </dev/null >/root/log 2>&1 &",
        )

    def taken(self, name):
        """Whether it has what it asked for; one that stands still can't say."""
        if self.stalled(name):
            return False
        found = self.session.execute(
            *("exec", name, "--", "test", "-e", "/root/taken"),
            expected=None,
            timeout=EXEC_TIMEOUT,
        )
        return found.returncode == 0

    def wait_taken(self, names):
        self.session.wait(
            lambda: all(self.taken(name) for name in names),
            TAKE_TIMEOUT,
            0.5,
            ignored=(subprocess.TimeoutExpired,),
            description=f"the memory of {', '.join(names)}",
        )

    def stalled(self, name):
        return self.session.inspect(name).get("stalled_since") is not None

    def running(self, name):
        return self.session.inspect(name)["observed"]["kind"] == "running"


def main():
    args = suite_parser(__doc__, "capsid", "assets", "image").parse_args()
    with suite(args, image=args.image) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=("--memory", f"{MEMORY_MIB}MiB", "--memory-overcommit", 4),
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        session.command("pull", args.image, timeout=900)
        sandboxes = Sandboxes(session, args.image)

        for name in RESERVING:
            sandboxes.start(name, SIZE_MIB, "--memory-reserve-mib", RESERVE_MIB)
        sandboxes.start("full", FULL_MIB)
        report.check(
            "sandboxes start whose sizes add up to more than the memory",
            len(RESERVING) * SIZE_MIB + FULL_MIB > MEMORY_MIB
            and all(sandboxes.running(name) for name in (*RESERVING, "full")),
        )

        sandboxes.take("one", TAKEN_MIB)
        sandboxes.wait_taken(["one"])
        report.check("one of them gets more than it reserved", True)

        for name in ("two", "three", "four"):
            sandboxes.take(name, TAKEN_MIB)
        session.wait(
            lambda: any(sandboxes.stalled(name) for name in RESERVING),
            TAKE_TIMEOUT,
            0.2,
            description="a sandbox that stands still",
        )
        sandboxes.take("full", 700)
        sandboxes.wait_taken(["full"])
        report.check(
            "a sandbox that reserves all of its memory gets it while others stand still",
            any(sandboxes.stalled(name) for name in RESERVING),
        )
        report["top"] = session.json("top")["workers"]
        report.check(
            "nothing is killed",
            all(sandboxes.running(name) for name in (*RESERVING, "full")),
        )

        session.command("stop", "one")
        session.command("stop", "full")
        sandboxes.wait_taken(["two", "three", "four"])
        events = session.json("events")
        report.check(
            "they go on with their memory whole once others stop",
            details(events, "stalled") and details(events, "resumed"),
        )
        report.succeed()


if __name__ == "__main__":
    main()
