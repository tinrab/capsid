#!/usr/bin/env python3
"""Fit more sandboxes on a host than their sizes would allow.

The suite starts a disposable daemon that may use 6 GiB and promise it four
times. Six sandboxes start whose sizes add up to twice that, and one that
reserves all of its memory. When two of them want theirs, those that nobody uses
fall asleep to make room; an `exec` wakes one, and the others wake once there is
room again. More forks than fit start one after another, while earlier ones fall
asleep. Two that are both busy and don't fit beside each other take turns, with
their memory whole.

With `--cluster`, one of two such busy sandboxes moves to a second worker.

`--runtime gvisor` hides /dev/kvm from the daemon, as on many rented servers, and
takes root.
"""

import subprocess
from functools import partial

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession, details
from cluster_fixture import Cluster
from host_prerequisites import runtime

MEMORY_MIB = 6144

# Whatever the sandboxes may take beyond their reserves needs room for checkpoints,
# and a quarter of a small disk is too little for the forks.
MEMORY = (
    *("--memory", f"{MEMORY_MIB}MiB", "--memory-overcommit", 4),
    *("--checkpoint-storage", f"{4 * MEMORY_MIB}MiB"),
)

SIZE_MIB = 2048

RESERVE_MIB = 512

# So that the disks of all the forks fit in the test VM.
WRITABLE_MIB = 512

FULL_MIB = 1024

CROWD = ("one", "two", "three", "four", "five", "six")

# What two of the crowd take, and what the full one does.
TAKEN_MIB, FULL_TAKEN_MIB = 1700, 700

LARGE_MIB = 4096

# Two of these don't fit beside each other.
LARGE_TAKEN_MIB = 2800

LARGE = ("left", "right")

# Takes as many MiB as it is told, then checks and rewrites them for good, which
# keeps it busy.
WORK = """
import os, random, sys, time, zlib
MIB, COUNT = 1 << 20, int(sys.argv[1])
piece = os.urandom(MIB)
taken, sums = [], []
for number in range(COUNT):
    taken.append(number.to_bytes(4, "big") + piece[4:])
    sums.append(zlib.crc32(taken[-1]))
open("/root/taken", "w").close()
rounds = 0
while True:
    for number in random.sample(range(COUNT), 50):
        if zlib.crc32(taken[number]) != sums[number]:
            open("/root/torn", "a").write(f"piece {number}\\n")
        taken[number] = os.urandom(8) + taken[number][8:]
        sums[number] = zlib.crc32(taken[number])
    rounds += 1
    with open("/root/rounds", "w") as file:
        file.write(str(rounds))
    time.sleep(0.05)
"""

WAIT_TIMEOUT = 90

# One that stands still meanwhile answers no more.
EXEC_TIMEOUT = 10

# More than fit at once with what each of them reserves.
FORKS = 14

FORKS_TIMEOUT = 300

# Each of two busy sandboxes gets a minute at a time.
TURNS_TIMEOUT = 360


class Sandboxes:
    def __init__(self, session, image):
        self.session = session
        self.image = image

    def start(self, name, size, *options):
        self.session.command(
            *("run", "-d", "--name", name, "--memory-mib", size, "-w", "/root"),
            *("--writable-mib", WRITABLE_MIB),
            *(*options, self.image, "--", "sleep", "infinity"),
        )
        self.session.command("fs", "write", name, "/root/work.py", input=WORK)

    def work(self, name, mib):
        self.session.command(
            *("exec", name, "--", "sh", "-c"),
            f"setsid python3 /root/work.py {mib} </dev/null >/root/log 2>&1 &",
        )

    def inspect(self, name):
        return self.session.inspect(name)

    def running(self, name):
        return self.inspect(name)["observed"]["kind"] == "running"

    def asleep(self, name):
        """Why it sleeps, or None."""
        instance = self.inspect(name)
        if instance.get("sleep") and instance["observed"]["kind"] == "stopped":
            return instance["sleep"]["reason"]
        return None

    def has(self, name, path):
        """Whether it has a file; one that sleeps or stands still isn't asked."""
        instance = self.inspect(name)
        if instance["observed"]["kind"] != "running" or instance.get("stalled_since"):
            return False
        found = self.session.execute(
            *("exec", name, "--", "test", "-e", path),
            expected=None,
            timeout=EXEC_TIMEOUT,
        )
        return found.returncode == 0

    def wait(self, predicate, timeout, description):
        return self.session.wait(
            predicate,
            timeout,
            0.5,
            ignored=(subprocess.TimeoutExpired,),
            description=description,
        )

    def wait_taken(self, *names, timeout=WAIT_TIMEOUT):
        for name in names:
            self.wait(
                lambda name=name: self.has(name, "/root/taken"),
                timeout,
                f"the memory of {name}",
            )

    def sound(self, name):
        """Whether its memory is whole and its program goes on."""
        self.session.command(
            *("exec", name, "--", "sh", "-c"),
            "test ! -e /root/torn && before=$(cat /root/rounds) && sleep 3"
            " && test $(cat /root/rounds) -gt $before",
        )
        return True


def crowd(report, sandboxes):
    """Idle sandboxes make room for busy ones and come back."""
    for name in CROWD:
        sandboxes.start(name, SIZE_MIB, "--memory-reserve-mib", RESERVE_MIB)
    sandboxes.start("full", FULL_MIB)
    everyone = (*CROWD, "full")
    report.check(
        "sandboxes start whose sizes add up to more than the memory",
        len(CROWD) * SIZE_MIB + FULL_MIB > MEMORY_MIB
        and all(sandboxes.running(name) for name in everyone),
    )

    working = ("one", "two")
    for name in working:
        sandboxes.work(name, TAKEN_MIB)
    sandboxes.wait_taken(*working)
    asleep = [name for name in CROWD if sandboxes.asleep(name)]
    report["asleep"] = asleep
    report["top"] = sandboxes.session.json("top")["workers"]
    report.check(
        "idle ones fall asleep when others need their memory",
        asleep
        and not set(asleep) & set(working)
        and all(sandboxes.asleep(name) == "pressure" for name in asleep)
        and "pressure"
        in {
            detail["reason"]
            for detail in details(sandboxes.session.json("events"), "asleep")
        },
    )

    sandboxes.work("full", FULL_TAKEN_MIB)
    sandboxes.wait_taken("full")
    report.check(
        "a sandbox that reserves all of its memory gets it and never sleeps",
        sandboxes.running("full"),
    )

    sandboxes.session.command("exec", asleep[0], "--", "true")
    report.check("exec wakes one of them", sandboxes.running(asleep[0]))

    report.check(
        "those who work have their memory whole",
        all(sandboxes.sound(name) for name in (*working, "full")),
    )
    for name in (*working, "full"):
        sandboxes.session.command("stop", name)
    rest = [name for name in CROWD if name not in working]
    report.check(
        "the others wake once there is room",
        sandboxes.wait(
            lambda: all(sandboxes.running(name) for name in rest),
            WAIT_TIMEOUT,
            "those that slept",
        ),
    )
    for name in rest:
        sandboxes.session.command("stop", name)


def forks(report, sandboxes):
    """More forks start than fit, as earlier ones fall asleep."""
    sandboxes.start("origin", SIZE_MIB, "--memory-reserve-mib", RESERVE_MIB)
    sandboxes.session.command("checkpoint", "create", "origin", "--name", "start")
    forked = sandboxes.session.execute(
        *("checkpoint", "fork", "start", "--name", "fork"),
        *("--count", FORKS, "--gradually"),
        timeout=FORKS_TIMEOUT,
    )
    report["forks"] = forked.stderr.splitlines()
    names = [f"fork-{number + 1}" for number in range(FORKS)]
    report.check(
        "forks start that don't fit at once",
        any(sandboxes.asleep(name) for name in names)
        and all(sandboxes.running(name) or sandboxes.asleep(name) for name in names),
    )
    # Stopped ones would keep the disk that the next sandboxes need.
    for name in names:
        sandboxes.session.command("stop", name)
        sandboxes.session.command("rm", name)


def start_large(sandboxes):
    for name in LARGE:
        sandboxes.start(name, LARGE_MIB, "--memory-reserve-mib", RESERVE_MIB)


def turns(report, sandboxes):
    """Two busy sandboxes that don't fit beside each other take turns."""
    start_large(sandboxes)
    for name in LARGE:
        sandboxes.work(name, LARGE_TAKEN_MIB)

    def displaced():
        events = sandboxes.session.json("events")
        return {
            event["name"]
            for event in events
            if {"kind": "asleep", "reason": "displaced"} in event.get("details", [])
        }

    sandboxes.wait(
        lambda: displaced() == set(LARGE),
        TURNS_TIMEOUT,
        "a turn of each busy sandbox",
    )
    report.check(
        "two that are both busy take turns with their memory whole",
        all(
            sandboxes.wait(
                lambda name=name: (
                    sandboxes.has(name, "/root/taken") and sandboxes.sound(name)
                ),
                TURNS_TIMEOUT,
                f"a turn of {name}",
            )
            for name in LARGE
        ),
    )


def cluster(report, session, image):
    """A busy sandbox goes on where there is room."""
    workers = Cluster(report, session, 2, cpus=2)
    session.initialize_cluster()
    nodes = [workers.join(index) for index in range(2)]
    workers.start(0, arguments=MEMORY)
    sandboxes = Sandboxes(session, image)
    start_large(sandboxes)
    workers.start(1, arguments=MEMORY)
    for name in LARGE:
        sandboxes.work(name, LARGE_TAKEN_MIB)
    sandboxes.wait(
        lambda: {sandboxes.inspect(name)["worker"] for name in LARGE} == set(nodes),
        TURNS_TIMEOUT,
        "a move to the other worker",
    )
    # The memory of a gVisor sandbox arrives whole before it goes on.
    sandboxes.wait_taken(*LARGE, timeout=TURNS_TIMEOUT)
    report["moves"] = session.json("moves")
    report.check(
        "one of two busy sandboxes moves to a worker with room",
        all(sandboxes.sound(name) for name in LARGE),
    )


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "image", "cluster", "runtime"
    ).parse_args()
    missing = partial(runtime, args.runtime)
    with suite(args, requires=missing, image=args.image) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=() if args.cluster else MEMORY,
            worker=not args.cluster,
            kvm=args.runtime != "gvisor",
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        # A cluster has no worker yet that says what it runs.
        session.command("pull", "--runtime", args.runtime, args.image, timeout=900)
        if args.cluster:
            cluster(report, session, args.image)
        else:
            sandboxes = Sandboxes(session, args.image)
            crowd(report, sandboxes)
            forks(report, sandboxes)
            turns(report, sandboxes)
        report.succeed()


if __name__ == "__main__":
    main()
