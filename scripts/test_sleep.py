#!/usr/bin/env python3
"""Put idle sandboxes to sleep and wake them on use.

The suite runs a sandbox with `--sleep-after 1m` against a disposable daemon:
it sleeps after a minute with nothing attached, `ps` shows it sleeping, and
`exec` wakes it with its files and processes as it left them. One program in it
keeps changing its memory and checks it after each of the wakes, and another
reads `sleeping` and `woke` from the guest API. `capsid sleep` puts it to
sleep at once; `start`, `capsid fs`, and a port forward wake it; a detached
exec session keeps it awake; a lifetime ends while a sandbox sleeps; and
`stop` discards the checkpoint it sleeps in, so the next start boots it afresh.

With `--cluster`, two workers have room for one sandbox each: a sleeper whose
worker is full wakes on the other one with its memory, its files, and its
volume, and a call to its published port follows it to a worker it moved to
asleep. A sandbox with a standby outlives its worker: killed, it wakes on the
other one.

`--runtime gvisor` hides /dev/kvm from the daemon, as on many rented servers, and
takes root.
"""

import json
import subprocess
import time
import urllib.request
from functools import partial

from acceptance_arguments import suite_parser
from acceptance_http import fetch, unused_port
from acceptance_process import stop, terminal
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from host_prerequisites import runtime
from service_programs import CHURN, WATCH

NAME = "napper"

GUEST_PORT = 8000

# A process that outlives the exec that starts it, so it is no exec session.
BACKGROUND = (
    "setsid sleep 1d </dev/null >/dev/null 2>&1 & echo $! > /root/pid; "
    "cd /root && setsid python3 -m http.server 8000 </dev/null >/dev/null 2>&1 &"
)

# Counts in memory only, and writes each number to the volume.
COUNT = """
import itertools, os, time
for number in itertools.count(1):
    with open("/work/next", "w") as out:
        out.write(str(number))
    os.rename("/work/next", "/work/count")
    time.sleep(0.05)
"""

ALIVE = "kill -0 $(cat /root/pid) && cat /root/note"

# An idle minute, the worker's two-second reports, and the capture.
SLEEP_TIMEOUT = 180

WAKE_TIMEOUT = 180


class Sleeper:
    """A sandbox whose processes and files tell whether it is still the same."""

    def __init__(self, session, name, image, *options, volume=False):
        self.session = session
        self.name = name
        session.command(
            "run",
            "-d",
            "--name",
            name,
            "--memory-mib",
            "256",
            "-w",
            "/root",
            *options,
            image,
            "--",
            "sleep",
            "infinity",
        )
        self.shell(f"echo left in memory > /root/note; {BACKGROUND}")
        if volume:
            session.command("fs", "write", name, "/root/count.py", input=COUNT)
            self.shell("setsid python3 /root/count.py </dev/null >/dev/null 2>&1 &")
            session.wait(lambda: self.count() > 20, 60, 0.2, ignored=(Exception,))
        self.id = self.inspect()["id"]
        self.boot = self.boot_id()

    def shell(self, command, target=None):
        return self.session.command(
            "exec",
            target or self.name,
            "--",
            "sh",
            "-c",
            command,
        )

    def inspect(self):
        return self.session.inspect(self.name)

    def boot_id(self):
        return self.shell("cat /proc/sys/kernel/random/boot_id")

    def count(self):
        return int(self.session.command("fs", "cat", self.name, "/work/count"))

    def asleep(self):
        instance = self.inspect()
        return (
            instance.get("sleep") is not None
            and instance["desired"] == "stopped"
            and instance["observed"]["kind"] == "stopped"
        )

    def sleep(self):
        """Put it to sleep, once its last wake has settled."""
        self.session.wait(
            lambda: (
                self.session.execute("sleep", self.name, expected=None).returncode == 0
            ),
            60,
            1,
            description=f"a request for {self.name} to sleep",
        )
        self.session.wait(
            self.asleep, SLEEP_TIMEOUT, 0.5, description=f"{self.name} sleeping"
        )

    def whole_standby(self):
        """Wait for the whole copy of it on the other worker, while it sleeps."""

        def whole():
            sleep = self.inspect()["sleep"]
            return (sleep.get("standby") or {}).get("whole_since") is not None and sleep

        return self.session.wait(whole, SLEEP_TIMEOUT, 1, description="a whole standby")

    def unchanged(self):
        """Whether it is the instance it was, with its memory and its files."""
        return (
            self.shell(ALIVE) == "left in memory\n"
            and self.boot_id() == self.boot
            and self.inspect()["id"] == self.id
        )


def cluster(report, session, image):
    """Wake sandboxes on a worker other than the one they slept on."""
    workers = Cluster(report, session, 2, cpus=1)
    session.initialize_cluster()
    nodes = [workers.join(index) for index in range(2)]
    workers.start(0)
    session.command("volume", "create", "work", "--node", nodes[0], "--size", "64MiB")
    port = unused_port()
    plain = Sleeper(session, "plain", image, "-p", f"127.0.0.1:{port}:{GUEST_PORT}")
    plain.sleep()
    stateful = Sleeper(
        session, "stateful", image, "--mount", "volume=work,target=/work", volume=True
    )
    counted = stateful.count()
    stateful.sleep()
    occupant = Sleeper(session, "occupant", image)
    workers.start(1)
    assert all(
        sandbox.inspect()["worker"] == nodes[0]
        for sandbox in (plain, stateful, occupant)
    )

    started = time.monotonic()
    plain.shell("true")
    report["wake_elsewhere_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "exec wakes a sandbox on the other worker when its own is full",
        plain.inspect()["worker"] == nodes[1] and plain.unchanged(),
    )
    plain.sleep()

    started = time.monotonic()
    stateful.shell("true", target=stateful.id)
    report["wake_elsewhere_with_volume_seconds"] = round(time.monotonic() - started, 3)
    after = stateful.count()
    session.wait(lambda: stateful.count() > after, 30, 0.2, description="counting")
    volume = session.json("volume", "inspect", "work")["volume"]
    report.check(
        "a sandbox with a volume wakes there too, and goes on counting",
        after >= counted
        and stateful.unchanged()
        and stateful.inspect()["worker"] == volume["worker"] == nodes[1],
    )

    session.command("stop", "occupant")
    plain.shell("true")
    report.check(
        "a sandbox wakes again on a worker it once left",
        plain.inspect()["worker"] == nodes[0] and plain.unchanged(),
    )

    session.command("stop", "stateful")
    plain.sleep()
    session.command("move", "plain", "--node", nodes[1])
    moved = plain.inspect()
    report.check(
        "a sandbox moves asleep",
        moved["worker"] == nodes[1] and plain.asleep(),
    )
    answer = session.wait(
        lambda: fetch(port, "/note"),
        WAKE_TIMEOUT,
        0.5,
        ignored=(OSError,),
        description="a connection to the port of a sandbox that moved asleep",
    )
    report.check(
        "a connection to its published port wakes it on its new worker",
        answer == b"left in memory\n"
        and plain.inspect()["worker"] == nodes[1]
        and plain.unchanged(),
    )
    session.command("stop", "plain")
    for name in ("plain", "stateful", "occupant"):
        session.command("rm", name)
    standby(report, session, image, workers)


def standby(report, session, image, workers):
    """Lose the worker of a sandbox that sleeps, with a copy on the other one."""
    nodes = workers.nodes
    session.command("volume", "create", "kept", "--node", nodes[0], "--size", "64MiB")
    guarded = Sleeper(
        session,
        "guarded",
        image,
        "--standby",
        "asleep",
        "--mount",
        "volume=kept,target=/work",
        volume=True,
    )
    first = guarded.inspect()
    counted = guarded.count()
    guarded.sleep()
    slept = guarded.whole_standby()
    report.check(
        "a sleeping sandbox gets a standby on the other worker",
        first["worker"] == nodes[0] and slept["standby"]["node"] == nodes[1],
    )

    workers.kill(0)

    # Until it has missed a heartbeat, a call would still go to the dead worker.
    def silent():
        listed = session.json("cluster", "nodes")
        node = next(node for node in listed if node["id"] == nodes[0])
        return node["observation_age_ms"] > 3000

    session.wait(silent, 30, 0.1, description="a missed heartbeat")
    started = time.monotonic()
    guarded.shell("true")
    report["failover_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "an exec wakes it at its standby when its worker is gone",
        guarded.inspect()["worker"] == nodes[1]
        and guarded.unchanged()
        and guarded.count() >= counted,
    )


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "image", "cluster", "runtime"
    ).parse_args()
    missing = partial(runtime, args.runtime)
    with suite(args, requires=missing, image=args.image) as report:
        kvm = args.runtime != "gvisor"
        root = report.state()
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            worker=not args.cluster,
            kvm=kvm,
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        # A cluster has no worker yet that says what it runs.
        session.command("pull", "--runtime", args.runtime, args.image, timeout=900)
        if args.cluster:
            cluster(report, session, args.image)
            report.succeed()
            return

        def inspect():
            return session.inspect(NAME)

        def asleep():
            instance = inspect()
            return (
                instance.get("sleep") is not None
                and instance["desired"] == "stopped"
                and instance["observed"]["kind"] == "stopped"
            )

        def sleeping_in_ps():
            return any(
                instance["spec"]["name"] == NAME
                and instance.get("sleep") is not None
                and instance["desired"] == "stopped"
                for instance in session.json("ps")
            )

        # A sandbox that is still waking answers busy until the wake settles.
        def put_to_sleep():
            session.wait(
                lambda: session.execute("sleep", NAME, expected=None).returncode == 0,
                60,
                1,
                description="a sleep request",
            )
            return session.wait(asleep, SLEEP_TIMEOUT, 0.5, description="a sleep")

        def remembers():
            woke = session.execute("exec", NAME, "--", "sh", "-c", ALIVE)
            return woke.stdout == "left in memory\n"

        session.command(
            "run",
            "-d",
            "--name",
            NAME,
            "--sleep-after",
            "1m",
            *(["--track-changes"] if kvm else []),
            "-w",
            "/root",
            args.image,
            "--",
            "sleep",
            "infinity",
        )
        session.command(
            "exec",
            NAME,
            "--",
            "sh",
            "-c",
            f"echo left in memory > /root/note; {BACKGROUND}",
        )
        for path, program in (("watch", WATCH), ("churn", CHURN)):
            session.command("fs", "write", NAME, f"/root/{path}.py", input=program)
            session.command(
                "exec",
                NAME,
                "--",
                "sh",
                "-c",
                f"setsid python3 /root/{path}.py </dev/null >/dev/null 2>&1 &",
            )
        first = inspect()["attempt"]
        started = time.monotonic()
        session.wait(asleep, SLEEP_TIMEOUT, 1, description="an idle sleep")
        report["idle_sleep_seconds"] = round(time.monotonic() - started, 3)
        slept = inspect()["sleep"]
        report.check(
            "a sandbox idle for its sleep-after sleeps, and ps shows it sleeping",
            slept["reason"] == "idle" and sleeping_in_ps(),
        )

        started = time.monotonic()
        report.check(
            "exec wakes a sleeping sandbox with its files and processes",
            remembers(),
        )
        report["exec_wake_seconds"] = round(time.monotonic() - started, 3)
        woke = inspect()
        report.check(
            "a woken sandbox runs a new attempt of the same instance",
            woke["attempt"] != first and woke["desired"] == "running",
        )

        def events():
            text = session.command("fs", "cat", NAME, "/root/events")
            return [json.loads(line) for line in text.splitlines()]

        heard = session.wait(
            lambda: (
                [event for event in events() if event["kind"] == "woke"] and events()
            ),
            30,
            0.5,
            description="the guest hearing it woke",
        )
        report.check(
            "a program in the sandbox hears it is about to sleep, then that it woke",
            [event["kind"] for event in heard] == ["sleeping", "woke"]
            and heard[1]["slept_ms"] > 0,
        )

        put_to_sleep()
        report.check(
            "capsid sleep puts a sandbox to sleep at once",
            inspect()["sleep"]["reason"] == "requested",
        )
        session.command("start", NAME)
        session.wait(
            lambda: inspect()["observed"]["kind"] == "running",
            WAKE_TIMEOUT,
            0.5,
            description="a start waking the sandbox",
        )
        report.check("start wakes a sleeping sandbox", remembers())

        put_to_sleep()
        read = session.command("fs", "cat", NAME, "/root/note")
        report.check(
            "capsid fs wakes a sleeping sandbox",
            read == "left in memory\n" and not asleep(),
        )

        put_to_sleep()
        local = unused_port()
        forward = session.spawn(
            *("forward", NAME, f"{local}:{GUEST_PORT}"),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:

            def served():
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{local}/note", timeout=5
                ) as response:
                    return response.read().decode()

            answer = session.wait(
                served, WAKE_TIMEOUT, 0.5, ignored=(OSError,), description="a forward"
            )
        finally:
            stop(forward, 30)
        report.check(
            "a port forward wakes a sleeping sandbox and reaches its server",
            answer == "left in memory\n",
        )

        # A lifetime that ends while its sandbox sleeps, checked after the
        # waits below.
        session.command(
            "run",
            "-d",
            "--name",
            "brief",
            "--lifetime",
            "2m",
            args.image,
            "--",
            "sleep",
            "infinity",
        )
        brief_started = time.monotonic()
        session.wait(
            lambda: session.inspect("brief")["observed"]["kind"] == "running",
            WAKE_TIMEOUT,
            0.5,
            description="a sandbox with a lifetime starting",
        )
        session.command("sleep", "brief")

        held = session.command("exec", "-d", NAME, "--", "sleep", "90").strip()
        report["held_request"] = held
        time.sleep(70)
        awake = inspect()
        report.check(
            "a detached exec session keeps a sandbox awake past its sleep-after",
            awake.get("sleep") is None and awake["observed"]["kind"] == "running",
        )

        def ended():
            brief = session.inspect("brief")
            return (
                brief.get("sleep") is None
                and brief["desired"] == "stopped"
                and brief["observed"]["kind"] == "stopped"
            )

        session.wait(ended, 120, 1, description="a lifetime ending in sleep")
        report["brief_seconds"] = round(time.monotonic() - brief_started, 3)
        report.check(
            "a sandbox whose lifetime ends while it sleeps stays stopped, without its checkpoint",
            time.monotonic() - brief_started >= 100,
        )
        session.command("rm", "brief")

        churned = "test -e /root/churning && ! test -e /root/torn"
        report.check(
            "a program that keeps changing its memory finds it whole after every wake",
            session.execute(
                "exec", NAME, "--", "sh", "-c", churned, expected=None
            ).returncode
            == 0,
        )

        put_to_sleep()
        checkpoint = inspect()["sleep"]["checkpoint"]
        session.command("stop", NAME)
        stopped = inspect()
        report.check(
            "stop discards the checkpoint a sandbox sleeps in",
            stopped.get("sleep") is None
            and all(
                record["id"] != checkpoint or record["state"]["kind"] != "ready"
                for record in session.json("checkpoint", "ls")
            ),
        )
        session.command("start", NAME)
        session.wait(
            lambda: inspect()["observed"]["kind"] == "running",
            WAKE_TIMEOUT,
            0.5,
            description="a fresh boot",
        )
        fresh = session.execute("exec", NAME, "--", "sh", "-c", ALIVE, expected=None)
        report.check(
            "after a stop, start boots the sandbox afresh",
            fresh.returncode != 0
            and session.command("exec", NAME, "--", "cat", "/root/note")
            == "left in memory\n",
        )

        put_to_sleep()
        session.command("rm", NAME)
        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        report.check(
            "a sleeping sandbox can be removed, and nothing outlives the suite"
        )
        report.succeed()


if __name__ == "__main__":
    main()
