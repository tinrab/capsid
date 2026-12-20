#!/usr/bin/env python3
"""Put idle Firecracker sandboxes to sleep and wake them on use.

The suite runs a sandbox with `--sleep-after 1m` against a disposable daemon:
it sleeps after a minute with nothing attached, `ps` shows it sleeping, and
`exec` wakes it with its files and processes as it left them, and a program
in it reads `sleeping` and `woke` from the guest API. `capsid sleep` puts it to
sleep at once; `start`, `capsid fs`, and a port forward wake it; a detached
exec session and a hold keep it awake; a lifetime ends while a sandbox sleeps;
a sandbox on a private network sleeps and wakes serving its service;
and `stop` discards the checkpoint it sleeps in, so the next start boots it
afresh. A guest that frees 512 MiB gives it back to the host through the
balloon, booted and after a wake.

With `--cluster`, two workers have room for one sandbox each: a sleeper whose
worker is full wakes on the other one with its memory, its files, and its
volume, and a call to its published port follows it to a worker it moved to
asleep. A sandbox with a standby outlives its worker: killed, it wakes on the
other one, and forgotten, it sleeps on there. One with saves keeps a standby in
place of its save while it sleeps.
"""

import json
import socket
import subprocess
import time
import urllib.request

from acceptance_arguments import suite_parser
from acceptance_http import fetch
from acceptance_process import resources, terminal
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster

IMAGE = "docker.io/library/python:3.13-slim"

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

# A program in the guest that writes the sandbox's lifecycle events to a file.
WATCH = """
import json, time, urllib.request
after = 0
while True:
    url = f"http://127.0.0.1:7377/v1/self/events?after={after}&wait_ms=30000"
    try:
        with urllib.request.urlopen(url, timeout=40) as response:
            page = json.load(response)
    except OSError:
        time.sleep(0.2)
        continue
    with open("/root/events", "a") as out:
        for event in page["events"]:
            out.write(json.dumps(event) + "\\n")
    after = page["next"]
"""

# Holds 512 MiB until it is killed.
ALLOCATE = """
import time
held = bytes([1]) * (512 << 20)
open("/root/held", "w").close()
time.sleep(600)
"""

# What the VMM must give back of the 512 MiB.
GIVEN_BACK_MIB = 384

HOLD = (
    "import json, sys, urllib.request; urllib.request.urlopen(urllib.request.Request("
    "'http://127.0.0.1:7377/v1/self/hold', method='POST', "
    "data=json.dumps({'seconds': int(sys.argv[1])}).encode(), "
    "headers={'content-type': 'application/json'})).read()"
)

# An idle minute, the worker's two-second reports, and the capture.
SLEEP_WAIT = 180

WAKE_WAIT = 180


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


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
            timeout=300,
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
            timeout=WAKE_WAIT,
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
                self.session.execute(
                    "sleep", self.name, expected=None, timeout=WAKE_WAIT
                ).returncode
                == 0
            ),
            60,
            1,
            description=f"a request for {self.name} to sleep",
        )
        self.session.wait(
            self.asleep, SLEEP_WAIT, 0.5, description=f"{self.name} sleeping"
        )

    def whole_standby(self):
        """Wait for the whole copy of it on the other worker, while it sleeps."""

        def whole():
            sleep = self.inspect()["sleep"]
            return (sleep.get("standby") or {}).get("whole_since") is not None and sleep

        return self.session.wait(whole, SLEEP_WAIT, 1, description="a whole standby")

    def unchanged(self):
        """Whether it is the instance it was, with its memory and its files."""
        return (
            self.shell(ALIVE) == "left in memory\n"
            and self.boot_id() == self.boot
            and self.inspect()["id"] == self.id
        )


def cluster(session, report, image):
    """Wake sandboxes on a worker other than the one they slept on."""
    workers = Cluster(report, session, 2, cpus=1)
    session.initialize_cluster(f"127.0.0.1:{free_port()}")
    nodes = [workers.join(index) for index in range(2)]
    workers.start(0)
    session.command(
        "volume", "create", "work", "--node", nodes[0], "--size", "64MiB", timeout=120
    )
    port = free_port()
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

    session.command("stop", "occupant", timeout=WAKE_WAIT)
    plain.shell("true")
    report.check(
        "a sandbox wakes again on a worker it once left",
        plain.inspect()["worker"] == nodes[0] and plain.unchanged(),
    )

    session.command("stop", "stateful", timeout=WAKE_WAIT)
    plain.sleep()
    session.command("move", "plain", "--node", nodes[1], timeout=300)
    moved = plain.inspect()
    report.check(
        "a sandbox moves asleep",
        moved["worker"] == nodes[1] and plain.asleep(),
    )
    answer = session.wait(
        lambda: fetch(port, "/note"),
        WAKE_WAIT,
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
    session.command("stop", "plain", timeout=WAKE_WAIT)
    for name in ("plain", "stateful", "occupant"):
        session.command("rm", name, timeout=WAKE_WAIT)
    standby(session, report, image, workers)


def standby(session, report, image, workers):
    """Lose the workers of sandboxes that sleep, with a copy on the other one."""
    nodes = workers.nodes
    session.command(
        "volume", "create", "kept", "--node", nodes[0], "--size", "64MiB", timeout=120
    )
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

    workers.start(0)
    left = [
        guarded.id,
        first["attempt"],
        slept["checkpoint"],
        first["spec"]["mounts"][0]["volume"],
    ]
    session.wait(
        lambda: not files_of(workers.workers[0].root, left),
        120,
        1,
        description="the old worker removing what it had",
    )
    report.check(
        "its old worker removes every file of it once it is back",
        guarded.unchanged(),
    )

    saved = Sleeper(session, "saved", image, "--standby", "always")

    def save():
        return saved.inspect().get("saves", {}).get("latest")

    session.wait(save, SLEEP_WAIT, 1, description="a save of the running sandbox")
    saved.sleep()
    saved.whole_standby()
    session.wait(
        lambda: not save(), SLEEP_WAIT, 1, description="the removal of the save"
    )
    report.check(
        "a sandbox with saves has a standby instead once it sleeps", saved.unchanged()
    )
    session.command("stop", saved.id, timeout=60)
    session.command("rm", saved.id, timeout=60)

    guarded.sleep()
    guarded.whole_standby()
    single = Sleeper(session, "single", image, "--node", nodes[1])
    single.sleep()
    workers.kill(1)
    session.command("cluster", "forget", nodes[1], timeout=60)
    session.wait(
        lambda: guarded.inspect()["worker"] == nodes[0] and guarded.asleep(),
        60,
        0.5,
        description="the sandbox sleeping at its standby",
    )
    lost = single.inspect()
    report.check(
        "after a forget one with a standby sleeps on there, and one without failed",
        lost["observed"]["kind"] == "failed" and lost.get("sleep") is None,
    )
    report.check("it wakes there as it was", guarded.unchanged())


def files_of(root, ids):
    """What `root` has named after one of `ids`, but for the records of removed disks."""
    return [
        path
        for path in root.rglob("*")
        if any(id in path.name for id in ids) and path.parent.name != "disk-leases"
    ]


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()
    with suite(args, "csl", image=args.image) as report:
        root, output = report.root, report.directory
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.assets.resolve(),
            worker=not args.cluster,
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("pull", args.image, timeout=900)
        if args.cluster:
            cluster(session, report, args.image)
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
                lambda: (
                    session.execute(
                        "sleep", NAME, expected=None, timeout=WAKE_WAIT
                    ).returncode
                    == 0
                ),
                60,
                1,
                description="a sleep request",
            )
            return session.wait(asleep, SLEEP_WAIT, 0.5, description="a sleep")

        def remembers():
            woke = session.execute(
                "exec", NAME, "--", "sh", "-c", ALIVE, timeout=WAKE_WAIT
            )
            return woke.stdout == "left in memory\n"

        session.refused(
            "run",
            "-d",
            "--name",
            "short",
            "--sleep-after",
            "10s",
            args.image,
            contains="1 minute to 30 days",
        )
        session.refused(
            "run",
            "-d",
            "--name",
            "docker",
            "--runtime",
            "docker",
            "--sleep-after",
            "1m",
            args.image,
            contains="only a Firecracker sandbox can sleep",
        )
        report.check(
            "a sleep after less than a minute, or outside Firecracker, is refused"
        )

        session.command(
            "run",
            "-d",
            "--name",
            NAME,
            "--sleep-after",
            "1m",
            "-w",
            "/root",
            args.image,
            "--",
            "sleep",
            "infinity",
            timeout=300,
        )
        session.command(
            "exec",
            NAME,
            "--",
            "sh",
            "-c",
            f"echo left in memory > /root/note; {BACKGROUND}",
        )
        session.command("fs", "write", NAME, "/root/watch.py", input=WATCH)
        session.command(
            "exec",
            NAME,
            "--",
            "sh",
            "-c",
            "setsid python3 /root/watch.py </dev/null >/dev/null 2>&1 &",
        )
        first = inspect()["attempt"]
        started = time.monotonic()
        session.wait(asleep, SLEEP_WAIT, 1, description="an idle sleep")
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
        report["guest_events"] = heard
        report.check(
            "a program in the sandbox hears it is about to sleep, then that it woke",
            [event["kind"] for event in heard] == ["sleeping", "woke"]
            and heard[1]["slept_ms"] > 0,
        )
        report["vmgenid"] = session.execute(
            "exec",
            NAME,
            "--",
            "sh",
            "-c",
            "ls -d /sys/bus/*/drivers/vmgenid 2>/dev/null",
            expected=None,
        ).stdout.split()

        put_to_sleep()
        report.check(
            "capsid sleep puts a sandbox to sleep at once",
            inspect()["sleep"]["reason"] == "requested",
        )
        session.command("start", NAME, timeout=WAKE_WAIT)
        session.wait(
            lambda: inspect()["observed"]["kind"] == "running",
            WAKE_WAIT,
            0.5,
            description="a start waking the sandbox",
        )
        report.check("start wakes a sleeping sandbox", remembers())

        put_to_sleep()
        read = session.command("fs", "cat", NAME, "/root/note", timeout=WAKE_WAIT)
        report.check(
            "capsid fs wakes a sleeping sandbox",
            read == "left in memory\n" and not asleep(),
        )

        put_to_sleep()
        local = free_port()
        forward = subprocess.Popen(
            [
                str(session.capsid),
                "--socket",
                str(session.socket_path),
                "forward",
                NAME,
                f"{local}:{GUEST_PORT}",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        try:

            def served():
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{local}/note", timeout=5
                ) as response:
                    return response.read().decode()

            answer = session.wait(
                served, WAKE_WAIT, 0.5, ignored=(OSError,), description="a forward"
            )
        finally:
            forward.terminate()
            forward.wait(timeout=30)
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
            timeout=300,
        )
        brief_started = time.monotonic()
        session.wait(
            lambda: session.inspect("brief")["observed"]["kind"] == "running",
            WAKE_WAIT,
            0.5,
            description="a sandbox with a lifetime starting",
        )
        session.command("sleep", "brief", timeout=WAKE_WAIT)

        held = session.command(
            "exec", "-d", NAME, "--", "sleep", "100", timeout=WAKE_WAIT
        ).strip()
        report["held_request"] = held
        time.sleep(80)
        awake = inspect()
        report.check(
            "a detached exec session keeps a sandbox awake past its sleep-after",
            awake.get("sleep") is None and awake["observed"]["kind"] == "running",
        )

        # The session ends 20 seconds into the hold, which outlasts it by more
        # than the sleep-after.
        session.command("exec", NAME, "--", "python3", "-c", HOLD, "100")
        time.sleep(85)
        awake = inspect()
        report.check(
            "a hold keeps a sandbox awake past its sleep-after",
            awake.get("sleep") is None and awake["observed"]["kind"] == "running",
        )
        session.command("exec", NAME, "--", "python3", "-c", HOLD, "0")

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
        session.command("rm", "brief", timeout=WAKE_WAIT)

        # A sandbox on a private network sleeps, and wakes into an attempt
        # with fresh routes to the service it provides.
        session.command("network", "create", "naps", "--service", "web:8000")
        session.command(
            "run",
            "-d",
            "--name",
            "networked",
            "--sleep-after",
            "1m",
            "--network",
            "naps",
            "--private-service",
            "web:8000",
            "--allow-service",
            "web:8000",
            "-w",
            "/root",
            args.image,
            "--",
            "sleep",
            "infinity",
            timeout=300,
        )
        session.command(
            "exec",
            "networked",
            "--",
            "sh",
            "-c",
            f"echo left in memory > /root/note; {BACKGROUND}",
        )
        call = (
            "import urllib.request; "
            "print(urllib.request.urlopen('http://web:8000/note', timeout=10).read().decode(), end='')"
        )
        session.wait(
            lambda: (
                session.execute(
                    "exec", "networked", "--", "python3", "-c", call, expected=None
                ).stdout
                == "left in memory\n"
            ),
            60,
            1,
            description="the private service",
        )
        session.command("sleep", "networked", timeout=WAKE_WAIT)
        session.wait(
            lambda: (
                session.inspect("networked").get("sleep") is not None
                and session.inspect("networked")["observed"]["kind"] == "stopped"
            ),
            SLEEP_WAIT,
            0.5,
            description="a sleep on a private network",
        )
        woke = session.execute(
            "exec", "networked", "--", "python3", "-c", call, timeout=WAKE_WAIT
        )
        report.check(
            "a sandbox on a private network sleeps and wakes serving its service",
            woke.stdout == "left in memory\n",
        )
        session.command("stop", "networked", timeout=WAKE_WAIT)
        session.command("rm", "networked", timeout=WAKE_WAIT)

        put_to_sleep()
        checkpoint = inspect()["sleep"]["checkpoint"]
        session.command("stop", NAME, timeout=WAKE_WAIT)
        stopped = inspect()
        report.check(
            "stop discards the checkpoint a sandbox sleeps in",
            stopped.get("sleep") is None
            and all(
                record["id"] != checkpoint or record["state"]["kind"] != "ready"
                for record in session.json("checkpoint", "ls")
            ),
        )
        session.command("start", NAME, timeout=WAKE_WAIT)
        session.wait(
            lambda: inspect()["observed"]["kind"] == "running",
            WAKE_WAIT,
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

        def vmm_mib(name):
            attempt = session.inspect(name)["attempt"]
            status = json.loads(
                (root / "attempts" / attempt / "status.json").read_text()
            )
            return resources(status["runtime"]["process"]["pid"])["rss_kib"] // 1024

        def gives_back(name):
            session.command(
                "exec",
                name,
                "--",
                "sh",
                "-c",
                "rm -f /root/held; setsid python3 /root/allocate.py "
                "</dev/null >/dev/null 2>&1 & echo $! > /root/allocator",
            )
            session.wait(
                lambda: (
                    session.execute(
                        "exec", name, "--", "test", "-e", "/root/held", expected=None
                    ).returncode
                    == 0
                ),
                60,
                0.5,
                description="the guest holding 512 MiB",
            )
            held = vmm_mib(name)
            session.command(
                "exec", name, "--", "sh", "-c", "kill $(cat /root/allocator)"
            )
            freed = session.wait(
                lambda: (mib := vmm_mib(name)) <= held - GIVEN_BACK_MIB and mib,
                60,
                1,
                description="the VMM giving memory back",
            )
            return {"held_mib": held, "freed_mib": freed}

        session.command(
            "run",
            "-d",
            "--name",
            "roomy",
            "--memory-mib",
            "1024",
            args.image,
            "--",
            "sleep",
            "infinity",
            timeout=300,
        )
        session.wait(
            lambda: session.inspect("roomy")["observed"]["kind"] == "running",
            WAKE_WAIT,
            0.5,
            description="a sandbox with a gibibyte",
        )
        session.command("fs", "write", "roomy", "/root/allocate.py", input=ALLOCATE)
        report["booted_balloon"] = gives_back("roomy")
        report.check("a booted guest gives freed memory back to the host")
        session.command("sleep", "roomy", timeout=WAKE_WAIT)
        session.wait(
            lambda: session.inspect("roomy")["observed"]["kind"] == "stopped",
            SLEEP_WAIT,
            0.5,
            description="the sandbox with a gibibyte sleeping",
        )
        session.command("exec", "roomy", "--", "true", timeout=WAKE_WAIT)
        report["woken_balloon"] = gives_back("roomy")
        report.check("a woken guest gives freed memory back to the host")
        session.command("stop", "roomy", timeout=WAKE_WAIT)
        session.command("rm", "roomy", timeout=WAKE_WAIT)

        put_to_sleep()
        session.command("rm", NAME, timeout=WAKE_WAIT)
        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        report.check(
            "a sleeping sandbox can be removed, and nothing outlives the suite"
        )
        report.succeed()


if __name__ == "__main__":
    main()
