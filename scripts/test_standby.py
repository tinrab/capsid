#!/usr/bin/env python3
"""Lose the hosts of running sandboxes that have `--standby always`.

Three workers run beside a controller. A sandbox counts in its memory and writes
each number to a volume, beside a program that keeps changing its memory, and it is
saved every minute to a second worker, only what changed after the first time. That
one gets the image as well, which it never ran. Killed with its worker, the sandbox
goes on there from the numbers of a save, in memory and on the volume alike, as the
instance it was, and reads `restored`. With its worker stopped while its VM runs, as
when the host is cut off, the VM is paused before the sandbox runs elsewhere, and
the worker removes what it had once it is back. A service from a manifest is saved
as well, and outlives its worker.
"""

import json
import signal
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_process import terminal
from acceptance_suite import suite
from cli_session import EXIT_CODES, CliSession, UnixHTTP, vm_directory
from cluster_fixture import Cluster
from service_programs import CHURN, WATCH

# A minute between saves, and the time that one takes.
SAVE_TIMEOUT = 240

# A worker is missed for forty seconds before anything moves.
TAKE_OVER_TIMEOUT = 180

EXEC_TIMEOUT = 180

# Counts in memory, and checks that the volume still has the number before.
COUNT = """
import itertools, os, time
for number in itertools.count(1):
    if number > 1 and open("/work/count").read() != str(number - 1):
        open("/root/torn", "a").write(f"{number}\\n")
    with open("/work/next", "w") as out:
        out.write(str(number))
    os.rename("/work/next", "/work/count")
    time.sleep(0.05)
"""


SERVICE = """
name = "web"
kind = "service"
image = "{image}"
standby = "always"
standby_every_ms = 60000
entrypoint = "python3"
argv = ["-m", "http.server", "8000", "--directory", "/tmp"]
egress = "none"
resources = {{ vcpus = 1, memory_mib = 256, writable_mib = 256 }}
"""


class Saved:
    """An instance that is saved while it runs, looked at from the host."""

    def __init__(self, session, name):
        self.session = session
        self.name = name
        self.id = self.inspect()["id"]
        self.identity = self.identify()
        self.failures = set()

    def inspect(self):
        return self.session.json("inspect", self.name)

    def shell(self, command):
        """Run a command, again while Capsid answers that it is busy: a worker
        that copies saves on a loaded host may miss a heartbeat."""

        def answered():
            result = self.session.execute(
                "exec",
                self.name,
                "--",
                "sh",
                "-c",
                command,
                expected=frozenset([0, EXIT_CODES["busy"]]),
            )
            return result if result.returncode == 0 else None

        return self.session.wait(
            answered, EXEC_TIMEOUT, 1, description=f"an exec in {self.name}"
        ).stdout

    def identify(self):
        return self.shell("cat /proc/sys/kernel/random/boot_id /etc/machine-id")

    def runs_on(self, node):
        record = self.inspect()
        return record["worker"] == node and record["observed"]["kind"] == "running"

    def save(self, after=None):
        """Wait for a save that another worker has whole, taken later than `after`
        if given. The one that the sandbox went on from last is on its own."""

        def taken():
            record = self.inspect()
            saves = record.get("saves", {})
            if "error" in saves:
                self.failures.add(saves["error"])
            latest = saves.get("latest")
            if not latest or latest["node"] == record["worker"]:
                return None
            return latest if latest["taken_at"] > (after or 0) else None

        return self.session.wait(
            taken, SAVE_TIMEOUT, 1, description=f"a save of {self.name}"
        )

    def unchanged(self):
        return self.inspect()["id"] == self.id and self.identify() == self.identity


class Counter(Saved):
    def __init__(self, session, name, image, node):
        session.command("volume", "create", "work", "--node", node, "--size", "64MiB")
        session.command(
            "run", "-d", "--name", name, "--memory-mib", "256", "-w", "/root",
            "--standby", "always", "--standby-every", "1m", "--track-changes",
            "--mount", "volume=work,target=/work", image, "--", "sleep", "infinity",
            timeout=600,
        )  # fmt: skip
        for path, program in (("count", COUNT), ("watch", WATCH), ("churn", CHURN)):
            session.command("fs", "write", name, f"/root/{path}.py", input=program)
            session.command(
                "exec", name, "--", "sh", "-c",
                f"setsid python3 /root/{path}.py </dev/null >/dev/null 2>&1 &",
            )  # fmt: skip
        super().__init__(session, name)
        session.wait(
            lambda: self.count() > 20,
            60,
            0.2,
            description="counting",
            ignored=(AssertionError, ValueError),
        )

    def count(self):
        return int(self.session.command("fs", "cat", self.name, "/work/count"))

    def counts_on(self):
        """Whether it still counts, and what it reads in memory and on the volume is
        what it wrote."""
        first = self.count()
        self.session.wait(lambda: self.count() > first, 30, 0.2, description="counting")
        return self.shell("cat /root/torn 2>/dev/null || true") == ""

    def events(self):
        return [
            json.loads(line)
            for line in self.shell("cat /root/events 2>/dev/null || true").splitlines()
        ]


def ready_ahead(report, session, workers, counter):
    """The worker that keeps the saves gets the image, which nothing there ran."""
    node = counter.save()["node"]
    digest = counter.inspect()["spec"]["image"].removeprefix("sha256:")
    images = workers.workers[workers.nodes.index(node)].root / "images"
    session.wait(
        (images / digest / "disk.json").is_file,
        SAVE_TIMEOUT,
        1,
        description="the disk of the image on the standby",
    )
    report.check("the standby has the image before it needs it", True)


def vm_state(worker, attempt):
    """What the attempt's VMM says about its VM, or None if it is gone."""
    connection = UnixHTTP(vm_directory(worker.root, attempt) / "api.sock", timeout=5)
    try:
        connection.request("GET", "/")
        return json.loads(connection.getresponse().read())["state"]
    except (OSError, ValueError):
        return None
    finally:
        connection.close()


def killed(report, session, workers, counter):
    """The worker dies with everything on it."""
    old = workers.nodes.index(counter.inspect()["worker"])
    before = counter.count()
    # A save on its way to the standby may have been taken before that count.
    save = counter.save(time.time() * 1000)
    report["save_failures"] = sorted(counter.failures)
    report.check("a save of only what changed succeeds", not counter.failures)
    session.wait(
        lambda: counter.count() > before + 100, 60, 0.2, description="counting on"
    )
    last = counter.count()
    started = time.monotonic()
    workers.kill(old)
    session.wait(
        lambda: counter.runs_on(save["node"]),
        TAKE_OVER_TIMEOUT,
        0.5,
        description="the sandbox running on its standby",
    )
    report["take_over_seconds"] = round(time.monotonic() - started, 3)
    again = counter.count()
    report["counts"] = {"before": before, "last": last, "after": again}
    report.check(
        "a sandbox whose host dies goes on from its save as what it was",
        save["node"] != workers.nodes[old]
        and before < again
        and counter.unchanged()
        and counter.counts_on(),
    )
    restored = session.wait(
        lambda: [event for event in counter.events() if event["kind"] == "restored"],
        60,
        1,
        description="the event of the restore",
    )
    report["restored"] = restored
    report.check(
        "a program in it reads what time was lost, and nothing about the saves",
        len(restored) == 1
        and restored[0]["lost_ms"] > 0
        and len(counter.events()) == 1,
    )
    workers.start(old)


def cut_off(report, session, workers, counter):
    """The worker says nothing for good while its VM runs on."""
    save = counter.save()
    record = counter.inspect()
    old = workers.nodes.index(record["worker"])
    worker = workers.workers[old]
    states = []
    moved = threading.Event()

    def follow():
        while not moved.is_set():
            states.append((time.monotonic(), vm_state(worker, record["attempt"])))
            time.sleep(0.1)

    follower = threading.Thread(target=follow)
    worker.daemon.send_signal(signal.SIGSTOP)
    stopped = time.monotonic()
    follower.start()
    try:
        session.wait(
            lambda: counter.inspect()["attempt"] != record["attempt"],
            TAKE_OVER_TIMEOUT,
            0.1,
            description="the take-over",
        )
        taken = time.monotonic()
        session.wait(
            lambda: counter.runs_on(save["node"]),
            TAKE_OVER_TIMEOUT,
            0.5,
            description="the sandbox running on its standby",
        )
    finally:
        moved.set()
        follower.join()
        worker.daemon.send_signal(signal.SIGCONT)
    ran = [at for at, state in states if state == "Running"]
    paused = [at for at, state in states if state == "Paused"]
    report["cut_off_seconds"] = {
        "paused": round(min(paused) - stopped, 3),
        "taken_over": round(taken - stopped, 3),
    }
    report.check(
        "a VM that nobody can reach is paused before the sandbox runs elsewhere",
        max(ran) < min(paused) < taken - 5,
    )
    report.check(
        "it goes on there from its save",
        counter.unchanged() and counter.counts_on(),
    )
    session.wait(
        lambda: not worker.files_of([counter.id, record["attempt"]]),
        120,
        1,
        description="the worker that was cut off removing what it had",
    )
    report.check("the worker that was cut off removes it once it is back")


def service(report, session, image):
    """A service's replica keeps its place and its memory."""
    manifest = report.root / "web.toml"
    manifest.write_text(SERVICE.format(image=image))
    session.command("deploy", manifest, timeout=600)
    [replica] = [
        instance
        for instance in session.json("ps")
        if instance["spec"]["name"] != "counter"
    ]
    web = Saved(session, replica["id"])
    web.shell("echo left in memory > /tmp/note")
    web.save(web.save()["taken_at"])
    return web


def service_taken_over(report, session, workers, web):
    """The replica goes on from its save when its worker is killed."""
    save = web.save()
    old = workers.nodes.index(web.inspect()["worker"])
    workers.kill(old)
    session.wait(
        lambda: web.runs_on(save["node"]),
        TAKE_OVER_TIMEOUT,
        0.5,
        description="the replica running on its standby",
    )
    replicas = session.json("workload", "inspect", "web")["workload"]["replicas"]
    report["replicas"] = replicas
    report.check(
        "a service goes on with the replica it had",
        web.unchanged()
        and web.shell("cat /tmp/note") == "left in memory\n"
        and len(replicas) == 1
        and web.id in json.dumps(replicas),
    )
    workers.start(old)


def main():
    args = suite_parser(__doc__, "capsid", "assets", "image").parse_args()
    with suite(args, image=args.image) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            worker=False,
        )
        workers = Cluster(report, session, 3, cpus=2)
        workers.up()

        counter = Counter(session, "counter", args.image, workers.nodes[0])
        ready_ahead(report, session, workers, counter)
        web = service(report, session, args.image)
        killed(report, session, workers, counter)
        cut_off(report, session, workers, counter)
        service_taken_over(report, session, workers, web)

        session.command("workload", "rm", "web")
        session.command("stop", "counter")
        report.check(
            "a stop drops the saves", "latest" not in counter.inspect().get("saves", {})
        )
        session.command("rm", "counter")
        session.command("volume", "rm", "work", "--yes")
        session.wait(lambda: session.json("--all-projects", "ps") == [], 120)
        for worker in workers.workers:
            session.wait(lambda root=worker.root: terminal(root), 60)
        report.check("nothing outlives the suite")
        report.succeed()


if __name__ == "__main__":
    main()
