#!/usr/bin/env python3
"""Run the kv store of `examples/databases` under each kind of fault.

A controller and three workers run the store's three replicas and its ledger.
Clients write and read keys through every replica while the suite injects a
partition, a delay, a pause, a kill, a clock step, a ledger move, and a fault
of a ledger replica, one after another. Each fault shows its effect while it
lasts; the history of all the clients' operations stays linearizable, and
every fault has ended and left nothing behind.
"""

import json
import os
import random
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint
from history import Operation, check

FIXTURES = REPO / "fixtures"

UNSET_NETWORK = "00000000-0000-0000-0000-000000000000"

# Prints the status and the body of one request from inside a replica.
CLIENT = """
import sys, urllib.error, urllib.request
data = sys.argv[3].encode() if len(sys.argv) > 3 else None
request = urllib.request.Request(sys.argv[2], data=data, method=sys.argv[1])
try:
    with urllib.request.urlopen(request, timeout=60) as answer:
        print(answer.status)
        print(answer.read().decode())
except urllib.error.HTTPError as error:
    print(error.code)
    print(error.read().decode())
"""

KEYS = ("a", "b", "c")

CLIENTS = 3

# How long each fault lasts, in a form `capsid fault` takes.
LASTING = "20s"


class Store:
    """The kv workload's replicas, as the clients reach them."""

    def __init__(self, session):
        self.session = session
        self.lock = threading.Lock()
        self.replicas = {}

    def running(self):
        live = {}
        for entry in self.session.json("workload", "inspect", "kv")["replicas"]:
            instance = entry.get("instance") or {}
            observed = instance.get("observed", {})
            if observed.get("kind") == "running" and observed.get("application_ready"):
                live[entry["replica"]["ordinal"]] = instance["id"]
        if len(live) != 3:
            return None
        with self.lock:
            self.replicas = live
        return live

    def instance(self, ordinal):
        with self.lock:
            return self.replicas[ordinal]

    def any(self):
        with self.lock:
            return random.choice(list(self.replicas.values()))

    def call(self, instance, method, path, body=None, timeout=90):
        argv = ["python", "-c", CLIENT, method, f"http://localhost:8080{path}"]
        if body is not None:
            argv.append(body)
        result = self.session.execute(
            "exec", instance, "--", *argv, expected=None, timeout=timeout
        )
        if result.returncode != 0:
            return None, result.stderr.strip()
        status, _, text = result.stdout.partition("\n")
        return int(status), text.strip()

    def roles(self):
        with self.lock:
            replicas = dict(self.replicas)
        return {o: self.call(i, "GET", "/role")[1] for o, i in replicas.items()}

    def holder(self):
        holders = [o for o, role in self.roles().items() if role == "holder"]
        # A tuple, since ordinal 0 is false.
        return (holders[0],) if len(holders) == 1 else None


class Clients:
    """Threads that write unique values and read keys through random replicas,
    and the history of what they did."""

    def __init__(self, store):
        self.store = store
        self.history = []
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.threads = [
            threading.Thread(target=self.run, args=(number,), daemon=True)
            for number in range(CLIENTS)
        ]
        self.written = 0

    def start(self):
        for thread in self.threads:
            thread.start()

    def stop(self):
        self.stopping.set()
        for thread in self.threads:
            thread.join(timeout=180)

    def record(self, operation):
        with self.lock:
            self.history.append(operation)

    def run(self, number):
        sequence = 0
        while not self.stopping.is_set():
            key = random.choice(KEYS)
            instance = self.store.any()
            start = time.monotonic()
            if random.random() < 0.5:
                sequence += 1
                value = f"{number}-{sequence}"
                status, _ = self.store.call(instance, "PUT", f"/{key}", value)
                # A write that failed may still have gone in.
                end = time.monotonic() if status == 200 else None
                self.record(Operation(key, "write", value, start, end))
                if status == 200:
                    with self.lock:
                        self.written += 1
            else:
                status, text = self.store.call(instance, "GET", f"/{key}?fresh")
                end = time.monotonic()
                if status in (200, 404):
                    value = text if status == 200 else None
                    self.record(Operation(key, "read", value, start, end))

    def writes(self):
        with self.lock:
            return self.written


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args, "cft") as report:
        root, output = report.root, report.directory
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "state"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(), state, output, args.assets.resolve()
        )
        cluster = Cluster(report, session, 3, cpus=None)

        @report.defer
        def diagnose():
            if report.passed or session.daemon is None or session.daemon.poll():
                return
            for key, argv in (
                ("faults", ("fault", "ls")),
                ("kv", ("workload", "inspect", "kv")),
                ("ledger", ("ledger", "inspect", "kv")),
            ):
                result = session.execute("--json", *argv, expected=None)
                report[key] = result.stdout + result.stderr

        session.start()
        session.command("cluster", "init", "--endpoint", free_endpoint())
        nodes = [cluster.join(index) for index in range(3)]
        for index in range(3):
            cluster.start(index)
        # The controller's own worker has no ingress the others reach.
        controller = next(
            node["id"]
            for node in session.json("cluster", "nodes")
            if node["id"] not in nodes
        )
        session.command("cluster", "drain", controller, "--timeout", "1s", "-d")

        session.command(
            "image",
            "import",
            "--name",
            "database-examples",
            FIXTURES / "oci/database.oci.tar",
            timeout=600,
        )
        session.command("ledger", "create", "kv")
        network = session.json(
            "network",
            "create",
            "store",
            *("--service", "kv:8080", "--ordinals", "kv=3", "--holder", "kv=kv"),
            timeout=300,
        )
        manifest = (REPO / "examples/databases/kv.toml").read_text()
        path = root / "kv.toml"
        path.write_text(
            manifest.replace(UNSET_NETWORK, network["id"])
            + '\n[environment]\nKV_SNAPSHOT_EVERY = "20"\n'
        )
        session.command("deploy", path, "-d", timeout=300)
        store = Store(session)
        session.wait(store.running, timeout=600, description="three kv replicas")
        session.wait(store.holder, timeout=120, description="a kv holder")

        def ledger():
            return session.json("ledger", "inspect", "kv")

        def settled():
            record = ledger()
            ready = (
                len(record.get("replicas", [])) == 3
                and not record.get("previous")
                and not record.get("waiting")
            )
            return record if ready else None

        session.wait(settled, timeout=120, description="three ledger replicas")

        def fault(*argv):
            created = session.json("fault", *argv, timeout=120)
            return created["id"]

        def ended(fault_id):
            state = session.json("fault", "inspect", fault_id)["state"]
            return state if state["kind"] == "ended" else None

        def progress():
            """Whether the clients write again within a minute, once a new
            holder's name has reached the workers."""
            before = clients.writes()
            return session.wait(
                lambda: clients.writes() > before,
                timeout=60,
                description="a client's write",
            )

        def timed_write(ordinal, key="probe"):
            start = time.monotonic()
            status, _ = store.call(store.instance(ordinal), "PUT", f"/{key}", "x")
            return status, time.monotonic() - start

        clients = Clients(store)
        report.defer(clients.stop)
        clients.start()
        session.wait(lambda: clients.writes() >= 5, timeout=120)

        # A partition cuts one follower off from the others: a write through it
        # can't reach the holder, and goes through again once it ends.
        (holder,) = store.holder()
        follower = next(o for o in range(3) if o != holder)
        others = [f"workload/kv/{o}" for o in range(3) if o != follower]
        partition = fault(
            "partition",
            *("--between", f"workload/kv/{follower}", "--and", *others),
            *("--for", LASTING),
        )
        # The workers have the fault once their routes come.
        refused = session.wait(
            lambda: timed_write(follower)[0] == 503,
            timeout=15,
            description="a refused write",
        )
        session.wait(lambda: ended(partition), timeout=60, description="the end")
        session.wait(
            lambda: timed_write(follower)[0] == 200,
            timeout=60,
            description="a write through the follower",
        )
        report.check(
            "a partition keeps a follower from the holder until it ends", refused
        )

        # A delay holds each piece of the calls between a follower and the
        # others, both ways.
        (holder,) = store.holder()
        follower = next(o for o in range(3) if o != holder)
        others = [f"workload/kv/{o}" for o in range(3) if o != follower]
        baseline = min(timed_write(follower)[1] for _ in range(3))
        delay = fault(
            "delay",
            *("--between", f"workload/kv/{follower}", "--and", *others),
            *("--by", "1s", "--for", LASTING),
        )

        def slowed():
            status, took = timed_write(follower)
            return status == 200 and took >= baseline + 1.5

        slow = session.wait(slowed, timeout=15, description="a slow write")
        session.wait(lambda: ended(delay), timeout=60, description="the delay's end")
        report.check("a delay slows a write that a follower forwards", slow)

        # A paused holder isn't ready while the pause lasts, and the store
        # goes on once it ends.
        (holder,) = store.holder()
        paused = store.instance(holder)
        pause = fault("pause", f"workload/kv/{holder}", "--for", LASTING)
        session.wait(
            lambda: (
                not session.json("inspect", paused)["observed"].get("application_ready")
            ),
            timeout=30,
            description="the paused replica not ready",
        )
        session.wait(lambda: ended(pause), timeout=60, description="the pause's end")
        session.wait(store.running, timeout=120, description="the replicas again")
        report.check(
            "a paused replica stops answering and goes on after the pause",
            progress(),
        )

        # A killed holder restarts in a new attempt, another replica takes the
        # claim, and the kill ends with it.
        (holder,) = store.holder()
        killed = store.instance(holder)
        attempt = session.json("inspect", killed)["attempt"]
        kill = fault("kill", f"workload/kv/{holder}")
        session.wait(
            lambda: (ended(kill) or {}).get("reason") == "done",
            timeout=120,
            description="the kill done",
        )
        session.wait(store.running, timeout=300, description="the replicas again")
        report.check(
            "a killed replica restarts in a new attempt and writes go on",
            session.json("inspect", killed)["attempt"] != attempt and progress(),
        )

        # A clock step moves the guest's time, and back at the end.
        def skew(instance):
            result = session.execute("exec", instance, "--", "date", "+%s", timeout=60)
            return int(result.stdout.strip()) - time.time()

        stepped = store.instance(0)
        clock = fault("clock", "workload/kv/0", "--by", "1h", "--for", LASTING)
        session.wait(
            lambda: skew(stepped) > 3000, timeout=30, description="a stepped clock"
        )
        session.wait(lambda: ended(clock), timeout=60, description="the clock's end")
        session.wait(
            lambda: abs(skew(stepped)) < 60, timeout=30, description="the clock back"
        )
        report.check("a clock step moves a replica's time and back", progress())

        # A ledger move gives the ledger a new sequencer at once.
        before = settled() or session.wait(settled, timeout=120)
        move = fault("ledger-move", "kv")
        after = session.wait(
            lambda: (
                (record := settled())
                and record["generation"] > before["generation"]
                and record
            ),
            timeout=120,
            description="the moved ledger settled",
        )
        report.check(
            "a ledger move gives the ledger another sequencer and writes go on",
            after["sequencer"] != before["sequencer"]
            and ended(move)["reason"] == "done"
            and progress(),
        )

        # The sequencer stops sending to one replica; the other two are a
        # majority, so writes go on.
        record = settled() or session.wait(settled, timeout=120)
        cut = next(n for n in record["replicas"] if n != record["sequencer"])
        replica = fault("ledger-replica", "kv", "--node", cut, "--for", LASTING)
        report.check(
            "writes go on while the sequencer can't reach one replica",
            progress(),
        )
        session.wait(lambda: ended(replica), timeout=60, description="its end")

        clients.stop()
        history = clients.history
        (output / "history.jsonl").write_text(
            "".join(json.dumps(operation.__dict__) + "\n" for operation in history)
        )
        results = check(history)
        report["keys"] = results
        report.check(
            "the history of every key is linearizable",
            len(history) > 50 and all(results.values()),
        )

        faults = session.json("fault", "ls")
        live = store.running() or {}
        instances = [session.json("inspect", i) for i in live.values()]
        report.check(
            "every fault ended and no instance keeps one",
            len(faults) == 7
            and all(f["state"]["kind"] == "ended" for f in faults)
            and not any(instance.get("fault") for instance in instances),
        )
        session.command("workload", "rm", "kv", timeout=300)
        report.succeed()


if __name__ == "__main__":
    main()
