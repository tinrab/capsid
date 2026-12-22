#!/usr/bin/env python3
"""Run many sandboxes on eight workers and lose the leader while they start.

The workers are real: they enroll, poll, keep a journal, and report. Only their
sandboxes are simulated, through the `simulate_sandboxes` fault, so the machine
doesn't need room for them. The suite checks what happens, not how fast;
`--replicas 250` runs 1,000 of them.
Requires a fault-injection build.
"""

import json
import sqlite3
from collections import Counter

from acceptance_arguments import suite_parser
from acceptance_process import stop
from acceptance_suite import suite
from cli_session import require_fault_injection
from cluster_fixture import Controllers, join, start_worker

WORKERS = 8
SERVICES = 4
REPLICAS = 40
# Far above what a request takes; a control loop that starves them exceeds it.
ANSWER_TIMEOUT = 15
SETTLE_TIMEOUT = 600


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    parser.add_argument("--replicas", type=int, default=REPLICAS)
    parser.add_argument("--settle-timeout", type=int, default=SETTLE_TIMEOUT)
    args = parser.parse_args()
    replicas, settle = args.replicas, args.settle_timeout
    total = SERVICES * replicas
    with suite(args, workers=WORKERS, sandboxes=total) as report:
        require_fault_injection(args.capsid)
        root = report.root
        controllers = Controllers(report, args.capsid, args.assets, worker=False)
        controllers.up()
        current = controllers.leader()
        workers, states = [], []

        @report.defer
        def stop_workers():
            for child in workers:
                child.terminate()
            assert all([stop(child, 60) for child in workers]), "a worker was killed"

        nodes = []
        for index in range(WORKERS):
            state = root / f"w{index}"
            state.mkdir(mode=0o700)
            grant = root / f"w{index}.json"
            current.command("cluster", "token", "--output", grant)
            nodes.append(join(current, state, grant, timeout=60))
            (state / "faults").mkdir(mode=0o700)
            (state / "faults" / "simulate_sandboxes").touch()
            states.append(state)
            workers.append(
                start_worker(
                    current,
                    state,
                    report.directory / f"worker{index}.log",
                    node=nodes[-1],
                    ingress=False,
                    arguments=("--control-only",),
                )
            )
        current.import_image(args.layout, "base")
        report.check("eight workers join three controllers")

        def instances(controller):
            return controller.json("ps", timeout=ANSWER_TIMEOUT)

        def running(controller):
            return sum(
                instance["observed"]["kind"] == "running"
                for instance in instances(controller)
            )

        def deploy(index):
            definition = root / f"many-{index}.toml"
            definition.write_text(
                f'name = "many-{index}"\nkind = "service"\nimage = "base"\n'
                f'replicas = {replicas}\negress = "none"\nargv = ["/bin/true"]\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            )
            # Another controller may lead by now, on a host this busy.
            leader = controllers.leader()
            leader.command("deploy", "-d", definition, timeout=ANSWER_TIMEOUT)
            return leader

        for index in range(SERVICES - 1):
            current = deploy(index)
        # Each look is a request that has to be answered while replicas start.
        current.wait(lambda: running(current) >= replicas, settle)
        # The leader is lost as soon as it took the last service, whose replicas
        # its successor starts.
        old = deploy(SERVICES - 1)
        old.crash_daemon()
        current = controllers.leader(excluding=old)
        report.check("requests are answered while replicas start")

        current.wait(lambda: running(current) == total, settle, interval=0.5)
        listed = instances(current)
        assert len(listed) == total, len(listed)
        assert len({instance["id"] for instance in listed}) == total
        for index in range(SERVICES):
            workload = current.json("workload", "inspect", f"many-{index}")["workload"]
            ordinals = {replica["ordinal"] for replica in workload["replicas"]}
            assert ordinals == set(range(replicas)), (index, len(ordinals))
        report.check("every replica runs once under the new leader")

        # What the controllers list is what the workers hold.
        held = {}
        for node, state in zip(nodes, states, strict=True):
            with sqlite3.connect(f"file:{state / 'worker.db'}?mode=ro", uri=True) as db:
                for (record,) in db.execute("SELECT record FROM execution_intents"):
                    instance = json.loads(record)["instance"]
                    if instance["observed"]["kind"] == "running":
                        assert held.setdefault(instance["id"], node) == node
        assert held == {instance["id"]: instance["worker"] for instance in listed}
        spread = Counter(held.values())
        report["sandboxes_by_worker"] = sorted(spread.values())
        assert len(spread) == WORKERS, spread
        report.check("workers hold exactly the listed sandboxes")

        for index in range(SERVICES):
            current.command("workload", "rm", f"many-{index}", timeout=settle)
        current.wait(lambda: instances(current) == [], settle, interval=0.5)
        report.check("every replica is removed")
        report.succeed()


if __name__ == "__main__":
    main()
