#!/usr/bin/env python3
"""Run many sandboxes on eight workers and lose the leader while they start.

The workers are real: they enroll, poll, keep a journal, and report. Only their
sandboxes are simulated, through the `simulate_sandboxes` fault, so the machine
doesn't need room for them. The suite checks what happens, not how fast;
`--replicas 250` runs 1,000 of them.
Requires a fault-injection build.
"""

import http.client
import json
import shutil
import sqlite3
import subprocess
from collections import Counter

from acceptance_arguments import suite_parser
from acceptance_process import wait_until
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import free_endpoint, join, start_worker

WORKERS = 8
SERVICES = 4
REPLICAS = 40
# Far above what a request takes; a control loop that starves them exceeds it.
ANSWER_TIMEOUT = 15
SETTLE_TIMEOUT = 600


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    parser.add_argument("--replicas", type=int, default=REPLICAS)
    parser.add_argument("--settle-timeout", type=int, default=SETTLE_TIMEOUT)
    args = parser.parse_args()
    replicas, settle = args.replicas, args.settle_timeout
    total = SERVICES * replicas
    with suite(args, "capsid-scale-", workers=WORKERS, sandboxes=total) as report:
        root = report.root
        shutil.copyfile(__file__, args.report_dir / "driver.py")
        controllers, workers, states = [], [], []

        @report.defer
        def stop():
            for child in workers:
                child.terminate()
            for child in workers:
                child.wait(timeout=60)
            for controller in controllers:
                controller.stop_daemon()

        for index in range(3):
            state = root / f"c{index}"
            state.mkdir(mode=0o700)
            logs = args.report_dir / f"c{index}"
            logs.mkdir(mode=0o700)
            controller = CliSession(
                args.capsid,
                state,
                logs,
                args.diagnostic_unjailed,
                args.assets,
                worker=False,
            )
            controller.address, controller.api = free_endpoint(), free_endpoint()
            controllers.append(controller)

        def status(controller):
            return controller.json("cluster", "controllers")

        def leader(excluding=None):
            def find():
                for controller in controllers:
                    if controller is excluding or controller.daemon.poll() is not None:
                        continue
                    try:
                        if status(controller)["role"] == "leader":
                            return controller
                    except AssertionError:
                        continue
                return None

            return wait_until(find, 60, ignored=(OSError, http.client.HTTPException))

        first = controllers[0]
        first.start()
        first.command(
            "cluster", "init", "--endpoint", first.address, "--api-listen", first.api
        )
        for controller in controllers[1:]:
            enrollment = root / f"{controller.root.name}.json"
            first.command(
                "cluster", "token", "--role", "controller", "--output", enrollment
            )
            subprocess.run(
                [
                    controller.capsid,
                    "node",
                    "join-controller",
                    "--state-dir",
                    controller.root,
                    "--enrollment-file",
                    enrollment,
                    "--address",
                    controller.address,
                    "--api-listen",
                    controller.api,
                ],
                capture_output=True,
                check=True,
                timeout=30,
                env=controller.environment,
            )
            controller.start()
        first.wait(lambda: len(status(first)["voters"]) == 3, 120)

        current = leader()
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
                    args.report_dir / f"worker{index}.log",
                    node=nodes[-1],
                    ingress=False,
                    arguments=("--control-only",),
                )
            )
        current.command(
            "image", "import", args.layout.resolve(), "--name", "base", timeout=300
        )
        report.check("eight_workers_join_three_controllers")

        def instances(controller):
            return controller.json("ps", timeout=ANSWER_TIMEOUT)

        def running(controller):
            return sum(
                instance["observed"]["kind"] == "running"
                for instance in instances(controller)
            )

        for index in range(SERVICES):
            definition = root / f"many-{index}.toml"
            definition.write_text(
                f'name = "many-{index}"\nkind = "service"\nimage = "base"\n'
                f'replicas = {replicas}\negress = "none"\nargv = ["/bin/true"]\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            )
            current.command("deploy", "-d", definition, timeout=ANSWER_TIMEOUT)
        # Each look is a request that has to be answered while replicas start.
        current.wait(lambda: running(current) >= total // 4, settle)
        started = running(current)
        assert started < total, "every replica started before the leader was lost"
        report["running_when_the_leader_was_lost"] = started
        old = current
        old.crash_daemon()
        current = leader(excluding=old)
        report.check("requests_are_answered_while_replicas_start")

        current.wait(lambda: running(current) == total, settle, interval=0.5)
        listed = instances(current)
        assert len(listed) == total, len(listed)
        assert len({instance["id"] for instance in listed}) == total
        for index in range(SERVICES):
            workload = current.json("workload", "inspect", f"many-{index}")["workload"]
            ordinals = {replica["ordinal"] for replica in workload["replicas"]}
            assert ordinals == set(range(replicas)), (index, len(ordinals))
        report.check("every_replica_runs_once_under_the_new_leader")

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
        report.check("workers_hold_exactly_the_listed_sandboxes")

        for index in range(SERVICES):
            current.command("workload", "rm", f"many-{index}", timeout=settle)
        current.wait(lambda: instances(current) == [], settle, interval=0.5)
        report.check("every_replica_is_removed")
        report.succeed(args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
