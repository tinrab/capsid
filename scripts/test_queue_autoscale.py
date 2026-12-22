#!/usr/bin/env python3
"""Run a host-coordinated task queue on two small, unpublished worker VMs."""

import uuid

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_process import terminal
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, fault_injection
from manifest import write_manifest
from node_observer import NodeObserver
from prepared_queue import Coordinator
from registry_fixture import RegistryFixture


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    faults = fault_injection(args.capsid)
    with suite(args, free_disk_gib=20) as report:
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        root = report.state()
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        capacity = root / "faults/service_capacity_busy"
        report.defer(capacity.unlink, missing_ok=True)
        coordinator = Coordinator(session)
        wait, hold = coordinator.wait, coordinator.hold

        session.start()
        image = f"{registry.authority}/test/app:latest"
        session.command("pull", image)
        spec = {
            "name": "workers",
            "kind": "service",
            "image": image,
            "replicas": 1,
            "entrypoint": "/bin/sh",
            "argv": ["-c", "touch /tmp/ready; while :; do sleep 1; done"],
            "egress": "none",
            "restart": "never",
            "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
            "readiness": {"kind": "file", "path": "/tmp/ready"},
            "autoscale": {
                "min_replicas": 1,
                "max_replicas": 2,
                "scale_up_window_ms": 1000,
                "scale_down_window_ms": 4000,
                "source": {
                    "kind": "queue",
                    "capacity_per_replica": 1,
                    "report_ttl_ms": 3000,
                    "idle_timeout_ms": 10000,
                },
            },
        }
        session.command("deploy", write_manifest(root, spec))
        first = wait(
            lambda value: (
                coordinator.ready(value) if len(coordinator.ready(value)) == 1 else None
            ),
            reports=False,
        )[0]
        coordinator.register()
        report.check(
            "queue policy starts an unpublished local worker",
            not coordinator.inspect()["revision"]["spec"].get("published_ports"),
        )
        if faults:
            capacity.parent.mkdir(mode=0o700, exist_ok=True)
            capacity.touch()
        coordinator.enqueue(2)
        decision = wait(
            lambda value: (
                value["autoscale"]["last_decision"]
                if value["workload"]["desired_replicas"] == 2
                else None
            )
        )
        if faults:
            pending = coordinator.inspect()["workload"]["replicas"]
            hold(3, lambda value: value["workload"]["replicas"] == pending)
            report.check(
                "capacity wait preserves one busy worker and the accepted pending replica"
            )
        replicas_before_restart = [
            entry["id"] for entry in coordinator.inspect()["workload"]["replicas"]
        ]
        session.crash_daemon()
        session.start()
        report.check(
            "accepted scale-up retains its decision identity after daemon restart",
            coordinator.inspect()["autoscale"]["last_decision"]["request_id"]
            == decision["request_id"]
            and [entry["id"] for entry in coordinator.inspect()["workload"]["replicas"]]
            == replicas_before_restart,
        )
        capacity.unlink(missing_ok=True)
        wait(
            lambda value: (
                len(coordinator.ready(value)) == 2 and len(coordinator.active) == 2
            )
        )
        hold(
            6,
            lambda value: (
                value["workload"]["desired_replicas"] == 2
                and len(coordinator.active) == 2
            ),
        )
        report.check(
            "empty queue with two active tasks preserves both busy attempts",
            not coordinator.pending,
        )

        # Deliberately retire the lower ordinal. Generic scale-down picks the other worker.
        coordinator.release(first["instance"])
        retirement = wait(lambda value: coordinator.retirement(value, "quiescing"))
        report.check(
            "retirement selects the completed worker while its sibling stays busy",
            retirement["target"]["instance"] == first["instance"],
        )
        session.crash_daemon()
        session.start()
        report.check(
            "daemon restart retains the same quiescence operation",
            coordinator.inspect()["autoscale"]["queue"]["retirement"]["id"]
            == retirement["id"],
        )
        coordinator.tick()
        coordinator.acknowledge(retirement, "acknowledge_idle")
        wait(
            lambda value: (
                value["workload"]["desired_replicas"] == 1
                and len(coordinator.ready(value)) == 1
            )
        )
        busy = next(iter(coordinator.active))
        report.check(
            "only the acknowledged idle worker retires and the busy sibling continues",
            busy != first["instance"]
            and coordinator.task_state(coordinator.active[busy])["kind"] == "running",
        )
        wait(lambda value: coordinator.retirement(value, "completed"))

        coordinator.enqueue()
        wait(
            lambda value: (
                len(coordinator.active) == 2 and len(coordinator.ready(value)) == 2
            )
        )
        other = next(instance for instance in coordinator.active if instance != busy)
        coordinator.release(other)
        timed = wait(lambda value: coordinator.retirement(value, "quiescing"))
        cancelled = wait(
            lambda value: coordinator.retirement(value, "cancelling"), timeout=15
        )
        report.check(
            "idle acknowledgement timeout preserves both workers and useful work",
            coordinator.inspect()["workload"]["desired_replicas"] == 2
            and coordinator.task_state(coordinator.active[busy])["kind"] == "running",
        )
        coordinator.acknowledge(timed, "acknowledge_idle", expected=FAILURE)
        coordinator.enqueue()
        # Until it hears of the task, the autoscaler may retire the worker again.
        coordinator.tick()
        coordinator.acknowledge(cancelled, "acknowledge_cancellation")
        wait(lambda value: len(coordinator.active) == 2)
        report.check(
            "fenced cancellation returns the preserved idle worker to useful task dispatch"
        )

        coordinator.release(other)
        wait(lambda value: len(coordinator.active) == 1)
        hold(6, lambda value: value["workload"]["desired_replicas"] == 2, reports=False)
        report.check(
            "expired reporting holds the count instead of treating missing demand as zero",
            "expired"
            in coordinator.inspect()["autoscale"]["status"]["progress"].get(
                "reason", ""
            ),
        )
        coordinator.replace()
        coordinator.tick()
        old = coordinator.last_report.copy()
        conflict = {**old, "queued": 1, "oldest_waiting_ms": 0}
        coordinator.submit(conflict, expected=FAILURE)
        coordinator.submit({**old, "sequence": old["sequence"] - 1}, expected=FAILURE)
        report.check("conflicting and reordered report retries are rejected")
        previous_authority = coordinator.authority
        coordinator.replace()
        coordinator.submit(
            {**old, "authority": previous_authority, "sequence": old["sequence"] + 10},
            expected=FAILURE,
        )
        report.check("reporter replacement fences the previous epoch")

        session.command("workload", "autoscale", "pause", "workers")
        hold(
            3,
            lambda value: (
                value["autoscale"]["mode"]["kind"] == "paused"
                and value["workload"]["desired_replicas"] == 2
            ),
            reports=False,
        )
        session.command("workload", "autoscale", "resume", "workers")
        coordinator.replace()
        manual = str(uuid.uuid4())
        session.command("scale", "workers", "--replicas", "2", "--request-id", manual)
        report.check(
            "manual scale pauses queue autoscaling",
            coordinator.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("workload", "autoscale", "resume", "workers")
        coordinator.replace()
        session.command("scale", "workers", "--replicas", "2", "--request-id", manual)
        report.check(
            "historical manual scale replay cannot pause a resumed queue policy",
            coordinator.inspect()["autoscale"]["mode"]["kind"] == "active",
        )
        coordinator.release(busy)
        coordinator.auto_ack = True
        wait(
            lambda value: (
                not coordinator.active
                and not coordinator.pending
                and value["workload"]["desired_replicas"] == 1
                and len(coordinator.ready(value)) == 1
            )
        )
        report.check(
            "all four dispatched tasks complete before the final idle retirement",
            len(coordinator.completed) == 4,
        )
        session.command("workload", "rm", "workers")
        session.wait(lambda: terminal(root), timeout=45)
        report.succeed()


if __name__ == "__main__":
    main()
