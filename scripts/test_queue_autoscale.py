#!/usr/bin/env python3
"""Run a host-coordinated task queue on two small, unpublished worker VMs."""

import shutil
import time
import uuid

from acceptance_arguments import suite_parser
from acceptance_process import terminal, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from guest_images import digest
from host_prerequisites import jailed
from node_observer import NodeObserver
from prepared_queue import Coordinator
from registry_fixture import RegistryFixture


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    with suite(
        args,
        "qs",
        faults=args.faults,
        native_mode="jailed" if jailed() else "confined",
        assets_sha256=digest(args.assets),
    ) as report:
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        root = report.root
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        report.defer(registry.close)
        session = CliSession(
            args.capsid.resolve(),
            root,
            report.directory,
            args.assets.resolve(),
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        observer = NodeObserver(session)
        capacity = root / "faults/service_capacity_busy"
        coordinator = Coordinator(session, root)

        @report.defer
        def end_owned_processes():
            identities = observer.stop()
            forced, remaining = terminate_owned(identities)
            report.update(
                peak_observed_application_vms=coordinator.peak_vms,
                completed_tasks=coordinator.completed,
                processes=identities,
                all_processes_terminal=not remaining,
                forced_cleanup=forced,
                disk_free_bytes=shutil.disk_usage(REPO).free,
            )
            assert not forced and not remaining, "owned processes outlived cleanup"

        @report.defer
        def stop():
            capacity.unlink(missing_ok=True)
            if session.daemon is not None and session.daemon.poll() is None:
                try:
                    session.command("--json", "workload", "rm", "workers")
                    session.wait(lambda: terminal(root), timeout=45)
                except (AssertionError, RuntimeError, TimeoutError):
                    pass
                session.stop_daemon()

        # Each poll ticks the coordinator first, and a timeout names its state.
        def wait(predicate, timeout=40, reports=True):
            try:
                return session.wait(
                    lambda: predicate(coordinator.tick(reports=reports)),
                    timeout,
                    0.15,
                    description="queue workflow",
                )
            except TimeoutError as error:
                raise TimeoutError(
                    f"queue workflow timed out: {coordinator.inspect()}"
                ) from error

        def hold(seconds, predicate, reports=True):
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                assert predicate(coordinator.tick(reports=reports))
                time.sleep(0.15)

        session.start()
        session.command(
            "--json", "pull", f"{registry.authority}/test/app:latest", timeout=240
        )
        definition = root / "workers.toml"
        definition.write_text(
            f'name="workers"\nkind="service"\nimage="{registry.authority}/test/app:latest"\n'
            'replicas=1\nentrypoint="/bin/sh"\nargv=["-c","touch /tmp/ready; while :; do sleep 1; done"]\n'
            'egress="none"\nrestart="never"\n[resources]\nvcpus=1\nmemory_mib=256\nwritable_mib=64\n'
            '[readiness]\nkind="file"\npath="/tmp/ready"\n[autoscale]\nmin_replicas=1\nmax_replicas=2\n'
            "scale_up_window_ms=1000\nscale_down_window_ms=4000\n"
            '[autoscale.source]\nkind="queue"\ncapacity_per_replica=1\nreport_ttl_ms=3000\nidle_timeout_ms=10000\n'
        )
        session.command("--json", "deploy", definition, timeout=150)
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
        if args.faults:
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
        if args.faults:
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

        session.command("--json", "workload", "autoscale", "pause", "workers")
        hold(
            3,
            lambda value: (
                value["autoscale"]["mode"]["kind"] == "paused"
                and value["workload"]["desired_replicas"] == 2
            ),
            reports=False,
        )
        session.command("--json", "workload", "autoscale", "resume", "workers")
        coordinator.replace()
        manual = str(uuid.uuid4())
        session.command(
            "--json", "scale", "workers", "--replicas", "2", "--request-id", manual
        )
        report.check(
            "manual scale pauses queue autoscaling",
            coordinator.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("--json", "workload", "autoscale", "resume", "workers")
        coordinator.replace()
        session.command(
            "--json", "scale", "workers", "--replicas", "2", "--request-id", manual
        )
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
        session.command("--json", "workload", "rm", "workers")
        session.wait(lambda: terminal(root), timeout=45)
        report.succeed()


if __name__ == "__main__":
    main()
