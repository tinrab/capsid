#!/usr/bin/env python3
"""Run a host-coordinated task queue on two small, unpublished worker VMs."""

import shutil
import sys
import time
import uuid
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_process import terminal, terminate_owned, wait_until
from acceptance_report import Report
from cli_session import CliSession
from guest_images import digest
from host_prerequisites import block, prerequisites
from node_observer import NodeObserver
from prepared_queue import Coordinator
from registry_fixture import RegistryFixture

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="qs", default_dir="/var/tmp"))
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    observer = NodeObserver(session)
    result = Report(
        output,
        capsid=session.capsid,
        root=str(root),
        faults=args.faults,
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        assets_sha256=digest(args.assets),
    )
    capacity = root / "faults/service_capacity_busy"
    coordinator = Coordinator(session, root)

    def wait(predicate, timeout=40, reports=True):
        try:
            return wait_until(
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

    try:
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
            "scale_up_window_ms=1000\nscale_down_window_ms=4000\ncooldown_ms=1000\n"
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
        result.check(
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
            result.check(
                "capacity wait preserves one busy worker and the accepted pending replica"
            )
        replicas_before_restart = [
            entry["id"] for entry in coordinator.inspect()["workload"]["replicas"]
        ]
        session.crash_daemon()
        session.start()
        result.check(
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
        result.check(
            "empty queue with two active tasks preserves both busy attempts",
            not coordinator.pending,
        )

        # Deliberately retire the lower ordinal. Generic scale-down picks the other worker.
        coordinator.release(first["instance"])
        retirement = wait(lambda value: coordinator.retirement(value, "quiescing"))
        result.check(
            "retirement selects the completed worker while its sibling stays busy",
            retirement["target"]["instance"] == first["instance"],
        )
        session.crash_daemon()
        session.start()
        result.check(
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
        result.check(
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
        result.check(
            "idle acknowledgement timeout preserves both workers and useful work",
            coordinator.inspect()["workload"]["desired_replicas"] == 2
            and coordinator.task_state(coordinator.active[busy])["kind"] == "running",
        )
        coordinator.acknowledge(timed, "acknowledge_idle", expected=1)
        coordinator.enqueue()
        coordinator.acknowledge(cancelled, "acknowledge_cancellation")
        wait(lambda value: len(coordinator.active) == 2)
        result.check(
            "fenced cancellation returns the preserved idle worker to useful task dispatch"
        )

        coordinator.release(other)
        wait(lambda value: len(coordinator.active) == 1)
        hold(6, lambda value: value["workload"]["desired_replicas"] == 2, reports=False)
        result.check(
            "expired reporting holds the count instead of treating missing demand as zero",
            "expired"
            in coordinator.inspect()["autoscale"]["progress"].get("reason", ""),
        )
        coordinator.replace()
        coordinator.tick()
        old = coordinator.last_report.copy()
        conflict = {**old, "queued": 1, "oldest_waiting_ms": 0}
        coordinator.submit(conflict, expected=1)
        coordinator.submit({**old, "sequence": old["sequence"] - 1}, expected=1)
        result.check("conflicting and reordered report retries are rejected")
        previous_authority = coordinator.authority
        coordinator.replace()
        coordinator.submit(
            {**old, "authority": previous_authority, "sequence": old["sequence"] + 10},
            expected=1,
        )
        result.check("reporter replacement fences the previous epoch")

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
        result.check(
            "manual scale pauses queue autoscaling",
            coordinator.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("--json", "workload", "autoscale", "resume", "workers")
        coordinator.replace()
        session.command(
            "--json", "scale", "workers", "--replicas", "2", "--request-id", manual
        )
        result.check(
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
        result.check(
            "all four dispatched tasks complete before the final idle retirement",
            len(coordinator.completed) == 4,
        )
        session.command("--json", "workload", "rm", "workers")
        session.wait(lambda: terminal(root), timeout=45)
        result.succeed(diagnostic=args.diagnostic_unjailed)
    finally:
        capacity.unlink(missing_ok=True)
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                session.command("--json", "workload", "rm", "workers")
                session.wait(lambda: terminal(root), timeout=45)
            except (AssertionError, RuntimeError, TimeoutError):
                pass
            session.stop_daemon()
        registry.close()
        identities = observer.stop()
        forced, remaining = terminate_owned(identities)
        result.update(
            peak_observed_application_vms=coordinator.peak_vms,
            completed_tasks=coordinator.completed,
            processes=identities,
            all_processes_terminal=not remaining,
            forced_cleanup=forced,
            disk_free_bytes=shutil.disk_usage(REPO).free,
        )
        if forced or remaining:
            result.fail()
        result.save()
        if result.passed:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
        print(output, flush=True)
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
