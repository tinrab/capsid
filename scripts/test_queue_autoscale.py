"""Run a host-coordinated task queue on two small, unpublished worker VMs."""

import argparse
import base64
import hashlib
import json
import shutil
import sys
import tempfile
import time
import uuid
from pathlib import Path

from acceptance_process import process, terminate_owned
from cli_session import CliSession, UnixHTTP
from node_observer import NodeObserver
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, default=REPO / "target/debug/capsid")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="qs", dir="/var/tmp"))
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
    checks = []
    result = {
        "ok": False,
        "root": str(root),
        "checks": checks,
        "faults": args.faults,
        "native_mode": "diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "assets_sha256": hashlib.sha256(args.assets.read_bytes()).hexdigest(),
    }
    capacity = root / "faults/service_capacity_busy"
    coordinator = Coordinator(session, root)

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def wait(predicate, timeout=40, reports=True):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = coordinator.tick(reports=reports)
            if observed := predicate(value):
                return observed
            time.sleep(0.15)
        raise TimeoutError(f"queue workflow timed out: {coordinator.inspect()}")

    def hold(seconds, predicate, reports=True):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            assert predicate(coordinator.tick(reports=reports))
            time.sleep(0.15)

    try:
        session.start()
        session.command(
            "pull", f"{registry.authority}/test/app:latest", "--json", timeout=240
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
        session.command("deploy", definition, "--json", timeout=150)
        first = wait(
            lambda value: (
                coordinator.ready(value) if len(coordinator.ready(value)) == 1 else None
            ),
            reports=False,
        )[0]
        coordinator.register()
        check(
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
            check(
                "capacity wait preserves one busy worker and the accepted pending replica"
            )
        replicas_before_restart = [
            entry["id"] for entry in coordinator.inspect()["workload"]["replicas"]
        ]
        session.crash_daemon()
        session.start()
        check(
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
        check(
            "empty queue with two active tasks preserves both busy attempts",
            not coordinator.pending,
        )

        # Deliberately retire the lower ordinal. Generic scale-down picks the other worker.
        coordinator.release(first["instance"])
        retirement = wait(lambda value: coordinator.retirement(value, "quiescing"))
        check(
            "retirement selects the completed worker while its sibling stays busy",
            retirement["target"]["instance"] == first["instance"],
        )
        session.crash_daemon()
        session.start()
        check(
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
        check(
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
        check(
            "idle acknowledgement timeout preserves both workers and useful work",
            coordinator.inspect()["workload"]["desired_replicas"] == 2
            and coordinator.task_state(coordinator.active[busy])["kind"] == "running",
        )
        coordinator.acknowledge(timed, "acknowledge_idle", expected=1)
        coordinator.enqueue()
        coordinator.acknowledge(cancelled, "acknowledge_cancellation")
        wait(lambda value: len(coordinator.active) == 2)
        check(
            "fenced cancellation returns the preserved idle worker to useful task dispatch"
        )

        coordinator.release(other)
        wait(lambda value: len(coordinator.active) == 1)
        hold(6, lambda value: value["workload"]["desired_replicas"] == 2, reports=False)
        check(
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
        check("conflicting and reordered report retries are rejected")
        previous_authority = coordinator.authority
        coordinator.replace()
        coordinator.submit(
            {**old, "authority": previous_authority, "sequence": old["sequence"] + 10},
            expected=1,
        )
        check("reporter replacement fences the previous epoch")

        session.command("workload", "autoscale", "pause", "workers", "--json")
        hold(
            3,
            lambda value: (
                value["autoscale"]["mode"]["kind"] == "paused"
                and value["workload"]["desired_replicas"] == 2
            ),
            reports=False,
        )
        session.command("workload", "autoscale", "resume", "workers", "--json")
        coordinator.replace()
        manual = str(uuid.uuid4())
        session.command(
            "scale", "workers", "--replicas", "2", "--request-id", manual, "--json"
        )
        check(
            "manual scale pauses queue autoscaling",
            coordinator.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("workload", "autoscale", "resume", "workers", "--json")
        coordinator.replace()
        session.command(
            "scale", "workers", "--replicas", "2", "--request-id", manual, "--json"
        )
        check(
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
        check(
            "all four dispatched tasks complete before the final idle retirement",
            len(coordinator.completed) == 4,
        )
        session.command("workload", "rm", "workers", "--json")
        session.wait(lambda: terminal(root), timeout=45)
        result["ok"] = True
    finally:
        capacity.unlink(missing_ok=True)
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                session.command("workload", "rm", "workers", "--json")
                session.wait(lambda: terminal(root), timeout=45)
            except (AssertionError, RuntimeError, TimeoutError):
                pass
            session.stop_daemon()
        registry.close()
        identities = observer.stop()
        forced, remaining = terminate_owned(identities)
        result.update(
            binary_sha256=hashlib.sha256(session.capsid.read_bytes()).hexdigest(),
            peak_observed_application_vms=coordinator.peak_vms,
            completed_tasks=coordinator.completed,
            processes=identities,
            all_processes_terminal=not remaining,
            forced_cleanup=forced,
            disk_free_bytes=shutil.disk_usage(REPO).free,
        )
        result["ok"] = result["ok"] and not forced and not remaining
        (output / "report.json").write_text(json.dumps(result, indent=2) + "\n")
        print(output, flush=True)
    return 0 if result["ok"] else 1


class Coordinator:
    """One trusted dispatcher. Task completion comes from attempt-bound exec receipts.

    This fixture retains its in-memory queue across daemon restarts. It never retries
    a task on another attempt or claims exactly-once effects outside its guest.
    """

    def __init__(self, session, root):
        self.session, self.root = session, root
        self.authority = None
        self.sequence = 0
        self.pending, self.completed = [], []
        self.enqueued_at = {}
        self.active = {}
        self.auto_ack = False
        self.last_report = None
        self.peak_vms = 0

    def enqueue(self, count=1):
        for _ in range(count):
            identity = str(uuid.uuid4())
            self.pending.append(identity)
            self.enqueued_at[identity] = time.monotonic()

    def inspect(self):
        live = sum(
            value.get("runtime", {}).get("kind") == "running"
            and process(value["runtime"]["process"])
            for path in (self.root / "attempts").glob("*/status.json")
            for value in [json.loads(path.read_text())]
        )
        self.peak_vms = max(self.peak_vms, live)
        assert live <= 3
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        return self.session.json("workload", "inspect", "workers")

    @staticmethod
    def ready(value):
        return [
            {
                "revision": entry["replica"]["revision"],
                "instance": entry["instance"]["id"],
                "attempt": entry["instance"]["attempt"],
            }
            for entry in value["replicas"]
            if entry["replica"]["state"]["kind"] == "bound"
            and entry["instance"]
            and entry["instance"]["desired"] == "running"
            and entry["instance"]["observed"].get("application_ready")
        ]

    @staticmethod
    def retirement(value, phase):
        operation = value["autoscale"]["queue"]["retirement"]
        return operation if operation and operation["phase"]["kind"] == phase else None

    def control(self, operation, expected=0):
        path = self.root / "queue-control.json"
        path.write_text(
            json.dumps({"request_id": str(uuid.uuid4()), "operation": operation})
        )
        value = self.session.command(
            "--json",
            "workload",
            "autoscale",
            "queue",
            "control",
            "workers",
            path,
            expected=expected,
        )
        return json.loads(value) if expected == 0 else None

    def register(self):
        self.authority = self.control(
            {"kind": "register", "reporter": str(uuid.uuid4())}
        )["authority"]
        self.sequence = 0

    def replace(self):
        self.authority = self.control(
            {
                "kind": "replace",
                "expected": self.authority,
                "reporter": str(uuid.uuid4()),
            }
        )["authority"]
        self.sequence = 0

    def acknowledge(self, operation, kind, expected=0):
        return self.control(
            {
                "kind": kind,
                "authority": operation["authority"],
                "retirement": operation["id"],
                "target": operation["target"],
            },
            expected,
        )

    def submit(self, report, expected=0):
        path = self.root / "queue-report.json"
        path.write_text(json.dumps(report))
        return self.session.command(
            "workload",
            "autoscale",
            "queue",
            "report",
            "workers",
            path,
            expected=expected,
        )

    def request(self, method, path, body=None):
        connection = UnixHTTP(self.session.socket_path)
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status == 200, value
            return value
        finally:
            connection.close()

    def task_state(self, task):
        value = self.request(
            "GET",
            f"/v1/instances/{task['target']['instance']}/exec/{task['request_id']}?attempt={task['target']['attempt']}",
        )
        assert value["kind"] == "exec", value
        return value["state"]

    def release(self, instance):
        task = self.active[instance]
        self.session.command(
            "exec",
            instance,
            "--attempt",
            task["target"]["attempt"],
            "--",
            "/bin/touch",
            f"/tmp/release-{task['id']}",
        )

    def task_argv(self, identity):
        return [
            "/bin/sh",
            "-c",
            f"while [ ! -e /tmp/release-{identity} ]; do sleep 0.2; done; echo {identity}",
        ]

    def tick(self, reports=True):
        value = self.inspect()
        for instance, task in list(self.active.items()):
            state = self.task_state(task)
            if state["kind"] == "exited":
                assert (
                    base64.b64decode(state["stdout"]).decode().strip() == task["id"]
                ), state
                self.completed.append(task["id"])
                del self.active[instance]
            else:
                assert state["kind"] == "running", state
        if not reports or self.authority is None:
            return value
        operation = value["autoscale"]["queue"]["retirement"]
        barrier = (
            operation["target"]["instance"]
            if operation
            and operation["phase"]["kind"] not in ["cancelled", "completed"]
            else None
        )
        targets = self.ready(value)
        for target in targets:
            if (
                self.pending
                and target["instance"] not in self.active
                and target["instance"] != barrier
            ):
                identity = self.pending.pop(0)
                task = {
                    "id": identity,
                    "request_id": str(uuid.uuid4()),
                    "target": target,
                }
                self.request(
                    "POST",
                    f"/v1/instances/{target['instance']}/exec",
                    {
                        "request_id": task["request_id"],
                        "expected_attempt": target["attempt"],
                        "argv": self.task_argv(identity),
                    },
                )
                self.active[target["instance"]] = task
        self.sequence += 1
        self.last_report = {
            "authority": self.authority,
            "sequence": self.sequence,
            "queued": len(self.pending),
            "active": len(self.active),
            "oldest_waiting_ms": int(
                (
                    time.monotonic()
                    - min(self.enqueued_at[task] for task in self.pending)
                )
                * 1000
            )
            if self.pending
            else None,
            "workers": [
                {"target": target, "active": int(target["instance"] in self.active)}
                for target in targets
            ],
        }
        try:
            self.submit(self.last_report)
        except AssertionError as error:
            # A committed retirement may invalidate an inspected target before submission.
            # Re-inspect on the next tick. Do not alter or replay application tasks.
            if not any(
                message in str(error)
                for message in [
                    "queue report includes a stale worker attempt",
                    "controller has not started observing this policy",
                ]
            ):
                raise
            return self.inspect()
        if (
            self.auto_ack
            and operation
            and operation["phase"]["kind"] == "quiescing"
            and barrier not in self.active
        ):
            self.acknowledge(operation, "acknowledge_idle")
        return self.inspect()


def terminal(root):
    return all(
        (
            value.get("runtime", {}).get("kind") != "running"
            or not process(value["runtime"]["process"])
        )
        and not process(value.get("supervisor", value.get("process")))
        for category in ["attempts", "publishers", "preparations"]
        for path in (root / category).glob("*/status.json")
        for value in [json.loads(path.read_text())]
    )


if __name__ == "__main__":
    raise SystemExit(main())
