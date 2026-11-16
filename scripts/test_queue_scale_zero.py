"""Wake prepared local workers from zero and retire them with application idle proofs."""

import argparse
import copy
import json
import shutil
import socket
import sys
import tempfile
import time
import uuid
from pathlib import Path

from acceptance_http import unused_port
from acceptance_process import process, terminate_owned
from cli_session import CliSession
from node_observer import NodeObserver
from registry_fixture import RegistryFixture
from smoke import prerequisites
from test_queue_autoscale import Coordinator
from test_template_jobs import write_definition
from test_template_services import SERVER, TASK, PreparedQueue, definition
from test_templates import WHEEL_SHA256, Fixture, ResourceLimits, digest, terminal

REPO = Path(__file__).resolve().parent.parent


class Queue(PreparedQueue):
    def __init__(self, session, root):
        super().__init__(session, root)
        self.transitions = []
        self.decisions = {}
        self.results = []

    def inspect(self):
        value = super().inspect()
        count = value["workload"]["desired_replicas"]
        if not self.transitions or self.transitions[-1]["replicas"] != count:
            self.transitions.append(
                {
                    "replicas": count,
                    "at": time.monotonic(),
                    "lifecycle": value["autoscale"]["queue_lifecycle"],
                }
            )
        decision = value["autoscale"]["last_decision"]
        if decision:
            self.decisions[decision["request_id"]] = decision
        return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--prepared", type=Path)
    parser.add_argument("--image", default="docker.io/library/python:3.13-alpine")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    assert digest(args.wheel) == WHEEL_SHA256
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="qz", dir="/var/tmp"))
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
    session = CliSession(
        args.cell.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    lab = Fixture(session)
    observer = NodeObserver(session)
    limits = ResourceLimits()
    queue = Queue(session, root)
    checks = []
    report = {
        "ok": False,
        "root": str(root),
        "faults": args.faults,
        "checks": checks,
        "results": queue.results,
        "transitions": queue.transitions,
        "decisions": queue.decisions,
        "native_mode": "diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        "driver_sha256": digest(Path(__file__)),
        "assets_sha256": digest(args.assets),
        "dependency_sha256": digest(args.wheel),
        "helper_sha256": {
            name: digest(REPO / "scripts" / name)
            for name in (
                "test_templates.py",
                "test_template_jobs.py",
                "test_template_services.py",
                "test_queue_autoscale.py",
                "cli_session.py",
                "node_observer.py",
                "registry_fixture.py",
            )
        },
    }
    (output / "driver.py").write_bytes(Path(__file__).read_bytes())
    capacity = root / "faults/service_capacity_busy"
    port = unused_port()

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def wait(predicate, *, reports=True, timeout=90, coordinator=None):
        owner = coordinator or queue
        return session.wait(
            lambda: predicate(owner.tick(reports=reports)), timeout=timeout
        )

    def hold(seconds, predicate, *, reports=True):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            assert predicate(queue.tick(reports=reports))
            time.sleep(0.15)

    def live_vmms():
        return [
            value["runtime"]["process"]
            for category in ("attempts", "preparations", "management")
            for path in (root / category).glob("*/status.json")
            for value in [json.loads(path.read_text())]
            if value.get("runtime", {}).get("kind") == "running"
            and process(value["runtime"]["process"])
        ]

    def asleep(value):
        return (
            value
            if value["workload"]["desired_replicas"] == 0
            and value["autoscale"]["queue_lifecycle"]["kind"] == "asleep"
            and not live_vmms()
            else None
        )

    def deploy(spec, request=None):
        request = request or str(uuid.uuid4())
        flat = copy.deepcopy(spec)
        source = flat["autoscale"].pop("source")
        path = write_definition(root, flat)
        with path.open("a") as file:
            file.write("\n[autoscale.source]\n")
            file.writelines(
                f"{key} = {json.dumps(value)}\n" for key, value in source.items()
            )
        return request, json.loads(
            session.command(
                "deploy", path, "--request-id", request, "--detach", "--json"
            )
        )

    def collect(instance):
        task = dict(queue.active[instance])
        queue.release(instance)
        wait(lambda value: task["id"] in queue.completed)
        data = json.loads(
            lab.exec(
                session.inspect(instance), "/bin/cat", f"/work/result-{task['id']}.json"
            )
        )
        assert data["task"] == task["id"]
        assert data["dependency"] == "1.17.0"
        queue.results.append(data)
        return data

    def remove(owner=queue):
        target = owner.inspect()["workload"]["id"]
        session.command("workload", "rm", target, "--json")
        session.wait(
            lambda: (
                lab.request("GET", f"/v1/workloads/{target}")["workload"]["state"][
                    "kind"
                ]
                == "removed"
            ),
            timeout=60,
        )
        session.wait(lambda: terminal(root), timeout=45)
        return target

    def no_connection_wake():
        # Publications keep their bound socket, with the existing empty-route behavior.
        with socket.create_connection(("127.0.0.1", port), timeout=2) as connection:
            connection.settimeout(2)
            try:
                connection.sendall(b"GET / HTTP/1.0\r\n\r\n")
                data = connection.recv(4096)
                assert not data, data
            except (ConnectionResetError, BrokenPipeError):
                pass

    def fresh_after_restart(value):
        observed = value["autoscale"]["queue"]["observation"]
        return observed and observed["observer"] == value["autoscale"]["observer"]

    try:
        session.start()
        if args.prepared:
            selection = ["--prepared", args.prepared.resolve()]
        else:
            session.command("pull", args.image, "--json", timeout=300)
            session.wait(lambda: terminal(root, ["preparations"]), timeout=45)
            selection = [args.image, "--pull", "never"]
        session.command(
            "run",
            "-d",
            "--name",
            "source",
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--env",
            "SOURCE_TOKEN=not-inherited",
            *selection,
            "--",
            "/bin/sh",
            "-c",
            "while :; do sleep 1; done",
            timeout=150,
        )
        source = lab.running("source")
        lab.exec(source, "/bin/mkdir", "-p", "/work")
        project = root / "project"
        project.mkdir()
        for name, text in (("server.py", SERVER), ("task.py", TASK), ("version", "v1")):
            (project / name).write_text(text)
        session.command("cp", project, f"{source['id']}:/work/project")
        session.command(
            "cp", args.wheel.resolve(), f"{source['id']}:/tmp/{args.wheel.name}"
        )
        lab.exec(
            source,
            "/usr/local/bin/python3",
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--no-cache-dir",
            "--target",
            "/work/deps",
            f"/tmp/{args.wheel.name}",
        )
        session.command("stop", source["id"], timeout=40)
        template = json.loads(
            session.command(
                "template",
                "create",
                "python",
                "--from",
                source["id"],
                "--json",
                timeout=180,
            )
        )
        report["template"] = template
        sealed = root / "templates" / template["id"] / "private.ext4"
        sealed_digest = digest(sealed)
        session.command("rm", source["id"], timeout=60)
        session.wait(lambda: terminal(root), timeout=40)
        check("prepared template source is removed before the queue workflow")
        spec = definition(port, "python")
        spec["replicas"] = 0
        spec["autoscale"]["min_replicas"] = 0
        request, initial = deploy(spec)
        original_revision = initial["workload"]["revision"]
        wait(
            lambda value: asleep(value) if value["publication"]["bound"] else None,
            reports=False,
        )
        queue.register()
        wait(lambda value: asleep(value) and fresh_after_restart(value))
        report["initial"] = queue.inspect()
        check(
            "zero workers accept reporter registration and fresh complete empty-worker reports",
            not live_vmms(),
        )
        invalid = copy.deepcopy(spec)
        invalid["name"] = "invalid-connections"
        invalid["autoscale"]["source"] = {
            "kind": "connections",
            "upper_connections": 8,
            "lower_connections": 1,
        }
        lab.request(
            "POST",
            "/v1/workloads",
            {"request_id": str(uuid.uuid4()), "spec": invalid},
            expected=422,
        )
        queue.submit(
            {**queue.last_report, "sequence": queue.sequence + 1, "active": 1},
            expected=1,
        )
        check(
            "connection-based zero minimum and inconsistent zero-worker activity are rejected"
        )
        no_connection_wake()
        hold(1.2, lambda value: bool(asleep(value)))
        check("a bound publication at zero does not buffer requests or wake workers")
        if args.faults:
            capacity.parent.mkdir(exist_ok=True)
            capacity.touch()
        queue.enqueue(4)
        started = time.monotonic()
        if args.faults:
            blocked = wait(
                lambda value: (
                    value
                    if value["workload"]["desired_replicas"] == 1
                    and value["replicas"][0]["replica"].get("blocked")
                    else None
                )
            )
            launch = blocked["replicas"][0]["replica"]["run_request"]
            decision = blocked["autoscale"]["last_decision"]["request_id"]
            check(
                "capacity pressure leaves one durable activation without an instance or VMM",
                blocked["replicas"][0]["instance"] is None
                and not live_vmms()
                and blocked["autoscale"]["queue_lifecycle"]["kind"] == "waking",
            )
            session.crash_daemon()
            session.start()
            hold(
                2,
                lambda value: (
                    value["workload"]["desired_replicas"] == 1
                    and value["replicas"][0]["replica"]["run_request"] == launch
                    and value["replicas"][0]["instance"] is None
                ),
            )
            recovered = queue.inspect()
            check(
                "daemon recovery and repeated reports retain the same capacity-blocked activation",
                recovered["autoscale"]["last_decision"]["request_id"] == decision,
            )
            report["capacity_wait"] = recovered
            capacity.unlink()
        first = wait(lambda value: value if len(queue.ready(value)) >= 1 else None)
        report["first_ready_seconds"] = time.monotonic() - started
        report["first_ready"] = first
        scaled = wait(
            lambda value: (
                value
                if len(queue.active) == 2 and len(queue.ready(value)) == 2
                else None
            )
        )
        first_targets = queue.ready(scaled)
        report["scaled"] = scaled
        check(
            "queued demand activates one worker and scales to two from the pinned template",
            scaled["source"]["state"]["template"] == template["id"]
            and any(
                d["previous_replicas"] == 0 and d["desired_replicas"] == 1
                for d in queue.decisions.values()
            ),
        )
        for instance in list(queue.active):
            collect(instance)
        wait(lambda value: not queue.pending and len(queue.active) == 2)
        report["first_task_seconds"] = time.monotonic() - started
        hold(4.5, lambda value: value["workload"]["desired_replicas"] == 2)
        check("an empty queue does not retire workers with active tasks")
        idle = next(iter(queue.active))
        collect(idle)
        operation = wait(lambda value: queue.retirement(value, "quiescing"))
        assert operation["target"]["instance"] == idle
        queue.enqueue()
        cancelling = wait(lambda value: queue.retirement(value, "cancelling"))
        check(
            "new demand cancels quiescence while the selected worker keeps its claim barrier",
            idle not in queue.active and len(queue.pending) == 1,
        )
        queue.acknowledge(cancelling, "acknowledge_cancellation")
        wait(lambda value: len(queue.active) == 2 and not queue.pending)
        collect(idle)
        operation = wait(lambda value: queue.retirement(value, "quiescing"))
        queue.acknowledge(operation, "acknowledge_idle")
        wait(
            lambda value: (
                queue.retirement(value, "completed") and len(queue.ready(value)) == 1
            )
        )
        queue.acknowledge(operation, "acknowledge_idle", expected=1)
        busy = next(iter(queue.active))
        check(
            "only the acknowledged idle worker retires and its busy sibling continues",
            busy != idle and queue.task_state(queue.active[busy])["kind"] == "running",
        )
        collect(busy)
        final = wait(lambda value: queue.retirement(value, "quiescing"))
        assert final["target"]["instance"] == busy
        session.crash_daemon()
        session.start()
        recovered = queue.inspect()
        assert recovered["autoscale"]["queue"]["retirement"]["id"] == final["id"]
        wait(fresh_after_restart)
        check(
            "final retirement recovers its exact identity after daemon restart",
            recovered["source"] == initial["source"],
        )
        queue.acknowledge(final, "acknowledge_idle")
        sleeping = wait(asleep)
        report["first_sleep"] = sleeping
        check(
            "the final acknowledged worker reaches zero only after VMM termination and cleanup",
            not live_vmms()
            and len(queue.results) == 5
            and len({r["machine_id"] for r in queue.results}) == 2,
        )
        assert [value["replicas"] for value in queue.transitions][:5] == [0, 1, 2, 1, 0]
        updated_spec = copy.deepcopy(spec)
        updated_spec["environment"]["APP_REVISION"] = "updated-while-asleep"
        _, updated = deploy(updated_spec)
        updated_revision = updated["workload"]["revision"]
        check(
            "an asleep service accepts a new pinned revision without creating a worker",
            updated_revision != original_revision and bool(asleep(queue.inspect())),
        )
        hold(3.5, lambda value: bool(asleep(value)), reports=False)
        stale = queue.inspect()
        queue.submit(queue.last_report)
        receipt = stale["autoscale"]["queue"]["observation"]["received_at"]
        queue.enqueue()
        hold(1.2, lambda value: bool(asleep(value)), reports=False)
        current = queue.inspect()
        check(
            "expired observations and identical report retries cannot wake a worker or refresh freshness",
            current["autoscale"]["queue"]["observation"]["received_at"] == receipt
            and current["autoscale"]["progress"]["kind"] == "blocked",
        )
        session.command("template", "rm", template["id"], "--json")
        session.command("image", "prune", "--all", "--json", timeout=120)
        lab.request(
            "POST",
            "/v1/workloads",
            {
                "request_id": str(uuid.uuid4()),
                "spec": {**spec, "name": "rejected-consumer"},
            },
            expected=(409, 422),
        )
        report["sleeping_template_owners"] = lab.template(template["id"])
        second_started = time.monotonic()
        second = wait(
            lambda value: (
                value
                if len(queue.ready(value)) == 1 and len(queue.active) == 1
                else None
            )
        )
        report["second_ready_seconds"] = time.monotonic() - second_started
        second_instance = next(iter(queue.active))
        second_result = collect(second_instance)
        report["second_task_seconds"] = time.monotonic() - second_started
        report["second_ready"] = second
        queue.acknowledge(final, "acknowledge_idle", expected=1)
        check(
            "a second batch wakes a fresh worker from the updated revision despite deletion intent and pruning",
            second["workload"]["revision"] == updated_revision
            and second["source"]["state"]["template"] == template["id"]
            and second_instance not in {target["instance"] for target in first_targets}
            and second_result["count"] == 1,
        )
        assert [value["replicas"] for value in queue.transitions][:6] == [
            0,
            1,
            2,
            1,
            0,
            1,
        ]
        manual = str(uuid.uuid4())
        session.command(
            "scale", "workers", "--replicas", 0, "--request-id", manual, "--json"
        )
        queue.enqueue()
        queue.submit(
            {
                **queue.last_report,
                "sequence": queue.sequence + 1,
                "queued": 1,
                "oldest_waiting_ms": 1,
                "workers": [],
                "active": 0,
            },
            expected=1,
        )
        hold(
            2,
            lambda value: (
                value["workload"]["desired_replicas"] == 0
                and value["autoscale"]["queue_lifecycle"]["kind"] == "paused"
                and not live_vmms()
            ),
            reports=False,
        )
        check(
            "manual zero stays paused and rejects reports from the old policy authority"
        )
        session.command("workload", "rollback", "workers", original_revision, "--json")
        check(
            "rollback while asleep preserves zero and selects the original pinned source",
            queue.inspect()["workload"]["revision"] == original_revision
            and not live_vmms(),
        )
        if args.faults:
            capacity.touch()
        report["sealed_digest_after"] = digest(sealed)
        assert report["sealed_digest_after"] == sealed_digest
        session.command("workload", "autoscale", "resume", "workers", "--json")
        queue.replace()
        if args.faults:
            pending = wait(
                lambda value: (
                    value
                    if value["workload"]["desired_replicas"] == 1
                    and value["replicas"][0]["instance"] is None
                    and value["replicas"][0]["replica"].get("blocked")
                    else None
                )
            )
            removed_pending = list(queue.pending)
            report["removed_activation"] = pending
            target = remove()
            capacity.unlink()
            check(
                "removal cancels a pending activation without executing its retained application task",
                queue.pending == removed_pending and not live_vmms(),
            )
        else:
            wait(lambda value: len(queue.ready(value)) == 1 and len(queue.active) == 1)
            collect(next(iter(queue.active)))
            check(
                "explicit resume and renewed reporter authority wake the rolled-back revision",
                queue.inspect()["workload"]["revision"] == original_revision,
            )
            target = remove()
        lab.request(
            "POST",
            f"/v1/workloads/{target}/autoscale/queue/report",
            queue.last_report,
            expected=409,
        )
        session.wait(
            lambda: lab.template(template["id"])["state"]["kind"] == "deleted",
            timeout=45,
        )
        check(
            "workload removal rejects later reports and releases sleeping revision references",
            not sealed.parent.exists(),
        )
        report["sealed_digest_before"] = sealed_digest
        report["wake_timing_note"] = (
            "First-batch timings include controlled task holds and optional injected capacity wait. Second-batch timings start when fresh demand reporting resumes."
        )

        # Exercise deferred image acquisition and later pinned activation separately.
        image_spec = copy.deepcopy(spec)
        image_spec.pop("template")
        image_spec["image"] = f"{registry.authority}/test/app:latest"
        image_spec["published_ports"] = []
        image_spec["entrypoint"] = "/bin/sh"
        image_spec["argv"] = ["-c", "touch /tmp/ready; while :; do sleep 1; done"]
        _, image_initial = deploy(image_spec)
        image_queue = Coordinator(session, root)
        assert image_initial["source"]["state"]["kind"] == "deferred"
        image_queue.register()
        image_queue.enqueue()
        image_started = time.monotonic()
        wait(
            lambda value: len(image_queue.active) == 1,
            coordinator=image_queue,
            timeout=180,
        )
        image_ready = image_queue.inspect()
        pinned_image = image_ready["source"]
        image_queue.release(next(iter(image_queue.active)))
        wait(lambda value: len(image_queue.completed) == 1, coordinator=image_queue)
        retirement = wait(
            lambda value: image_queue.retirement(value, "quiescing"),
            coordinator=image_queue,
        )
        image_queue.acknowledge(retirement, "acknowledge_idle")
        wait(asleep, coordinator=image_queue)
        session.command("image", "prune", "--all", "--json", timeout=120)
        image_queue.enqueue()
        wait(lambda value: len(image_queue.active) == 1, coordinator=image_queue)
        image_second = image_queue.inspect()
        check(
            "ordinary image workers acquire lazily, sleep, and wake from their retained image pin",
            image_second["source"] == pinned_image
            and image_second["replicas"][0]["instance"]["id"]
            != image_ready["replicas"][0]["instance"]["id"],
        )
        image_queue.release(next(iter(image_queue.active)))
        wait(lambda value: len(image_queue.completed) == 2, coordinator=image_queue)
        report["image_workflow"] = {
            "initial": image_initial,
            "first": image_ready,
            "second": image_second,
            "elapsed_seconds": time.monotonic() - image_started,
        }
        remove(image_queue)
        check(
            "all source types finish without retaining application VMMs",
            not live_vmms(),
        )
        report["ok"] = True
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for value in lab.request("GET", "/v1/workloads"):
                    session.command("workload", "rm", value["id"], "--json")
                session.wait(
                    lambda: not lab.request("GET", "/v1/workloads"), timeout=60
                )
                capacity.unlink(missing_ok=True)
                for value in json.loads(session.command("template", "ls", "--json")):
                    if value["deletion_request"] is None:
                        session.command("template", "rm", value["id"], "--json")
                for instance in json.loads(session.command("ps", "--json")):
                    if instance["observed"]["kind"] != "removed":
                        session.command("stop", instance["id"], timeout=45)
                        session.command("rm", instance["id"], timeout=45)
                session.wait(lambda: terminal(root), timeout=45)
            except (AssertionError, RuntimeError, TimeoutError) as error:
                report["cleanup_error"] = str(error)
            session.stop_daemon()
        registry.close()
        identities = observer.stop()
        forced, remaining = terminate_owned(identities)
        limits.stop()
        report.update(
            binary_sha256=digest(session.cell),
            processes=identities,
            forced_cleanup=forced,
            all_processes_terminal=not remaining,
            peak_vmm_count=limits.peak_vmm_count,
            minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
            disk_free_bytes=shutil.disk_usage(REPO).free,
        )
        report["ok"] = (
            report["ok"]
            and not forced
            and not remaining
            and limits.valid()
            and "cleanup_error" not in report
        )
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(output, flush=True)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
