#!/usr/bin/env python3
"""Wake local workers of a committed Python image from zero and retire them with
application idle proofs."""

import copy
import json
import shutil
import socket
import time
import uuid
from pathlib import Path

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_process import process, terminal, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import CliSession
from committed_image import (
    WHEEL_SHA256,
    Fixture,
    ResourceLimits,
    commit,
    image_disk,
    import_python,
    write_definition,
)
from guest_images import digest
from node_observer import NodeObserver
from prepared_queue import SERVER, TASK, Coordinator, PreparedQueue, definition
from registry_fixture import RegistryFixture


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
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "wheel",
        "diagnostic-unjailed",
        python_layout=PYTHON_LAYOUT,
    )
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    with suite(
        args,
        "qz",
        faults=args.faults,
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        assets_sha256=digest(args.assets),
        dependency_sha256=digest(args.wheel),
    ) as report:
        assert digest(args.wheel) == WHEEL_SHA256
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        root, output = report.root, report.directory
        report["helper_sha256"] = {
            name: digest(REPO / "scripts" / name)
            for name in (
                "committed_image.py",
                "prepared_queue.py",
                "cli_session.py",
                "node_observer.py",
                "registry_fixture.py",
            )
        }
        (output / "driver.py").write_bytes(Path(__file__).read_bytes())
        registry = RegistryFixture(REPO / "fixtures/oci/hello")
        report.defer(registry.close)
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        lab = Fixture(session)
        observer = NodeObserver(session)
        limits = ResourceLimits()

        @report.defer
        def end_owned_processes():
            identities = observer.stop()
            forced, remaining = terminate_owned(identities)
            limits.stop()
            report.update(
                processes=identities,
                forced_cleanup=forced,
                all_processes_terminal=not remaining,
                peak_vmm_count=limits.peak_vmm_count,
                minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
                disk_free_bytes=shutil.disk_usage(REPO).free,
            )
            assert not forced and not remaining, "owned processes outlived cleanup"
            assert limits.valid(), "the run exceeded its resource limits"

        queue = Queue(session, root)
        report.update(
            results=queue.results,
            transitions=queue.transitions,
            decisions=queue.decisions,
        )
        capacity = root / "faults/service_capacity_busy"

        @report.defer
        def stop():
            if session.daemon is None or session.daemon.poll() is not None:
                return
            try:
                for value in lab.request("GET", "/v1/workloads"):
                    session.command("--json", "workload", "rm", value["id"])
                session.wait(
                    lambda: not lab.request("GET", "/v1/workloads"), timeout=60
                )
                capacity.unlink(missing_ok=True)
                for instance in session.json("ps"):
                    if instance["observed"]["kind"] != "removed":
                        session.command("stop", instance["id"], timeout=45)
                        session.command("rm", instance["id"], timeout=45)
                session.wait(lambda: terminal(root), timeout=45)
            finally:
                session.stop_daemon()

        port = unused_port()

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
            return request, session.json(
                "deploy", path, "--request-id", request, "--detach"
            )

        def collect(instance):
            task = dict(queue.active[instance])
            queue.release(instance)
            wait(lambda value: task["id"] in queue.completed)
            data = json.loads(
                lab.exec(
                    session.inspect(instance),
                    "/bin/cat",
                    f"/work/result-{task['id']}.json",
                )
            )
            assert data["task"] == task["id"]
            assert data["dependency"] == "1.17.0"
            queue.results.append(data)
            return data

        def remove(owner=queue):
            target = owner.inspect()["workload"]["id"]
            session.command("--json", "workload", "rm", target)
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
            # A controller that just started has no status until it looked.
            status = value["autoscale"]["status"]
            return status and status["measured"] is not None

        session.start()
        import_python(session, args.python_layout)
        project = root / "project"
        project.mkdir()
        for name, text in (("server.py", SERVER), ("task.py", TASK), ("version", "v1")):
            (project / name).write_text(text)
        source = lab.python_source(project, args.wheel)
        committed = commit(session, source["id"], "python")
        report["committed"] = committed
        image = committed["state"]["image"]["id"]
        disk = image_disk(root, image)
        disk_digest = digest(disk)
        lab.remove(source)
        session.wait(lambda: terminal(root), timeout=40)
        report.check(
            "the committed image's source is removed before the queue workflow"
        )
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
        report.check(
            "zero workers accept reporter registration and fresh complete empty-worker reports",
            not live_vmms(),
        )
        invalid = copy.deepcopy(spec)
        invalid["name"] = "invalid-connections"
        invalid["autoscale"]["source"] = {
            "kind": "connections",
            "connections_per_replica": 8,
        }
        lab.request(
            "POST",
            "/v1/workloads",
            {"request_id": str(uuid.uuid4()), "spec": invalid},
            expected=400,
        )
        queue.submit(
            {**queue.last_report, "sequence": queue.sequence + 1, "active": 1},
            expected=1,
        )
        report.check(
            "connection-based zero minimum and inconsistent zero-worker activity are rejected"
        )
        no_connection_wake()
        hold(1.2, lambda value: bool(asleep(value)))
        report.check(
            "a bound publication at zero does not buffer requests or wake workers"
        )
        if args.faults:
            capacity.parent.mkdir(exist_ok=True)
            capacity.touch()
        queue.enqueue(4)
        started = time.monotonic()
        if args.faults:
            blocked = wait(
                lambda value: (
                    value
                    if value["workload"]["desired_replicas"] == 2
                    and all(
                        entry["replica"].get("blocked") for entry in value["replicas"]
                    )
                    else None
                )
            )

            def launches(value):
                return [entry["replica"]["run_request"] for entry in value["replicas"]]

            decision = blocked["autoscale"]["last_decision"]["request_id"]
            report.check(
                "capacity pressure leaves one durable activation without an instance or VMM",
                all(entry["instance"] is None for entry in blocked["replicas"])
                and not live_vmms()
                and blocked["autoscale"]["queue_lifecycle"]["kind"] == "waking",
            )
            session.crash_daemon()
            session.start()
            hold(
                2,
                lambda value: (
                    value["workload"]["desired_replicas"] == 2
                    and launches(value) == launches(blocked)
                    and all(entry["instance"] is None for entry in value["replicas"])
                ),
            )
            recovered = queue.inspect()
            report.check(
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
        report.check(
            "queued demand wakes as many workers as it needs from the pinned image",
            scaled["source"]["state"]["resolved"]["image"] == image
            and any(
                d["previous_replicas"] == 0 and d["desired_replicas"] == 2
                for d in queue.decisions.values()
            ),
        )
        for instance in list(queue.active):
            collect(instance)
        wait(lambda value: not queue.pending and len(queue.active) == 2)
        report["first_task_seconds"] = time.monotonic() - started
        hold(4.5, lambda value: value["workload"]["desired_replicas"] == 2)
        report.check("an empty queue does not retire workers with active tasks")
        idle = next(iter(queue.active))
        collect(idle)
        operation = wait(lambda value: queue.retirement(value, "quiescing"))
        assert operation["target"]["instance"] == idle
        queue.enqueue()
        cancelling = wait(lambda value: queue.retirement(value, "cancelling"))
        report.check(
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
        report.check(
            "only the acknowledged idle worker retires and its busy sibling continues",
            busy != idle and queue.task_state(queue.active[busy])["kind"] == "running",
        )
        collect(busy)
        final = wait(lambda value: queue.retirement(value, "quiescing"))
        assert final["target"]["instance"] == busy
        # The source resolves its image after the deploy, so compare with
        # what it was when the daemon stopped.
        before = queue.inspect()["source"]
        session.crash_daemon()
        session.start()
        recovered = queue.inspect()
        assert recovered["autoscale"]["queue"]["retirement"]["id"] == final["id"]
        wait(fresh_after_restart)
        report.check(
            "final retirement recovers its exact identity after daemon restart",
            recovered["source"] == before,
        )
        queue.acknowledge(final, "acknowledge_idle")
        sleeping = wait(asleep)
        report["first_sleep"] = sleeping
        report.check(
            "the final acknowledged worker reaches zero only after VMM termination and cleanup",
            not live_vmms()
            and len(queue.results) == 5
            and len({r["machine_id"] for r in queue.results}) == 2,
        )
        assert [value["replicas"] for value in queue.transitions][:4] == [0, 2, 1, 0]
        updated_spec = copy.deepcopy(spec)
        updated_spec["environment"]["APP_REVISION"] = "updated-while-asleep"
        _, updated = deploy(updated_spec)
        updated_revision = updated["workload"]["revision"]
        report.check(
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
        report.check(
            "expired observations and identical report retries cannot wake a worker or refresh freshness",
            current["autoscale"]["queue"]["observation"]["received_at"] == receipt
            and current["autoscale"]["status"]["progress"]["kind"] == "blocked",
        )
        session.command("--json", "image", "prune", "--all", timeout=120)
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
        report.check(
            "a second batch wakes a fresh worker from the updated revision despite cache pruning",
            second["workload"]["revision"] == updated_revision
            and second["source"]["state"]["resolved"]["image"] == image
            and second_instance not in {target["instance"] for target in first_targets}
            and second_result["count"] == 1,
        )
        assert [value["replicas"] for value in queue.transitions][:5] == [0, 2, 1, 0, 1]
        manual = str(uuid.uuid4())
        session.command(
            "--json", "scale", "workers", "--replicas", 0, "--request-id", manual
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
        report.check(
            "manual zero stays paused and rejects reports from the old policy authority"
        )
        session.command("--json", "workload", "rollback", "workers", original_revision)
        report.check(
            "rollback while asleep preserves zero and selects the original pinned source",
            queue.inspect()["workload"]["revision"] == original_revision
            and not live_vmms(),
        )
        if args.faults:
            capacity.touch()
        report.check(
            "worker tasks leave the committed image's disk unchanged",
            digest(disk) == disk_digest,
        )
        session.command("--json", "workload", "autoscale", "resume", "workers")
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
            report.check(
                "removal cancels a pending activation without executing its retained application task",
                queue.pending == removed_pending and not live_vmms(),
            )
        else:
            wait(lambda value: len(queue.ready(value)) == 1 and len(queue.active) == 1)
            collect(next(iter(queue.active)))
            report.check(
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
        report.check("workload removal rejects later reports")
        report["wake_timing_note"] = (
            "First-batch timings include controlled task holds and optional injected capacity wait. Second-batch timings start when fresh demand reporting resumes."
        )

        # Exercise deferred image acquisition and later pinned activation separately.
        image_spec = copy.deepcopy(spec)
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
        session.command("--json", "image", "prune", "--all", timeout=120)
        image_queue.enqueue()
        wait(lambda value: len(image_queue.active) == 1, coordinator=image_queue)
        image_second = image_queue.inspect()
        report.check(
            "registry image workers acquire lazily, sleep, and wake from their retained image pin",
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
        report.check(
            "all source types finish without retaining application VMMs",
            not live_vmms(),
        )
        report.succeed()


if __name__ == "__main__":
    main()
