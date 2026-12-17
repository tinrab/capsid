#!/usr/bin/env python3
"""Run services from committed Python images through local queue scaling, updates,
and rollback."""

import http.client
import json
import shutil
import time
import uuid
from pathlib import Path

from acceptance_arguments import APP, PYTHON_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_process import terminal, terminate_owned
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from committed_image import (
    PYTHON_BASE,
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
from prepared_queue import SERVER, TASK, PreparedQueue, definition


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "wheel",
        "diagnostic-unjailed",
        python_layout=PYTHON_LAYOUT,
    )
    args = parser.parse_args()
    with suite(
        args,
        "is",
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
    ) as report:
        assert digest(args.wheel) == WHEEL_SHA256
        assert shutil.disk_usage(REPO).free >= 20 * 1024**3
        root, output = report.root, report.directory
        report["root"] = str(root)
        images = report["images"] = []
        results = report["task_results"] = []
        report["assets_sha256"] = digest(args.assets)
        report["dependency_sha256"] = digest(args.wheel)
        report["helper_sha256"] = {
            name: digest(REPO / "scripts" / name)
            for name in (
                "committed_image.py",
                "prepared_queue.py",
                "cli_session.py",
                "node_observer.py",
            )
        }
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        observer = NodeObserver(session)
        limits = ResourceLimits()
        lab = Fixture(session)
        queue = PreparedQueue(session, root)

        @report.defer
        def stop_everything():
            identities = observer.stop()
            forced, remaining = terminate_owned(identities)
            limits.stop()
            report.update(
                processes=identities,
                all_processes_terminal=not remaining,
                forced_cleanup=forced,
                peak_vmm_count=limits.peak_vmm_count,
                minimum_disk_free_bytes=limits.minimum_disk_free_bytes,
                disk_free_bytes=shutil.disk_usage(REPO).free,
            )
            assert not forced and not remaining, "owned processes outlived cleanup"
            assert limits.valid(), "VMM count or free storage left local limits"

        @report.defer
        def remove_everything():
            if session.daemon is not None and session.daemon.poll() is None:
                try:
                    for value in lab.request("GET", "/v1/workloads"):
                        if value["state"]["kind"] != "removed":
                            session.command("--json", "workload", "rm", value["id"])
                    session.wait(
                        lambda: not lab.request("GET", "/v1/workloads"), timeout=60
                    )
                    for instance in session.json("ps"):
                        if instance["observed"]["kind"] != "removed":
                            session.command("stop", instance["id"], timeout=40)
                            session.command("rm", instance["id"], timeout=40)
                    session.wait(lambda: terminal(root), timeout=40)
                except (AssertionError, RuntimeError, TimeoutError) as error:
                    report["cleanup_error"] = str(error)
                session.stop_daemon()

        (output / "driver.py").write_bytes(Path(__file__).read_bytes())
        port = unused_port()

        def wait(predicate, *, reports=False, timeout=60):
            def poll():
                return predicate(queue.tick(reports=reports))

            return session.wait(poll, timeout=timeout)

        def settled(value, count, revision=None):
            ready = queue.ready(value)
            return (
                value
                if len(ready) == count
                and value["workload"]["desired_replicas"] == count
                and len(value["publication"]["targets"]) == count
                and all(
                    revision is None or worker["revision"] == revision
                    for worker in ready
                )
                and all(
                    entry["replica"].get("rollout") is None
                    or entry["replica"]["rollout"]["phase"]["kind"] == "succeeded"
                    for entry in value["replicas"]
                    if entry["replica"]["state"]["kind"] == "bound"
                )
                else None
            )

        def response():
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                connection.request("GET", "/")
                reply = connection.getresponse()
                assert reply.status == 200
                return json.loads(reply.read())
            finally:
                connection.close()

        def deploy(spec, request=None):
            request = request or str(uuid.uuid4())
            # The shared writer emits ordinary scalar tables. Append the nested source table.
            flat = {**spec, "autoscale": dict(spec["autoscale"])}
            source = flat["autoscale"].pop("source")
            path = write_definition(root, flat)
            with path.open("a") as file:
                file.write("\n[autoscale.source]\n")
                file.writelines(
                    f"{key} = {json.dumps(value)}\n" for key, value in source.items()
                )
            value = session.json("deploy", path, "--request-id", request, "--detach")
            return request, value

        def remove_service():
            value = queue.inspect()
            target = value["workload"]["id"]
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
            session.wait(lambda: terminal(root), timeout=60)
            return value

        session.start()

        def converted(name):
            session.import_image(APP, name)
            preparation = session.json("image", "inspect", name)["preparation"]
            return preparation["state"]["image"]["id"]

        first_conversion = converted("reproducible")
        session.command("--json", "image", "prune", "--all", timeout=120)
        pruned = not (
            root / "images" / first_conversion.removeprefix("sha256:")
        ).exists()
        second_conversion = converted("reproducible-again")
        report["conversions"] = [first_conversion, second_conversion]
        report.check(
            "converting an archive again after pruning its disk gives the same prepared image",
            pruned and first_conversion == second_conversion,
        )
        import_python(session, args.python_layout)
        project = root / "project"
        project.mkdir()
        (project / "server.py").write_text(SERVER)
        (project / "task.py").write_text(TASK)
        (project / "version").write_text("v1")
        source = lab.start_source()
        report["source_machine_id"] = (
            lab.exec(
                source,
                "/bin/sh",
                "-c",
                "if [ -f /etc/machine-id ]; then cat /etc/machine-id; fi",
            ).strip()
            or None
        )
        lab.install(source, project, args.wheel)
        for version in ("v1", "v2"):
            if version == "v2":
                lab.exec(source, "/bin/sh", "-c", "echo v2 > /work/project/version")
            images.append(commit(session, source["id"], f"python-{version}"))
        lab.remove(source)
        session.wait(lambda: terminal(root), timeout=40)
        prepared = [image["state"]["image"]["id"] for image in images]
        disks = {image: digest(image_disk(root, image)) for image in prepared}
        report["image_disks"] = disks
        report.check(
            "two committed Python images survive source removal before serving"
        )
        spec = definition(port)
        accepted, initial = deploy(spec)
        revision = initial["workload"]["revision"]
        first = wait(lambda value: settled(value, 1, revision))
        report["initial"] = first
        report.check(
            "the service becomes ready through its stable publication with fresh runtime settings",
            first["source"]["state"]["resolved"]["image"] == prepared[0]
            and response()["version"] == "v1",
        )
        lab.request(
            "POST",
            "/v1/workloads",
            {
                "request_id": accepted,
                "spec": {**spec, "name": "conflicting-replay"},
            },
            expected=409,
        )
        report.check(
            "conflicting deployment request reuse is rejected without another workload",
            len(lab.request("GET", "/v1/workloads")) == 1,
        )
        queue.register()
        queue.enqueue(4)
        scaled = wait(
            lambda value: (
                value
                if len(queue.active) == 2 and len(queue.ready(value)) == 2
                else None
            ),
            reports=True,
        )
        report["scaled"] = scaled
        identities = []
        for worker in queue.ready(scaled):
            instance = session.inspect(worker["instance"])
            identities.append(lab.exec(instance, "/bin/cat", "/etc/machine-id").strip())
        report.check(
            "scale-out creates independent workers from the pinned image",
            len(set(identities)) == 2 and report["source_machine_id"] not in identities,
        )
        for instance in list(queue.active):
            queue.release(instance)
        wait(lambda value: not queue.pending and len(queue.active) == 2, reports=True)
        for instance, task in list(queue.active.items()):
            # Each worker's earlier result remains private on its own disk.
            owned = session.inspect(instance)
            listing = lab.exec(owned, "/bin/sh", "-c", "cat /work/result-*.json")
            results.append(json.loads(listing))
            assert task["id"] not in listing
        for _ in range(8):
            value = queue.tick()
            assert value["workload"]["desired_replicas"] == 2
            time.sleep(0.2)
        report.check(
            "an empty queue with active work preserves both busy workers",
            not queue.pending,
        )
        idle = next(iter(queue.active))
        idle_task = queue.active[idle]["id"]
        queue.release(idle)
        retirement = wait(
            lambda value: queue.retirement(value, "quiescing"), reports=True
        )
        report["retirement"] = retirement
        report.check(
            "automatic retirement quiesces the idle worker while its sibling remains busy",
            retirement["target"]["instance"] == idle,
        )
        results.append(
            json.loads(
                lab.exec(
                    session.inspect(idle), "/bin/cat", f"/work/result-{idle_task}.json"
                )
            )
        )
        before = queue.inspect()["source"]
        session.crash_daemon()
        session.start()
        recovered = queue.inspect()
        report.check(
            "daemon restart retains the pinned revision and pending retirement identity",
            recovered["autoscale"]["queue"]["retirement"]["id"] == retirement["id"]
            and recovered["source"] == before,
        )
        queue.tick()
        queue.acknowledge(retirement, "acknowledge_idle")
        wait(lambda value: queue.retirement(value, "completed"), reports=True)
        wait(lambda value: settled(value, 1, revision), reports=True)
        queue.acknowledge(retirement, "acknowledge_idle", expected=FAILURE)
        busy = next(iter(queue.active))
        report.check(
            "only the acknowledged worker retires and stale acknowledgement is rejected",
            busy != idle and queue.task_state(queue.active[busy])["kind"] == "running",
        )
        final_task = queue.active[busy]["id"]
        queue.release(busy)
        wait(lambda value: len(queue.completed) == 4, reports=True)
        results.append(
            json.loads(
                lab.exec(
                    session.inspect(busy), "/bin/cat", f"/work/result-{final_task}.json"
                )
            )
        )
        report.check(
            "all four prepared Python tasks return results from independent private disks",
            len({result["task"] for result in results}) == 4
            and sorted(result["count"] for result in results) == [1, 1, 2, 2],
        )
        before_restart = response()
        previous_attempt = session.inspect(busy)["attempt"]
        session.command("stop", busy, timeout=40)
        session.command("start", busy, timeout=60)
        wait(lambda value: settled(value, 1, revision))
        after_restart = session.wait(response)
        report["retained_restart"] = {"before": before_restart, "after": after_restart}
        queue.submit(
            {**queue.last_report, "sequence": queue.sequence + 1}, expected=FAILURE
        )
        report.check(
            "ordinary service restart retains its disk and machine identity with a fresh boot",
            session.inspect(busy)["attempt"] != previous_attempt
            and before_restart["machine_id"] == after_restart["machine_id"]
            and before_restart["boot_id"] != after_restart["boot_id"]
            and lab.exec(
                session.inspect(busy), "/bin/cat", "/work/task-counter"
            ).strip()
            == "2",
        )
        report.check(
            "queue reports from the previous worker attempt are rejected after retained restart"
        )
        _, replay = deploy(spec, accepted)
        report.check(
            "accepted deployment replay retains its workload and source",
            replay["workload"]["id"] == initial["workload"]["id"]
            and replay["source"]["revision"] == first["source"]["revision"],
        )
        session.command("--json", "scale", "workers", "--replicas", "2", timeout=90)
        wait(lambda value: settled(value, 2, revision))
        report.check(
            "manual scale pauses automatic decisions",
            queue.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("--json", "image", "prune", timeout=120)
        report.check(
            "a manually scaled service keeps serving its pinned image through cache pruning",
            response()["version"] == "v1",
        )
        spec_v2 = definition(port, "python-v2")
        _, updating = deploy(spec_v2)
        second_revision = updating["workload"]["revision"]
        second = wait(lambda value: settled(value, 2, second_revision), timeout=120)
        report["updated"] = second
        report.check(
            "an update to another committed image preserves the publication",
            response()["version"] == "v2"
            and second["source"]["state"]["resolved"]["image"] == prepared[1],
        )
        session.command(
            "--json", "workload", "rollback", "workers", revision, timeout=120
        )
        restored = wait(lambda value: settled(value, 2, revision), timeout=120)
        report["rollback"] = restored
        report.check(
            "rollback selects the historical image and preserves the desired replica count",
            response()["version"] == "v1" and restored["source"] == first["source"],
        )
        deploy(definition(port, "python-v2", fail_ready=True))

        # Updates go in batches, so the first failed replacement stops the
        # rollout; another update must wait until no replacement is mid-way.
        def stopped(value):
            phases = [
                (entry["replica"].get("rollout") or {}).get("phase", {}).get("kind")
                for entry in value["replicas"]
            ]
            settled = all(phase in (None, "failed", "succeeded") for phase in phases)
            return value if "failed" in phases and settled else None

        failed = wait(stopped)
        report["failed_readiness"] = failed
        report.check(
            "failed readiness leaves the prior revision serving",
            response()["version"] == "v1",
        )
        history = session.json("workload", "revisions", "workers")
        report["history"] = history
        report.check(
            "revision history pins each revision's prepared image",
            any(
                entry["id"] == revision
                and entry["source"]["state"]["resolved"]["image"] == prepared[0]
                for entry in history
            ),
        )
        base_spec = definition(port, PYTHON_BASE)
        base_spec["argv"] = [
            "/usr/local/bin/python3",
            "-c",
            "import http.server,pathlib; pathlib.Path('/tmp/ready').touch(); "
            "http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()",
        ]
        _, base_update = deploy(base_spec)
        base_revision = base_update["workload"]["revision"]
        wait(lambda value: settled(value, 2, base_revision), timeout=120)
        _, committed_update = deploy(spec_v2)
        wait(
            lambda value: settled(value, 2, committed_update["workload"]["revision"]),
            timeout=120,
        )
        report.check(
            "service updates switch between a committed image and its base image",
            response()["version"] == "v2",
        )
        report.check(
            "replica work and updates leave both committed images' disks unchanged",
            all(digest(image_disk(root, image)) == disks[image] for image in prepared),
        )
        report["cache_usage"] = session.json("image", "usage")
        remove_service()
        report.succeed()
        print(output, flush=True)


if __name__ == "__main__":
    main()
