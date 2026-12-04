#!/usr/bin/env python3
"""Run prepared Python services through local queue scaling, updates, and rollback."""

import http.client
import json
import shutil
import time
import uuid
from pathlib import Path

import scratch
from acceptance_arguments import PYTHON, suite_parser
from acceptance_http import unused_port
from acceptance_process import terminal, terminate_owned
from acceptance_report import Report
from cli_session import CliSession
from guest_images import digest
from host_prerequisites import block, prerequisites
from node_observer import NodeObserver
from prepared_queue import SERVER, TASK, PreparedQueue, definition
from template_fixture import WHEEL_SHA256, Fixture, ResourceLimits, write_definition

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "wheel", "diagnostic-unjailed", prepared=PYTHON
    )
    parser.add_argument("--image", default="docker.io/library/python:3.13-alpine")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    assert digest(args.wheel) == WHEEL_SHA256
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="ts", default_dir="/var/tmp"))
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
    checks, templates, results = [], [], []
    report = Report(
        output,
        capsid=session.capsid,
        root=str(root),
        checks=checks,
        templates=templates,
        task_results=results,
        assets_sha256=digest(args.assets),
        dependency_sha256=digest(args.wheel),
        native_mode="diagnostic-unjailed" if args.diagnostic_unjailed else "jailed",
        helper_sha256={
            name: digest(REPO / "scripts" / name)
            for name in (
                "template_fixture.py",
                "prepared_queue.py",
                "cli_session.py",
                "node_observer.py",
            )
        },
    )
    (output / "driver.py").write_bytes(Path(__file__).read_bytes())
    port = unused_port()

    def check(name, condition=True):
        assert condition, name
        report.checked(name)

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
                revision is None or worker["revision"] == revision for worker in ready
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

    try:
        session.start()
        if args.prepared:
            selection = ["--prepared", args.prepared.resolve()]
        else:
            session.command("--json", "pull", args.image, timeout=300)
            session.wait(lambda: terminal(root, ["preparations"]), timeout=30)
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
            timeout=180,
        )
        source = lab.running("source")
        report["source_machine_id"] = (
            lab.exec(
                source,
                "/bin/sh",
                "-c",
                "if [ -f /etc/machine-id ]; then cat /etc/machine-id; fi",
            ).strip()
            or None
        )
        lab.exec(source, "/bin/mkdir", "-p", "/work")
        project = root / "project"
        project.mkdir()
        (project / "server.py").write_text(SERVER)
        (project / "task.py").write_text(TASK)
        (project / "version").write_text("v1")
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
        for version in ("v1", "v2"):
            if version == "v2":
                session.command("start", source["id"], timeout=60)
                source = lab.running(source["id"])
                lab.exec(source, "/bin/sh", "-c", "echo v2 > /work/project/version")
            session.command("stop", source["id"], timeout=40)
            template = session.json(
                "template",
                "create",
                f"python-{version}",
                "--from",
                source["id"],
                timeout=180,
            )
            templates.append(template)
        session.command("rm", source["id"], timeout=60)
        session.wait(lambda: terminal(root), timeout=40)
        sealed = {
            t["id"]: digest(root / "templates" / t["id"] / "private.ext4")
            for t in templates
        }
        report["sealed_disks"] = sealed
        check("two prepared Python templates survive source removal before serving")
        spec = definition(port)
        accepted, initial = deploy(spec)
        revision = initial["workload"]["revision"]
        first = wait(lambda value: settled(value, 1, revision))
        report["initial"] = first
        check(
            "template service becomes ready through its stable publication with fresh runtime settings",
            first["source"]["state"]["template"] == templates[0]["id"]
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
        check(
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
        check(
            "scale-out creates independent workers from the pinned template",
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
        check(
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
        check(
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
        session.crash_daemon()
        session.start()
        recovered = queue.inspect()
        check(
            "daemon restart retains the pinned revision and pending retirement identity",
            recovered["autoscale"]["queue"]["retirement"]["id"] == retirement["id"]
            and recovered["source"] == initial["source"],
        )
        queue.tick()
        queue.acknowledge(retirement, "acknowledge_idle")
        wait(lambda value: queue.retirement(value, "completed"), reports=True)
        wait(lambda value: settled(value, 1, revision), reports=True)
        queue.acknowledge(retirement, "acknowledge_idle", expected=1)
        busy = next(iter(queue.active))
        check(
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
        check(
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
        queue.submit({**queue.last_report, "sequence": queue.sequence + 1}, expected=1)
        check(
            "ordinary service restart retains its disk and machine identity with a fresh boot",
            session.inspect(busy)["attempt"] != previous_attempt
            and before_restart["machine_id"] == after_restart["machine_id"]
            and before_restart["boot_id"] != after_restart["boot_id"]
            and lab.exec(
                session.inspect(busy), "/bin/cat", "/work/task-counter"
            ).strip()
            == "2",
        )
        check(
            "queue reports from the previous worker attempt are rejected after retained restart"
        )
        session.command("--json", "template", "rm", templates[0]["id"])
        lab.request(
            "POST",
            "/v1/workloads",
            {"request_id": str(uuid.uuid4()), "spec": {**spec, "name": "rejected"}},
            expected=(400, 409),
        )
        _, replay = deploy(spec, accepted)
        check(
            "deletion intent blocks new consumers while accepted deployment replay retains its source",
            replay["workload"]["id"] == initial["workload"]["id"]
            and replay["source"] == initial["source"],
        )
        session.command("--json", "scale", "workers", "--replicas", "2", timeout=90)
        wait(lambda value: settled(value, 2, revision))
        check(
            "manual scale pauses automatic decisions",
            queue.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("--json", "image", "prune", "--all", timeout=120)
        check(
            "accepted service scales from a deleting template and retains dependencies through pruning"
        )
        spec_v2 = definition(port, "python-v2")
        _, updating = deploy(spec_v2)
        second_revision = updating["workload"]["revision"]
        second = wait(lambda value: settled(value, 2, second_revision), timeout=120)
        report["updated"] = second
        owners = lab.template(templates[0]["id"])
        report["rollback_source_owners"] = owners
        check(
            "template update preserves publications and retains the historical rollback source",
            response()["version"] == "v2"
            and any(
                owner["revision"] == revision for owner in owners["revision_consumers"]
            ),
        )
        session.command(
            "--json", "workload", "rollback", "workers", revision, timeout=120
        )
        restored = wait(lambda value: settled(value, 2, revision), timeout=120)
        report["rollback"] = restored
        check(
            "rollback selects the historical template and preserves the desired replica count",
            response()["version"] == "v1" and restored["source"] == initial["source"],
        )
        deploy(definition(port, "python-v2", fail_ready=True))
        # Another update must wait until both replica replacements finish aborting.
        failed = wait(
            lambda value: (
                value
                if all(
                    (entry["replica"].get("rollout") or {}).get("phase", {}).get("kind")
                    == "failed"
                    for entry in value["replicas"]
                )
                else None
            )
        )
        report["failed_readiness"] = failed
        check(
            "failed readiness leaves the prior revision serving",
            response()["version"] == "v1",
        )
        history = session.json("workload", "revisions", "workers")
        report["history"] = history
        check(
            "revision history exposes immutable filesystem template pins",
            any(
                entry["id"] == revision
                and entry["source"]["state"]["template"] == templates[0]["id"]
                for entry in history
            ),
        )
        if not args.prepared:
            image_spec = definition(port)
            image_spec.pop("template")
            image_spec["image"] = args.image
            image_spec["pull_policy"] = "never"
            image_spec["argv"] = [
                "/usr/local/bin/python3",
                "-c",
                "import http.server,pathlib; pathlib.Path('/tmp/ready').touch(); "
                "http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()",
            ]
            _, image_update = deploy(image_spec)
            image_revision = image_update["workload"]["revision"]
            wait(lambda value: settled(value, 2, image_revision), timeout=120)
            _, template_update = deploy(spec_v2)
            wait(
                lambda value: settled(
                    value, 2, template_update["workload"]["revision"]
                ),
                timeout=120,
            )
            check(
                "service updates can switch between saved templates and ordinary images",
                response()["version"] == "v2",
            )
        for template in templates:
            assert (
                digest(root / "templates" / template["id"] / "private.ext4")
                == sealed[template["id"]]
            )
        check("replica work and updates leave both sealed template disks unchanged")
        report["cache_usage"] = session.json("image", "usage")
        remove_service()
        session.wait(
            lambda: lab.template(templates[0]["id"])["state"]["kind"] == "deleted",
            timeout=40,
        )
        session.command(
            "run",
            "-d",
            "--name",
            "reuse-source",
            "--template",
            templates[1]["id"],
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--egress",
            "none",
            "--",
            "/bin/sh",
            "-c",
            "while :; do sleep 1; done",
            timeout=90,
        )
        reuse_source = lab.running("reuse-source")
        session.command("stop", reuse_source["id"], timeout=40)
        replacement = session.json(
            "template",
            "create",
            "python-v1",
            "--from",
            reuse_source["id"],
            timeout=180,
        )
        session.command("rm", reuse_source["id"], timeout=60)
        _, replacement_service = deploy(spec)
        wait(
            lambda value: settled(value, 1, replacement_service["workload"]["revision"])
        )
        _, old_receipt = deploy(spec, accepted)
        report["name_reuse"] = {
            "template": replacement,
            "service": replacement_service,
            "original_receipt": old_receipt,
        }
        check(
            "template and service name reuse preserve the original accepted deployment target",
            replacement["id"] != templates[0]["id"]
            and replacement_service["source"]["state"]["template"] == replacement["id"]
            and old_receipt["workload"]["id"] == initial["workload"]["id"]
            and old_receipt["submission"]["revision"] == revision
            and response()["version"] == "v2",
        )
        remove_service()
        session.command("--json", "template", "rm", replacement["id"])
        session.wait(
            lambda: lab.template(replacement["id"])["state"]["kind"] == "deleted",
            timeout=40,
        )
        session.command("--json", "template", "rm", templates[1]["id"])
        session.wait(
            lambda: lab.template(templates[1]["id"])["state"]["kind"] == "deleted",
            timeout=40,
        )
        check(
            "workload removal and confirmed replica cleanup release retained template revisions"
        )
        report.succeed()
    finally:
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
        if forced or remaining or not limits.valid():
            report.fail()
        report.save()
        print(output, flush=True)
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
