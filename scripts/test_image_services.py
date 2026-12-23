#!/usr/bin/env python3
"""Run services from committed Python images through local queue scaling, updates,
and rollback."""

import http.client
import json
import uuid

from acceptance_arguments import APP, PYTHON_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_process import terminal
from cli_session import FAILURE
from committed_image import PYTHON, PYTHON_BASE, commit, image_disk, python_suite
from guest_images import digest
from manifest import write_manifest
from prepared_queue import SERVER, TASK, PreparedQueue, definition

BASE_SERVER = """import http.server, pathlib
pathlib.Path('/tmp/ready').touch()
handler = http.server.SimpleHTTPRequestHandler
http.server.HTTPServer(('0.0.0.0', 8080), handler).serve_forever()
"""


def settled(value, count, revision=None):
    """The service, once `count` workers of `revision` serve and no update is going on."""
    ready = PreparedQueue.ready(value)
    bound = [
        entry["replica"]
        for entry in value["replicas"]
        if entry["replica"]["state"]["kind"] == "bound"
    ]
    return (
        value
        if len(ready) == count
        and value["workload"]["desired_replicas"] == count
        and len(value["publication"]["targets"]) == count
        and all(revision in (None, worker["revision"]) for worker in ready)
        and all(
            replica.get("rollout") is None
            or replica["rollout"]["phase"]["kind"] == "succeeded"
            for replica in bound
        )
        else None
    )


def reproducible(report, session, args):
    """Convert one archive twice, with its disk pruned in between."""

    def converted(name):
        session.import_image(APP, name)
        preparation = session.json("image", "inspect", name)["preparation"]
        return preparation["state"]["image"]["id"]

    first = converted("reproducible")
    session.command("image", "prune", "--all")
    pruned = not (session.root / "images" / first.removeprefix("sha256:")).exists()
    report.check(
        "converting an archive again after pruning its disk gives the same prepared image",
        pruned and first == converted("reproducible-again"),
    )
    # The prune took the base image as well.
    session.import_image(args.python_layout, PYTHON_BASE)


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "wheel", python_layout=PYTHON_LAYOUT
    ).parse_args()
    with python_suite(args) as (report, session, lab):
        root = session.root
        queue = PreparedQueue(session)
        port = unused_port()
        results = []

        def wait(predicate, *, reports=False, timeout=60):
            return queue.wait(predicate, timeout, reports=reports)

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
            path = write_manifest(root, spec)
            value = session.json("deploy", path, "--request-id", request, "--detach")
            return request, value

        def task_result(instance, task):
            path = f"/work/result-{task}.json"
            return json.loads(lab.exec(session.inspect(instance), "/bin/cat", path))

        reproducible(report, session, args)
        source = lab.python_source(
            {"server.py": SERVER, "task.py": TASK, "version": "v1"}, args.wheel
        )
        machine = lab.exec(
            source, "/bin/sh", "-c", "cat /etc/machine-id 2>/dev/null || true"
        )
        images = []
        for version in ("v1", "v2"):
            if version == "v2":
                lab.exec(source, "/bin/sh", "-c", "echo v2 > /work/project/version")
            images.append(commit(session, source["id"], f"python-{version}"))
        lab.remove(source)
        session.wait(lambda: terminal(root), timeout=40)
        prepared = [image["state"]["image"]["id"] for image in images]
        disks = {image: digest(image_disk(root, image)) for image in prepared}
        report.check(
            "two committed Python images survive source removal before serving"
        )
        spec = definition(port)
        accepted, initial = deploy(spec)
        revision = initial["workload"]["revision"]
        first = wait(lambda value: settled(value, 1, revision))
        report.check(
            "the service becomes ready through its stable publication with fresh runtime settings",
            first["source"]["state"]["resolved"]["image"] == prepared[0]
            and response()["version"] == "v1",
        )
        session.request(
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
            len(session.request("GET", "/v1/workloads")) == 1,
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
        identities = []
        for worker in queue.ready(scaled):
            instance = session.inspect(worker["instance"])
            identities.append(lab.exec(instance, "/bin/cat", "/etc/machine-id").strip())
        report.check(
            "scale-out creates independent workers from the pinned image",
            len(set(identities)) == 2 and machine.strip() not in identities,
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
        queue.hold(2, lambda value: value["workload"]["desired_replicas"] == 2)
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
        report.check(
            "automatic retirement quiesces the idle worker while its sibling remains busy",
            retirement["target"]["instance"] == idle,
        )
        results.append(task_result(idle, idle_task))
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
        results.append(task_result(busy, final_task))
        report.check(
            "all four prepared Python tasks return results from independent private disks",
            len({result["task"] for result in results}) == 4
            and sorted(result["count"] for result in results) == [1, 1, 2, 2],
        )
        before_restart = response()
        previous_attempt = session.inspect(busy)["attempt"]
        session.command("stop", busy)
        session.command("start", busy)
        wait(lambda value: settled(value, 1, revision))
        after_restart = session.wait(response)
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
        session.command("scale", "workers", "--replicas", 2)
        wait(lambda value: settled(value, 2, revision))
        report.check(
            "manual scale pauses automatic decisions",
            queue.inspect()["autoscale"]["mode"]["kind"] == "paused",
        )
        session.command("image", "prune")
        report.check(
            "a manually scaled service keeps serving its pinned image through cache pruning",
            response()["version"] == "v1",
        )
        spec_v2 = definition(port, "python-v2")
        _, updating = deploy(spec_v2)
        second_revision = updating["workload"]["revision"]
        second = wait(lambda value: settled(value, 2, second_revision), timeout=120)
        report.check(
            "an update to another committed image preserves the publication",
            response()["version"] == "v2"
            and second["source"]["state"]["resolved"]["image"] == prepared[1],
        )
        session.command("workload", "rollback", "workers", revision)
        restored = wait(lambda value: settled(value, 2, revision), timeout=120)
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
            ended = all(phase in (None, "failed", "succeeded") for phase in phases)
            return "failed" in phases and ended

        wait(stopped)
        report.check(
            "failed readiness leaves the prior revision serving",
            response()["version"] == "v1",
        )
        history = session.json("workload", "revisions", "workers")
        report.check(
            "revision history pins each revision's prepared image",
            any(
                entry["id"] == revision
                and entry["source"]["state"]["resolved"]["image"] == prepared[0]
                for entry in history
            ),
        )
        base_spec = definition(port, PYTHON_BASE)
        base_spec["argv"] = [PYTHON, "-c", BASE_SERVER]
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
        session.command("image", "usage")
        session.command("workload", "rm", "workers")
        session.wait(lambda: terminal(root), timeout=60)
        report.succeed()


if __name__ == "__main__":
    main()
