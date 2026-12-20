#!/usr/bin/env python3
"""Exercise durable node drain, service migration, and retained data with real VMs."""

import http.client
import json
import os
import shutil
import uuid

from acceptance_arguments import suite_parser
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from acceptance_suite import suite
from cli_session import EXIT_CODES, FAILURE, CliSession
from cluster_fixture import Cluster
from committed_image import commit
from service_programs import SERVER


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(
        args,
        "capsid-drain-",
        actual_separate_machine=False,
        scope="one Linux kernel; two actual worker agents, mTLS ingress and Firecracker; confined",
    ) as report:
        root, output = report.root, report.directory
        shutil.copyfile(__file__, output / "driver.py")
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.assets.resolve(),
            worker=False,
        )
        report["guest_assets"] = json.loads(session.guest_assets.read_bytes())
        cluster = Cluster(report, session, 2, shared=True)
        streams = []

        @report.defer
        def close_streams():
            for stream in streams:
                stream.close()

        def workload(name="web"):
            return session.json("workload", "inspect", name)

        def status(node=None):
            return session.json("cluster", "drain-status", node or nodes[0])

        def serving_on(node, name="web"):
            current = workload(name)
            instance = current["instance"]
            return (
                current
                if instance
                and instance["worker"] == node
                and instance["observed"]["kind"] == "running"
                else None
            )

        def shell(name, command):
            return session.command(
                "exec", name, "--", "/bin/busybox", "sh", "-c", command
            )

        # Says that the guest still runs, rather than booted again.
        def boot(name):
            return shell(name, "/bin/busybox cat /proc/sys/kernel/random/boot_id")

        def definition(name, kind="service", port=None, host=None, volume=None):
            path = root / f"{name}.toml"
            command = ["-c", SERVER] if port else ["-c", "exec /bin/busybox sleep 3600"]
            publication = (
                f'published_ports = ["127.0.0.1:{port}:8080"]\n' if port else ""
            )
            path.write_text(
                f'name = "{name}"\nkind = "{kind}"\nimage = "base"\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\nargv = {json.dumps(command)}\n{publication}[environment]\nVALUE = "drain"\n[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n[placement.labels]\npool = "compute"\n'
                + (f'host = "{host}"\n' if host else "")
                + (
                    "[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 10000\n"
                    if kind == "service"
                    else ""
                )
                + (
                    f'strategy = "stop_before_start"\n[[mounts]]\nvolume = "{volume}"\ntarget = "/data"\n'
                    if volume
                    else ""
                )
            )
            return path

        def direct(name, expected=0, mount=False, label=False):
            return session.execute(
                "run",
                "-d",
                # One pinned to a worker would stay there in a drain.
                *(
                    ["--label", "pool=compute"]
                    if mount or label
                    else ["--node", nodes[0]]
                ),
                "--name",
                name,
                "--memory-mib",
                "128",
                "--writable-mib",
                "32",
                *(["--mount", "volume=data,target=/data"] if mount else []),
                "--entrypoint",
                "/bin/busybox",
                "base",
                "--",
                "sleep",
                "3600",
                expected=expected,
            )

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        nodes = [cluster.join(index) for index in range(2)]
        cluster.start(0, ["pool=compute", "host=source"])
        session.command(
            "image",
            "import",
            args.layout.resolve(),
            "--name",
            "base",
        )
        volume = session.json(
            "volume",
            "create",
            "data",
            "--node",
            nodes[0],
            "--size",
            "32MiB",
        )
        direct("held", mount=True)
        held = session.json("inspect", "held")
        shell("held", "echo retained-data > /data/marker; /bin/busybox sync")
        held_boot = boot("held")
        port = unused_port()
        session.command("deploy", definition("web", port=port))
        original = session.wait(lambda: serving_on(nodes[0]), timeout=90)
        session.wait(lambda: fetch(port) == b"drain\n", timeout=90)
        publisher_path = (
            state / "publishers" / original["workload"]["id"] / "status.json"
        )
        publisher = json.loads(publisher_path.read_bytes())["process"]
        original_status = (
            cluster.workers[0].root
            / "attempts"
            / original["instance"]["attempt"]
            / "status.json"
        )
        original_vmm = json.loads(original_status.read_bytes())["runtime"]["process"]
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        assert response.status == 200 and response.read(5) == b"tick\n"
        streams.extend([response, connection])

        request = str(uuid.uuid4())
        drain = (
            "cluster",
            "drain",
            nodes[0],
            "--request-id",
            request,
            "--timeout",
            "300s",
            "-d",
        )
        initial = session.json(*drain)
        assert initial["phase"] == "blocked"
        kinds = {blocker["kind"] for blocker in initial["blockers"]}
        assert "volume" in kinds and kinds & {"direct_instance", "moving"}, kinds
        candidate = session.wait(
            lambda: workload()["replicas"][0]["replica"].get("rollout"), timeout=90
        )
        assert candidate["migration"]["request_id"] == request
        assert session.json(*drain)["policy"] == initial["policy"]
        assert "draining" in direct("refused", expected=FAILURE).stderr
        refused = session.execute(
            "volume",
            "create",
            "refused",
            "--node",
            nodes[0],
            "--size",
            "32MiB",
            expected=FAILURE,
        )
        assert "draining" in refused.stderr
        session.command("deploy", definition("waiting"), "-d")
        session.wait(
            lambda: workload("waiting")["replicas"][0]["replica"].get("blocked"),
            timeout=90,
        )
        assert workload("waiting")["instance"] is None
        report.check(
            "drain_disables_explicit_and_scheduled_admission_and_exposes_retained_volume_and_instance"
        )

        session.crash_daemon()
        session.start()
        assert status()["policy"] == initial["policy"]
        assert (
            workload()["replicas"][0]["replica"]["rollout"]["selection"]
            == candidate["selection"]
        )
        assert response.read(5) == b"tick\n"
        assert json.loads(publisher_path.read_bytes())["process"] == publisher
        # With no other worker online the sandbox that mounts the volume has
        # nowhere to go, so it keeps running.
        assert session.json("inspect", "held")["attempt"] == held["attempt"]
        report.check(
            "controller_loss_preserves_drain_receipt_candidate_identity_publisher_and_captured_stream"
        )

        # The target worker has two CPUs: one for the service, one for the
        # sandbox that moves with its volume.
        session.command("workload", "rm", "waiting")
        cluster.start(1, ["pool=compute", "host=target"])
        moved = session.wait(lambda: serving_on(nodes[1]), timeout=90)
        assert moved["revision"]["id"] == original["revision"]["id"]
        assert moved["workload"]["generation"] == original["workload"]["generation"]
        assert moved["instance"]["id"] != original["instance"]["id"]
        assert response.read(5) == b"tick\n" and process(original_vmm)
        response.close()
        connection.close()
        streams.clear()
        session.wait(
            lambda: (
                workload()["replicas"][0]["replica"]["rollout"]["phase"]["kind"]
                == "succeeded"
            ),
            timeout=90,
        )
        session.wait(lambda: fetch(port) == b"drain\n", timeout=90)
        assert json.loads(publisher_path.read_bytes())["process"] == publisher
        assert (
            session.json("inspect", original["instance"]["id"])["observed"]["kind"]
            == "removed"
        )
        assert not process(original_vmm)

        # The drain puts the sandbox to sleep, copies its volume, and wakes it
        # on the other worker.
        def held_moved():
            current = session.json("inspect", "held")
            return (
                current
                if current["worker"] == nodes[1]
                and current["observed"]["kind"] == "running"
                else None
            )

        moved_held = session.wait(held_moved, timeout=400)
        assert moved_held["id"] == held["id"]
        assert boot("held") == held_boot
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        moved_volume = session.json("volume", "inspect", "data")["volume"]
        assert moved_volume["worker"] == nodes[1]
        assert moved_volume["id"] != volume["id"]
        assert moved_held["spec"]["mounts"][0]["volume"] == moved_volume["id"]
        # The move is over once its memory has arrived.
        session.wait(
            lambda: (
                any(
                    entry["instance"] == held["id"]
                    and entry["state"]["kind"] == "moved"
                    for entry in session.json("moves")
                )
                or None
            ),
            timeout=90,
        )
        session.wait(lambda: status()["phase"] == "drained", timeout=120)
        report.check(
            "drain_moves_the_service_and_the_sandbox_with_its_volume_and_keeps_listener_stream_and_data"
        )

        resume = str(uuid.uuid4())
        session.command("cluster", "resume", nodes[0], "--request-id", resume)
        replay = session.execute("--json", *drain, expected=EXIT_CODES["conflict"])
        assert json.loads(replay.stdout)["phase"] == "enabled"
        assert status()["phase"] == "enabled"
        session.command("deploy", definition("job", kind="job", host="source"), "-d")
        session.wait(lambda: serving_on(nodes[0], "job"), timeout=90)
        job = workload("job")["instance"]
        session.command("--json", "cluster", "drain", nodes[0], "--timeout", "1s", "-d")
        session.wait(lambda: status()["phase"] == "deadline_exceeded", timeout=90)
        assert any(b["kind"] == "job" for b in status()["blockers"])
        assert workload("job")["instance"]["attempt"] == job["attempt"]
        assert workload("job")["instance"]["observed"]["kind"] == "running"
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        report.check(
            "old_drain_replay_cannot_undo_resume_and_deadline_expiry_never_discards_jobs_or_volume_data"
        )

        session.command("workload", "rm", "job")
        session.wait(lambda: status()["phase"] == "drained", timeout=120)
        listed = session.json("cluster", "nodes")
        assert next(node for node in listed if node["id"] == nodes[0])["draining"]
        assert "draining" in direct("still-refused", expected=FAILURE).stderr
        session.command("cluster", "resume", nodes[0])
        direct("resumed")
        session.command("stop", "resumed")
        session.command("rm", "resumed")
        report.check(
            "drained_requires_worker_removal_proof_and_only_explicit_resume_reenables_admission"
        )

        # An explicit move takes the sandbox and its volume back, and then
        # the detached volume moves on its own.
        session.command("move", "held", "--node", nodes[0], timeout=700)
        returned = session.json("inspect", "held")
        assert returned["worker"] == nodes[0]
        assert returned["id"] == held["id"] and boot("held") == held_boot
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        back = session.json("volume", "inspect", "data")["volume"]
        assert back["worker"] == nodes[0]
        assert back["id"] not in (volume["id"], moved_volume["id"])
        session.command("stop", "held")
        session.command("rm", "held")
        detached = session.json(
            "volume", "move", "data", "--node", nodes[1], timeout=300
        )
        assert detached["worker"] == nodes[1]
        session.command("volume", "rm", "data")
        session.command("workload", "rm", "web")
        report.check(
            "capsid_move_takes_a_sandbox_and_its_volume_back_and_moves_a_detached_volume"
        )

        # The replica of a service with a volume moves as a sandbox does, and
        # the service keeps its revision and its replica. A sandbox that sleeps
        # beside it moves asleep.
        session.command(
            "volume", "create", "state", "--node", nodes[0], "--size", "32MiB"
        )
        session.command("deploy", definition("stateful", volume="state"))
        first = session.wait(lambda: serving_on(nodes[0], "stateful"), timeout=90)
        shell(
            first["instance"]["id"],
            "echo service-data > /data/marker; /bin/busybox sync",
        )
        service_boot = boot(first["instance"]["id"])
        direct("napper", label=True)
        shell("napper", "echo private-data > /private")
        napper_boot = boot("napper")
        session.command("sleep", "napper", timeout=120)
        if session.json("inspect", "napper")["worker"] != nodes[0]:
            session.command("move", "napper", "--node", nodes[0], timeout=700)
        napper = session.json("inspect", "napper")
        assert napper["worker"] == nodes[0] and napper["sleep"], napper
        session.command(
            "--json", "cluster", "drain", nodes[0], "--timeout", "300s", "-d"
        )
        second = session.wait(lambda: serving_on(nodes[1], "stateful"), timeout=400)
        assert second["revision"]["id"] == first["revision"]["id"]
        assert second["instance"]["id"] == first["instance"]["id"]
        assert boot(second["instance"]["id"]) == service_boot
        assert "service-data" in shell(
            second["instance"]["id"], "/bin/busybox cat /data/marker"
        )
        assert (
            session.json("volume", "inspect", "state")["volume"]["worker"] == nodes[1]
        )
        session.wait(lambda: status()["phase"] == "drained", timeout=120)
        session.command("cluster", "resume", nodes[0])
        asleep = session.json("inspect", "napper")
        assert asleep["worker"] == nodes[1]
        assert asleep["sleep"] == napper["sleep"]
        assert asleep["attempt"] == napper["attempt"]
        assert "private-data" in shell("napper", "/bin/busybox cat /private")
        assert boot("napper") == napper_boot
        assert session.json("inspect", "napper")["id"] == napper["id"]
        session.command("stop", "napper", timeout=120)
        session.command("rm", "napper", timeout=120)
        report.check("a_drain_moves_a_sleeping_sandbox_without_waking_it")
        session.command("workload", "move", "stateful", "--node", nodes[0], timeout=700)
        third = session.wait(lambda: serving_on(nodes[0], "stateful"), timeout=120)
        assert "service-data" in shell(
            third["instance"]["id"], "/bin/busybox cat /data/marker"
        )
        assert boot(third["instance"]["id"]) == service_boot
        session.command("workload", "rm", "stateful")
        session.command("volume", "rm", "state")
        report.check(
            "drain_and_workload_move_take_a_service_with_its_volume_and_memory"
        )

        # A drain moves a durable sandbox with its volume, and the next request
        # reaches it there.
        # A class has no entrypoint of its own, so it runs an image committed
        # from a sandbox whose command is busybox rather than the base's echo.
        direct("source")
        commit(session, "source", "busybox")
        session.command("stop", "source", timeout=120)
        session.command("rm", "source", timeout=120)
        rooms = root / "rooms.toml"
        rooms.write_text(
            'name = "rooms"\nimage = "busybox"\nport = 8080\nidle_ms = 600000\n'
            'egress = "none"\n'
            'argv = ["/bin/busybox", "sleep", "3600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            '[volume]\nsize_mib = 32\npath = "/data"\n'
        )
        session.json("durable", "class", "create", rooms)
        before = session.json("durable", "activate", "rooms/r1", timeout=300)
        source = before["instance"]["worker"]
        target = next(node for node in nodes if node != source)
        sandbox = before["durable"]["instance_name"]
        shell(sandbox, "echo durable-data > /data/marker; /bin/busybox sync")
        sandbox_boot = boot(sandbox)
        session.command("--json", "cluster", "drain", source, "--timeout", "300s", "-d")

        def followed():
            current = session.json("durable", "inspect", "rooms/r1")
            instance = current.get("instance")
            return (
                current
                if instance
                and instance["worker"] == target
                and instance["observed"]["kind"] == "running"
                and current["durable"]["state"] == "running"
                and current["durable"]["volume"] != before["durable"]["volume"]
                else None
            )

        after = session.wait(followed, timeout=400)
        assert after["instance"]["id"] == before["instance"]["id"]
        assert after["durable"]["generation"] == before["durable"]["generation"]
        assert boot(sandbox) == sandbox_boot
        assert "durable-data" in shell(sandbox, "/bin/busybox cat /data/marker")
        again = session.json("durable", "activate", "rooms/r1", timeout=300)
        assert again["instance"]["id"] == after["instance"]["id"], again
        session.wait(lambda: status(source)["phase"] == "drained", timeout=120)
        session.command("cluster", "resume", source)
        session.json("durable", "rm", "rooms/r1")
        session.wait(lambda: session.json("durable", "ls", "rooms") == [], timeout=180)
        session.json("durable", "class", "rm", "rooms")
        report.check(
            "drain_moves_a_durable_sandbox_with_its_volume_and_keeps_its_generation"
        )
        report.succeed()


if __name__ == "__main__":
    main()
