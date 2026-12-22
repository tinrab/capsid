#!/usr/bin/env python3
"""Lose a worker for good and bring its sandbox, service, and job back on another."""

import json
import subprocess

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from cluster_fixture import Cluster
from committed_image import commit


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args) as report:
        root, output = report.root, report.directory
        state = report.state()
        session = CliSession(
            args.capsid,
            state,
            output,
            args.assets,
            worker=False,
        )
        cluster = Cluster(report, session, 2, cpus=4)

        report.diagnose(
            session,
            {
                "stateful": ("workload", "inspect", "stateful"),
                "batch": ("workload", "inspect", "batch"),
                "volumes": ("volume", "ls"),
            },
        )

        def workload(name):
            return session.json("workload", "inspect", name)

        def serving_on(node, name):
            current = workload(name)
            instance = current["instance"]
            return (
                current
                if instance
                and instance["worker"] == node
                and instance["observed"]["kind"] == "running"
                else None
            )

        def shell(target, command):
            return session.command(
                "exec", target, "--", "/bin/busybox", "sh", "-c", command
            )

        def definition(name, kind, command, extra=""):
            path = root / f"{name}.toml"
            path.write_text(
                f'name = "{name}"\nkind = "{kind}"\nimage = "base"\nuser = "0:0"\negress = "none"\n'
                f'entrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(command)}]\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
                '[placement.labels]\npool = "compute"\n' + extra
            )
            return path

        session.start()
        session.initialize_cluster()
        nodes = [cluster.join(index) for index in range(2)]
        cluster.start(0, ["pool=compute"])
        session.import_image(args.layout, "base")

        # On the first worker: a sandbox and a service that each write to a
        # volume, and a job that is still running when the worker goes.
        for volume in ("data", "state"):
            session.command(
                "volume", "create", volume, "--node", nodes[0], "--size", "32MiB"
            )
        session.command(
            "run",
            "-d",
            # A sandbox pinned with --node would wait for its worker.
            "--label",
            "pool=compute",
            "--name",
            "held",
            "--restart",
            "on_failure",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "--mount",
            "volume=data,target=/data",
            "--entrypoint",
            "/bin/busybox",
            "base",
            "--",
            "sleep",
            "3600",
        )
        session.command(
            "deploy",
            definition(
                "stateful",
                "service",
                "exec /bin/busybox sleep 3600",
                '[update]\nstrategy = "stop_before_start"\nready_timeout_ms = 120000\n'
                '[[mounts]]\nvolume = "state"\ntarget = "/data"\n',
            ),
        )
        service = session.wait(lambda: serving_on(nodes[0], "stateful"), timeout=120)
        # A durable sandbox whose class keeps each key's volume on the first
        # worker.
        session.command(
            "run",
            "-d",
            "--node",
            nodes[0],
            "--name",
            "source",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "--entrypoint",
            "/bin/busybox",
            "base",
            "--",
            "sleep",
            "3600",
        )
        # A class has no entrypoint of its own, so it runs an image committed
        # from a sandbox whose command is busybox rather than the base's echo.
        commit(session, "source", "busybox")
        session.command("stop", "source", timeout=120)
        session.command("rm", "source", timeout=120)
        rooms = root / "rooms.toml"
        rooms.write_text(
            'name = "rooms"\nimage = "busybox"\nport = 8080\nidle_ms = 600000\n'
            'egress = "none"\nargv = ["/bin/busybox", "sleep", "3600"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            '[placement.labels]\npool = "compute"\n'
            '[volume]\nsize_mib = 32\npath = "/data"\n'
        )
        session.json("durable", "class", "create", rooms)
        durable = session.json("durable", "activate", "rooms/r1", timeout=300)
        sandbox = durable["durable"]["instance_name"]
        shell(sandbox, "echo durable > /data/marker; /bin/busybox sync")
        session.json("volume", "backup", "create", sandbox, timeout=300)
        shell("held", "echo before > /data/marker; /bin/busybox sync")
        shell(
            service["instance"]["id"], "echo service > /data/marker; /bin/busybox sync"
        )
        backups = {
            volume: session.json("volume", "backup", "create", volume, timeout=300)
            for volume in ("data", "state")
        }
        # Data written after the newest backup does not come back.
        shell("held", "echo after > /data/later; /bin/busybox sync")
        session.command(
            "deploy",
            definition(
                "batch",
                "job",
                "/bin/busybox sleep 20; echo finished",
                '[job]\nretry = "on_failure"\nmax_attempts = 3\nbackoff_ms = 100\n',
            ),
            "-d",
        )
        session.wait(lambda: serving_on(nodes[0], "batch"), timeout=120)
        cluster.start(1, ["pool=compute"])
        report.check(
            "first worker runs a sandbox and service with backed up volumes and a job"
        )

        originals = {
            name: session.json("volume", "inspect", name)["volume"]["id"]
            for name in ("data", "state")
        }
        cluster.kill(0)
        lost = session.json("cluster", "forget", nodes[0], "--yes")
        assert lost["node"] == nodes[0]
        expected = [*originals.values(), durable["durable"]["volume"]]
        assert sorted(lost["volumes"]) == sorted(expected), lost
        assert lost == session.json(
            "cluster", "forget", nodes[0], "--yes", "--request-id", lost["request_id"]
        )
        listed = session.json("cluster", "nodes")
        assert next(node for node in listed if node["id"] == nodes[0])["lost"]
        report.check(
            "forget records the worker as lost with its executions and volumes"
        )

        def held_back():
            current = session.json("inspect", "held")
            return (
                current
                if current["worker"] == nodes[1]
                and current["observed"]["kind"] == "running"
                else None
            )

        held = session.wait(held_back, timeout=400)
        assert "before" in shell("held", "/bin/busybox cat /data/marker")
        assert "missing" in shell(
            "held", "/bin/busybox cat /data/later 2>/dev/null || echo missing"
        )
        restored = session.json("volume", "inspect", "data")
        assert restored["volume"]["worker"] == nodes[1]
        assert restored["restored_from"]["id"] == backups["data"]["id"]
        assert held["spec"]["mounts"][0]["volume"] == restored["volume"]["id"]
        moves = session.json("moves")
        assert any(
            entry["name"] == "held"
            and entry["volumes"][0]["restored"]["backup"] == backups["data"]["id"]
            for entry in moves
        ), moves
        report.check("a sandbox on the lost worker comes back with its newest backup")

        def durable_back():
            current = session.json("durable", "inspect", "rooms/r1")
            instance = current.get("instance")
            return (
                current
                if instance
                and instance["worker"] == nodes[1]
                and current["durable"]["state"] == "running"
                else None
            )

        recovered = session.wait(durable_back, timeout=400)
        assert recovered["durable"]["volume"] != durable["durable"]["volume"]
        # The same instance serves the key, on another worker.
        assert recovered["durable"]["instance"] == durable["durable"]["instance"]
        assert recovered["durable"]["generation"] == 1
        assert "durable" in shell(sandbox, "/bin/busybox cat /data/marker")
        report.check("a durable sandbox on the lost worker follows its restored volume")

        moved = session.wait(lambda: serving_on(nodes[1], "stateful"), timeout=400)
        assert moved["revision"]["id"] == service["revision"]["id"]
        assert moved["revision"]["mounts"] != service["revision"]["mounts"]
        assert "service" in shell(
            moved["instance"]["id"], "/bin/busybox cat /data/marker"
        )
        state_volume = session.json("volume", "inspect", "state")
        assert state_volume["volume"]["worker"] == nodes[1]
        assert state_volume["restored_from"]["id"] == backups["state"]["id"]
        report.check("a service with a volume comes back on a remapped revision")

        result = session.json("workload", "wait", "batch", timeout=300)
        assert workload("batch")["instance"]["worker"] == nodes[1], result
        report.check("a running job retries on the other worker and finishes")

        returned = cluster.start(0, ["pool=compute"], expect_online=False)
        returned.wait(timeout=60)
        status = json.loads(
            subprocess.run(
                [
                    str(session.capsid),
                    "--json",
                    "node",
                    "status",
                    "--state-dir",
                    str(cluster.workers[0].root),
                ],
                capture_output=True,
                text=True,
                check=True,
                timeout=30,
            ).stdout
        )
        assert "forgotten" in json.dumps(status), status
        assert not any(
            node["id"] == nodes[0] and node["availability"] == "online"
            for node in session.json("cluster", "nodes")
        )
        report.check("the forgotten worker is refused and told to enroll again")

        state = cluster.workers[0].root
        journal = (state / "worker.db").read_bytes()
        (state / "recovery.json").write_text("{}\n")
        fenced = cluster.start(0, ["pool=compute"], expect_online=False)
        assert fenced.wait(timeout=60) in FAILURE
        log = report.directory / f"agent-0-{len(cluster.agents) - 1}.log"
        assert "state recovery is incomplete" in log.read_text()
        assert (state / "worker.db").read_bytes() == journal
        report.check("a worker with unfinished recovery does not start")

        session.command("stop", "held")
        session.command("rm", "held")
        for name in ("stateful", "batch"):
            session.command("workload", "rm", name)
        report.succeed()


if __name__ == "__main__":
    main()
