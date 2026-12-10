#!/usr/bin/env python3
"""Lose a worker for good and bring its sandbox, service, and job back on another."""

import json
import os
import shutil
import signal
import subprocess
import traceback

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_process import kill, process
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from committed_image import commit


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "capsid-loss-") as report:
        root, output = report.root, report.directory
        shutil.copyfile(__file__, output / "driver.py")
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            True,
            args.assets.resolve(),
            worker=False,
        )
        cluster = Cluster(report, session, 2, cpus=4)

        @report.defer
        def diagnose():
            if report.passed:
                return
            for key, argv in (
                ("moves", ("moves",)),
                ("stateful", ("workload", "inspect", "stateful")),
                ("batch", ("workload", "inspect", "batch")),
                ("volumes", ("volume", "ls")),
                ("instances", ("ps",)),
            ):
                try:
                    report[key] = session.json(*argv)
                except Exception:
                    report[key] = traceback.format_exc()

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

        def kill_worker(index):
            # Everything the worker ran ends at once, as when its host is lost.
            agents_alive = cluster.workers[index].daemon
            if agents_alive.poll() is None:
                agents_alive.send_signal(signal.SIGKILL)
                agents_alive.wait(timeout=15)
            for identity in list(cluster.observers[index + 1].identities.values()):
                kill(identity)
            session.wait(
                lambda: (
                    not any(
                        process(identity)
                        for identity in cluster.observers[index + 1].identities.values()
                    )
                ),
                timeout=30,
            )

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        nodes = [cluster.join(index) for index in range(2)]
        cluster.start(0, ["pool=compute"])
        session.command(
            "image", "import", args.layout.resolve(), "--name", "base", timeout=300
        )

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
            "first_worker_runs_a_sandbox_and_service_with_backed_up_volumes_and_a_job"
        )

        originals = {
            name: session.json("volume", "inspect", name)["volume"]["id"]
            for name in ("data", "state")
        }
        kill_worker(0)
        lost = session.json("cluster", "forget", nodes[0])
        assert lost["node"] == nodes[0]
        expected = [*originals.values(), durable["durable"]["volume"]]
        assert sorted(lost["volumes"]) == sorted(expected), lost
        assert lost == session.json(
            "cluster", "forget", nodes[0], "--request-id", lost["request_id"]
        )
        listed = session.json("cluster", "nodes")
        assert next(node for node in listed if node["id"] == nodes[0])["lost"]
        report.check(
            "forget_records_the_worker_as_lost_with_its_executions_and_volumes"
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
        report.check("a_sandbox_on_the_lost_worker_comes_back_with_its_newest_backup")

        def durable_back():
            current = session.json("durable", "inspect", "rooms/r1")
            instance = current.get("instance")
            return (
                current
                if instance
                and instance["worker"] == nodes[1]
                and current["durable"]["state"] == "running"
                and current["durable"]["generation"] == 2
                else None
            )

        recovered = session.wait(durable_back, timeout=400)
        assert recovered["durable"]["volume"] != durable["durable"]["volume"]
        assert "durable" in shell(sandbox, "/bin/busybox cat /data/marker")
        report.check("a_durable_sandbox_on_the_lost_worker_follows_its_restored_volume")

        moved = session.wait(lambda: serving_on(nodes[1], "stateful"), timeout=400)
        assert moved["revision"]["id"] != service["revision"]["id"]
        assert "service" in shell(
            moved["instance"]["id"], "/bin/busybox cat /data/marker"
        )
        state_volume = session.json("volume", "inspect", "state")
        assert state_volume["volume"]["worker"] == nodes[1]
        assert state_volume["restored_from"]["id"] == backups["state"]["id"]
        report.check("a_service_with_a_volume_comes_back_on_a_remapped_revision")

        result = session.json("workload", "wait", "batch", timeout=300)
        assert workload("batch")["instance"]["worker"] == nodes[1], result
        report.check("a_running_job_retries_on_the_other_worker_and_finishes")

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
        report.check("the_forgotten_worker_is_refused_and_told_to_enroll_again")

        state = cluster.workers[0].root
        journal = (state / "worker.db").read_bytes()
        (state / "recovery.json").write_text("{}\n")
        fenced = cluster.start(0, ["pool=compute"], expect_online=False)
        assert fenced.wait(timeout=60) == 1
        log = report.directory / f"agent-0-{len(cluster.agents) - 1}.log"
        assert "state recovery is incomplete" in log.read_text()
        assert (state / "worker.db").read_bytes() == journal
        report.check("a_worker_with_unfinished_recovery_does_not_start")

        session.command("stop", "held")
        session.command("rm", "held")
        for name in ("stateful", "batch"):
            session.command("workload", "rm", name)
        report.succeed()


if __name__ == "__main__":
    main()
