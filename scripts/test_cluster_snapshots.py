#!/usr/bin/env python3
"""Save a snapshot of the controllers, lose them, and restore the cluster from it."""

import json
import os
import shutil
import subprocess
import traceback

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from cluster_fixture import Cluster, free_endpoint


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "capsid-snapshots-") as report:
        root, output = report.root, report.directory
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        seal = root / "seal.key"
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            True,
            args.assets.resolve(),
            daemon_args=("--seal-file", seal),
            worker=False,
        )
        capsid = session.capsid
        cluster = Cluster(report, session, 1, cpus=None)
        worker = cluster.workers[0]

        @report.defer
        def diagnose():
            if report.passed:
                return
            for key, argv in (("instances", ("ps",)), ("nodes", ("cluster", "nodes"))):
                try:
                    report[key] = session.json(*argv)
                except Exception:
                    report[key] = traceback.format_exc()

        def sandbox(name, node):
            session.command(
                "run",
                "-d",
                "--node",
                node,
                "--name",
                name,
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
            session.wait(
                lambda: session.inspect(name)["observed"]["kind"] == "running", 120
            )
            return session.inspect(name)

        # Inspecting and restoring a snapshot run on this host, without a daemon.
        def offline(*argv, expected=0):
            result = subprocess.run(
                [capsid, "--json", *map(str, argv)],
                capture_output=True,
                text=True,
                timeout=120,
                env=session.environment,
            )
            accepted = expected if isinstance(expected, frozenset) else {expected}
            assert result.returncode in accepted, (argv, result.stdout, result.stderr)
            return json.loads(result.stdout) if expected == 0 else result.stderr

        def runtime(attempt):
            path = worker.root / "attempts" / attempt / "status.json"
            if not path.exists():
                return None
            return json.loads(path.read_bytes()).get("runtime", {}).get("kind")

        subprocess.run(
            [capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=30,
        )
        session.start()
        session.initialize_cluster(f"127.0.0.1:{unused_port()}")
        session.json("secret", "put", "kept", input="before the snapshot")
        node = cluster.join(0)
        cluster.start(0)
        session.command(
            "image", "import", args.layout.resolve(), "--name", "base", timeout=300
        )
        before = sandbox("before", node)

        snapshot = root / "cluster.snapshot"
        saved = session.json("cluster", "snapshot", "save", snapshot)
        header = offline("cluster", "snapshot", "inspect", snapshot)
        assert header["index"] == saved["header"]["index"] > 0, (saved, header)
        assert header["root_seal"], "a keyring with a seal file puts it in the snapshot"
        assert b"before the snapshot" not in snapshot.read_bytes()
        report.check("the_leader_saves_an_encrypted_snapshot")

        # Changes after the snapshot: the restore loses them.
        session.json("secret", "put", "later", input="after the snapshot")
        after = sandbox("after", node)
        assert runtime(after["attempt"]) == "running"

        session.stop_daemon()
        lost = root / "lost"
        lost.mkdir()
        for path in state.glob("controller.db*"):
            shutil.move(path, lost / path.name)
        for path in state.glob("registry.db*"):
            shutil.move(path, lost / path.name)
        shutil.move(state / "cluster", lost / "cluster")

        restored = offline(
            "cluster",
            "snapshot",
            "restore",
            snapshot,
            "--state-dir",
            state,
            "--seal-file",
            seal,
        )
        assert restored["index"] == header["index"], restored
        refused = offline(
            "cluster",
            "snapshot",
            "restore",
            snapshot,
            "--state-dir",
            state,
            "--seal-file",
            seal,
            expected=FAILURE,
        )
        assert "already holds a controller" in refused, refused
        report.check("a_restore_writes_only_into_an_empty_controller")

        session.start()
        session.wait(lambda: not session.json("keyring", "inspect")["sealed"], 60)
        controllers = session.json("cluster", "controllers")
        assert controllers["voters"] == [1] and controllers["leader"] == 1, controllers
        names = {secret["name"] for secret in session.json("secret", "ls")}
        assert names == {"kept"}, names
        report.check("the_restored_controller_holds_the_snapshot_state")

        # The worker outlived the restore: it keeps the instance the snapshot
        # knew, and stops the one made after it.
        session.wait(
            lambda: session.json("cluster", "nodes")[0]["availability"] == "online", 120
        )
        session.wait(lambda: runtime(after["attempt"]) != "running", 120)
        current = session.inspect("before")
        assert current["observed"]["kind"] == "running", current
        assert current["attempt"] == before["attempt"], current
        report.check("the_worker_stops_instances_the_snapshot_never_held")

        session.command("stop", "before")
        session.wait(
            lambda: session.inspect("before")["observed"]["kind"] == "stopped", 120
        )
        report.check("the_worker_takes_new_commands_from_the_restored_controller")

        # The restored controller grows back into a group with the usual join.
        (root / "c2").mkdir(mode=0o700)
        second = CliSession(
            capsid, root / "c2", output / "c2", True, args.assets.resolve()
        )
        (output / "c2").mkdir(exist_ok=True)
        enrollment = root / "c2.json"
        session.command(
            "cluster", "token", "--role", "controller", "--output", enrollment
        )
        subprocess.run(
            [
                capsid,
                "node",
                "join-controller",
                "--state-dir",
                second.root,
                "--enrollment-file",
                enrollment,
                "--address",
                free_endpoint(),
                "--api-listen",
                free_endpoint(),
            ],
            capture_output=True,
            check=True,
            timeout=30,
            env=second.environment,
        )
        report.defer(second.stop_daemon)
        second.start()
        session.wait(
            lambda: len(session.json("cluster", "controllers")["voters"]) == 2, 120
        )
        second.wait(lambda: not second.json("keyring", "inspect")["sealed"], 60)
        assert {s["name"] for s in second.json("secret", "ls")} == {"kept"}
        report.check("a_controller_joins_the_restored_one")

        # The leader can't record the worker's departure without its peer.
        second.stop_daemon()
        cluster.stop(0)
        session.stop_daemon()
        report.check("a_controller_without_a_quorum_stops")
        report.succeed()


if __name__ == "__main__":
    main()
