#!/usr/bin/env python3
"""Save a snapshot of the controllers, lose them, and restore the cluster from it."""

import json
import shutil
import subprocess

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, seal_key
from cluster_fixture import Cluster, Controller, join_controller


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args) as report:
        root, output = report.root, report.directory
        seal = seal_key(args.capsid, root / "seal.key")
        state = report.state()
        session = CliSession(
            args.capsid,
            state,
            output,
            args.assets,
            daemon_args=("--seal-file", seal),
            worker=False,
        )
        capsid = session.capsid
        cluster = Cluster(report, session, 1, cpus=None)
        worker = cluster.workers[0]

        def sandbox(name, node):
            session.command(
                *("run", "-d", "--node", node, "--name", name),
                *("--memory-mib", "128", "--writable-mib", "32"),
                *("--entrypoint", "/bin/busybox", "base", "--", "sleep", "3600"),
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

        [node] = cluster.up()
        session.json("secret", "put", "kept", input="before the snapshot")
        session.import_image(args.layout, "base")
        before = sandbox("before", node)

        snapshot = root / "cluster.snapshot"
        saved = session.json("cluster", "snapshot", "save", snapshot)
        header = offline("cluster", "snapshot", "inspect", snapshot)
        assert header["index"] == saved["header"]["index"] > 0, (saved, header)
        assert header["root_seal"], "a keyring with a seal file puts it in the snapshot"
        assert b"before the snapshot" not in snapshot.read_bytes()
        report.check("the leader saves an encrypted snapshot")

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

        restore = (
            *("cluster", "snapshot", "restore", snapshot),
            *("--state-dir", state, "--seal-file", seal),
        )
        restored = offline(*restore)
        assert restored["index"] == header["index"], restored
        refused = offline(*restore, expected=FAILURE)
        assert "already holds a controller" in refused, refused
        report.check("a restore writes only into an empty controller")

        session.start()
        session.wait(lambda: not session.json("keyring", "inspect")["sealed"], 60)
        controllers = session.json("cluster", "controllers")
        assert controllers["voters"] == [1] and controllers["leader"] == 1, controllers
        names = {secret["name"] for secret in session.json("secret", "ls")}
        assert names == {"kept"}, names
        report.check("the restored controller holds the snapshot state")

        # The worker outlived the restore: it keeps the instance the snapshot
        # knew, and stops the one made after it.
        session.wait(
            lambda: session.json("cluster", "nodes")[0]["availability"] == "online", 120
        )
        session.wait(lambda: runtime(after["attempt"]) != "running", 120)
        current = session.inspect("before")
        assert current["observed"]["kind"] == "running", current
        assert current["attempt"] == before["attempt"], current
        report.check("the worker stops instances the snapshot never held")

        session.command("stop", "before")
        session.wait(
            lambda: session.inspect("before")["observed"]["kind"] == "stopped", 120
        )
        report.check("the worker takes new commands from the restored controller")

        # The restored controller grows back into a group with the usual join.
        logs = output / "c2"
        logs.mkdir()
        second = Controller(capsid, report.state("c2"), logs, args.assets)
        report.defer(second.stop_daemon)
        join_controller(session, second)
        session.wait(
            lambda: len(session.json("cluster", "controllers")["voters"]) == 2, 120
        )
        second.wait(second.unsealed, 60)
        report.check(
            "a controller joins the restored one",
            {s["name"] for s in second.json("secret", "ls")} == {"kept"},
        )

        # The leader can't record the worker's departure without its peer.
        second.stop_daemon()
        cluster.stop(0)
        session.stop_daemon()
        report.check("a controller without a quorum stops")
        report.succeed()


if __name__ == "__main__":
    main()
