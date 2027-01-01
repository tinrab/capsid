#!/usr/bin/env python3
"""Save a snapshot of the controllers, lose them, and restore the cluster from it."""

import json
import uuid

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, seal_key
from cluster_fixture import Cluster, Controller, join_controller, offline, sandbox


def split(session, name):
    """Splits shard 0 of the ledger from the sandbox `name`, which binds it, and
    returns the number of the shard that takes over."""

    def post(path, body):
        url = f"http://127.0.0.1:7377/v1/ledgers/split/{path}"
        reply = session.command(
            *("exec", name, "--", "/bin/busybox", "wget", "-q", "-O", "-"),
            *("--header", f"x-capsid-request-id: {uuid.uuid4()}"),
            *("--header", "content-type: application/json"),
            *("--post-data", body, url),
        )
        return json.loads(reply)

    epoch = post("claim", "holder")["epoch"]
    parent = {"shard": 0, "epoch": epoch}
    request = {"request_id": str(uuid.uuid4()), "shards": [{"parent": parent}]}
    [successor] = post("shards", json.dumps(request))
    number = successor["shard"]
    post(f"end?epoch={epoch}", json.dumps({"successors": [number]}))
    return number


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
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

        def runtime(attempt):
            path = worker.root / "attempts" / attempt / "status.json"
            if not path.exists():
                return None
            return json.loads(path.read_bytes()).get("runtime", {}).get("kind")

        [node] = cluster.up()
        session.json("secret", "put", "kept", input="before the snapshot")
        session.import_image(args.layout, "base")
        session.command("ledger", "create", "split")
        before = sandbox(session, "before", node, "--ledger", "split")
        session.wait(lambda: session.shard("split").get("sequencer"), 60)

        snapshot = root / "cluster.snapshot"
        saved = session.json("cluster", "snapshot", "save", snapshot)
        header = offline(session, "cluster", "snapshot", "inspect", snapshot)
        assert header["index"] == saved["header"]["index"] > 0, (saved, header)
        assert header["root_seal"], "a keyring with a seal file puts it in the snapshot"
        assert b"before the snapshot" not in snapshot.read_bytes()
        report.check("the leader saves an encrypted snapshot")

        # Changes after the snapshot: the restore loses them.
        session.json("secret", "put", "later", input="after the snapshot")
        after = sandbox(session, "after", node)
        successor = split(session, "before")
        append = ("ledger", "append", "split", "after the split", "--shard", successor)
        session.command(*append)
        session.command("ledger", "create", "later")
        session.command("ledger", "append", "later", "a note")
        entries = worker.root / "ledgers" / session.shard("later")["id"]
        assert entries.is_dir(), entries
        assert runtime(after["attempt"]) == "running"

        session.stop_daemon()
        restore = (
            *("cluster", "snapshot", "restore", snapshot),
            *("--state-dir", state, "--seal-file", seal),
        )
        refused = offline(session, *restore, expected=FAILURE)
        assert "already holds a controller" in refused, refused
        restored = offline(session, *restore, "--replace")
        assert restored["succession"]["index"] == header["index"], restored
        report.check("a restore replaces a controller only when it is told to")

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

        assert session.shard("split")["ended"]["successors"] == [successor]
        session.wait(lambda: not session.shard("split", successor).get("previous"), 60)
        read = session.command("ledger", "read", "split", "--shard", successor)
        assert read.split("\n")[0] == "after the split", read
        report.check("a ledger that was split after the snapshot keeps both shards")

        assert session.json("cluster", "controllers")["held_since"]
        assert entries.is_dir(), "a ledger that the snapshot doesn't have is gone"
        session.json("cluster", "snapshot", "accept")
        assert "held_since" not in session.json("cluster", "controllers")
        session.wait(lambda: not entries.exists(), 60)
        report.check("the worker deletes what the snapshot lacks only once told to")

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
