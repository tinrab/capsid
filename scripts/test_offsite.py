#!/usr/bin/env python3
"""Back a cluster up to an S3 bucket, lose every host of it, and bring it back on
new ones from the bucket and the seal file."""

import os
import shutil

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession, seal_key
from cluster_fixture import Cluster, offline, sandbox
from s3_fixture import S3Service

MIB = 1024 * 1024

PROBE = "capsid-plaintext-probe-of-the-offsite-suite"

CLASS = """name = "counters"
script = "counter"
export = "Counter"
shards = 2
"""

SETTINGS = """name = "counter"
main = "index.js"
"""

SOURCE = """export class Counter {
    constructor(ctx) {
        this.ctx = ctx;
    }

    async fetch() {
        const count = (this.ctx.storage.get("count") ?? 0) + 1;
        this.ctx.storage.put("count", count);
        return new Response(String(count));
    }
}

export default {
    async fetch() {
        return new Response("ok");
    },
};
"""


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args) as report:
        root, output = report.root, report.directory
        seal = seal_key(args.capsid, root / "seal.key")
        s3 = S3Service(root, output / "s3.log")
        report.defer(s3.close)

        def controller(name):
            logs = output / name
            logs.mkdir()
            return CliSession(
                args.capsid,
                report.state(name),
                logs,
                args.assets,
                daemon_args=("--seal-file", seal),
                environment=s3.environment,
            )

        session = controller("old")
        cluster = Cluster(report, session, 1, cpus=None)
        [node] = cluster.up()
        session.json("secret", "put", "kept", input=PROBE)
        session.import_image(args.layout, "base")
        sandbox(session, "writer", node, volume=True)

        big, empty = root / "big", root / "empty"
        big.write_bytes(os.urandom(5 * MIB))
        empty.touch()
        session.command("bucket", "create", "files")
        for path in (big, empty):
            # The first one waits for the worker of this host.
            put = ("bucket", "object", "put", "files", path.name, path)
            session.wait(
                lambda put=put: not session.execute(*put, expected=None).returncode
            )

        def entries(session):
            """The snapshot of the ledger, and the entries after it."""
            fetched = root / "fetched-state"
            session.command("ledger", "snapshot", "get", "events", "-o", fetched)
            page = session.command("ledger", "read", "events", "--from", 4)
            return fetched.read_bytes(), page.splitlines()

        def append(session, data):
            append = ("ledger", "append", "events", data)
            return not session.execute(*append, expected=None).returncode

        session.command("ledger", "create", "events")
        for data in ("one", "two", "three"):
            session.wait(lambda data=data: append(session, data))
        state = root / "ledger-state"
        state.write_bytes(b"one two three")
        session.command("ledger", "snapshot", "put", "events", state, "--index", 3)
        assert append(session, "four")

        def count(session, key):
            """What a counter says after one more, or None if it can't be reached."""
            fetch = ("durable", "fetch", f"counters/{key}", "/")
            result = session.execute(*fetch, expected=None)
            return None if result.returncode else result.stdout.strip()

        definition = root / "counters.toml"
        definition.write_text(CLASS)
        session.json("durable", "class", "create", definition)
        script = root / "counter"
        script.mkdir()
        (script / "script.toml").write_text(SETTINGS)
        (script / "index.js").write_text(SOURCE)
        session.json("script", "deploy", script, "--timeout", "300s", timeout=360)
        session.wait(lambda: count(session, "kitchen") == "1", 60)
        session.wait(lambda: count(session, "garage") == "1", 60)

        source = (s3.address, "--s3-endpoint", s3.url)
        session.json("cluster", "backup", "set", *source)

        def saved():
            backups = session.json("volume", "backup", "ls")
            return backups and backups[0]["state"] == {"kind": "ready"}

        session.wait(saved, 120)
        report.check("a volume without a schedule of its own is backed up")

        first = session.json("cluster", "backup", "run")
        assert first["missing"] == 0 and first["files"] > 0, first
        assert all(PROBE.encode() not in path.read_bytes() for path in s3.files())
        report.check("the bucket gets every file, encrypted")

        assert append(session, "five")
        assert count(session, "kitchen") == "2"
        second = session.json("cluster", "backup", "run")
        assert second["missing"] == 0, second
        assert second["sent_bytes"] < first["sent_bytes"] / 4, (first, second)
        listed = [backup["name"] for backup in session.json("cluster", "backup", "ls")]
        assert listed[-1] == second["name"] and first["name"] in listed, listed
        report.check("the next backup sends only what changed")

        # Nothing of the hosts is left.
        cluster.close()
        for path in (session.root, cluster.workers[0].root):
            shutil.rmtree(path)
        (root / "grant-0.json").unlink()

        restored = controller("new")
        names = offline(restored, "cluster", "snapshot", "ls", *source)
        assert names == listed, (names, listed)
        header = offline(restored, "cluster", "snapshot", "inspect", *source)
        answer = offline(
            restored,
            *("cluster", "snapshot", "restore", *source, "--new-hosts"),
            *("--state-dir", restored.root, "--seal-file", seal),
        )
        assert answer["header"]["id"] == header["id"], (answer, header)
        assert answer["backup"]["backup"]["name"] == second["name"], answer
        report.check("an empty host restores the newest backup with the seal file")

        restored.cluster_open = True
        hosts = Cluster(report, restored, 1, cpus=None)
        [node] = hosts.up()
        accepted = restored.json("cluster", "snapshot", "accept", "--new-hosts")
        assert len(accepted["forgotten"]) == 2, accepted
        assert [volume["volume"] for volume in accepted["volumes"]] == [
            "writer-data"
        ], accepted
        assert "failure" not in accepted["volumes"][0], accepted
        restored.wait(
            lambda: (
                restored.json("volume", "inspect", "writer-data")["volume"]["state"]
                == {"kind": "ready"}
            ),
            120,
        )
        report.check("the volumes of hosts that are gone get their backups")

        restored.command(
            *("run", "-d", "--name", "reader"),
            *("--mount", "volume=writer-data,target=/data"),
            *("--memory-mib", "128", "--writable-mib", "32"),
            *("--entrypoint", "/bin/busybox", "base", "--", "sleep", "3600"),
        )
        read = restored.command(
            *("exec", "reader", "--", "/bin/busybox", "cat", "/data/name")
        )
        assert read == "writer\n", read
        assert {secret["name"] for secret in restored.json("secret", "ls")} == {"kept"}
        report.check("a sandbox runs from the image and the data of the backup")

        def readable():
            for path in (big, empty):
                fetched = root / "fetched"
                fetched.unlink(missing_ok=True)
                get = ("bucket", "object", "get", "files", path.name, fetched)
                if restored.execute(*get, expected=None).returncode:
                    return False
                assert fetched.read_bytes() == path.read_bytes()
            return True

        restored.wait(readable, 120, 1, description="the objects to come back")
        report.check("the objects of buckets come back to other workers")

        restored.wait(lambda: append(restored, "six"), 120, 1, description="the ledger")
        assert entries(restored) == (state.read_bytes(), ["four", "five", "six"])
        report.check("a ledger comes back with its snapshot and its newest entries")

        def answers(key, expected):
            answer = count(restored, key)
            assert answer in (None, expected), (key, answer)
            return answer == expected

        for key, expected in (("kitchen", "3"), ("garage", "2")):
            restored.wait(
                lambda key=key, expected=expected: answers(key, expected),
                180,
                1,
                description="the durables to come back",
            )
        shards = restored.json("durable", "shards", "counters")
        assert not any(shard.get("lost") for shard in shards), shards
        report.check("durables come back with their newest state")

        third = restored.json("cluster", "backup", "run")
        assert third["name"] > second["name"] and third["missing"] == 0, third
        report.check("the restored cluster continues in the same bucket")
        report.succeed()


if __name__ == "__main__":
    main()
