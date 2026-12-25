#!/usr/bin/env python3
"""Claim warm sandboxes on a worker: settings, and leases no controller can end."""

import json

from acceptance_arguments import suite_parser
from acceptance_process import terminal, wait_until
from acceptance_suite import suite
from cli_session import CliSession, seal_key
from cluster_fixture import Cluster
from committed_image import commit


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args) as report:
        root = report.root
        seal = seal_key(args.capsid, root / "seal.key")
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            worker=False,
            daemon_args=("--seal-file", seal),
        )
        cluster = Cluster(report, session, 1, cpus=None)

        def definition():
            values = {
                "name": "warm",
                "image": "prepared",
                "ready": 2,
                "max_total": 4,
                "egress": "none",
                "argv": ["/bin/sh", "-c", "sleep 3600"],
            }
            path = root / "warm.toml"
            lines = [f"{name} = {json.dumps(value)}" for name, value in values.items()]
            path.write_text(
                "\n".join(lines)
                + "\n[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            )
            return path

        def inspect():
            value = session.json("pool", "inspect", "warm")
            most = value["pool"]["spec"]["max_total"]
            assert value["counts"]["total"] <= most, value["counts"]
            return value

        def settled(ready, leased=0):
            def find():
                value = inspect()
                counts = value["counts"]
                found = [counts[k] for k in ("ready", "leased", "starting", "retiring")]
                return value if found == [ready, leased, 0, 0] else None

            return session.wait(find, 120)

        def claim(*options):
            return session.json("pool", "claim", "warm", *options)

        def shell(claimed, command):
            sandbox = claimed["state"]["selection"]["instance"]
            return session.command("exec", sandbox, "--", "/bin/sh", "-c", command)

        cluster.up()
        session.import_image(args.layout, "base")
        session.command(
            *("run", "-d", "--name", "source", "--memory-mib", "128"),
            *("--writable-mib", "32", "--entrypoint", "/bin/sh", "base"),
            *("--", "-c", "sleep 3600"),
        )
        commit(session, "source", "prepared")
        session.command("stop", "source")
        session.command("rm", "source")

        session.json("pool", "deploy", definition())
        settled(2)

        session.json("secret", "put", "token", input="only-for-the-claim")
        task = root / "task.json"
        task.write_text('{"url": "https://example.com"}')
        dressed = claim(
            *("--env", "TASK=crawl", "--secret-env", "TOKEN=token"),
            *("--secret-file", "token=token", "--file", f"/work/in/task.json={task}"),
            *("--identity-token", "api=https://api.example", "--label", "user=u1"),
            *("--no-egress", "--lease", "5m"),
        )
        seen = shell(
            dressed,
            'echo "$TASK $TOKEN"; cat /run/capsid/secrets/token; echo; cat /work/in/task.json',
        )
        assert seen.splitlines() == [
            "crawl only-for-the-claim",
            "only-for-the-claim",
            task.read_text(),
        ], seen
        assert shell(dressed, "cat /run/capsid/identity/api.jwt").count(".") == 2
        assert "only-for-the-claim" not in json.dumps(inspect())
        plain = claim()
        assert shell(plain, 'echo "[$TASK$TOKEN]"').strip() == "[]"
        labels = [entry["request"].get("labels") for entry in inspect()["claims"]]
        assert {"user": "u1"} in labels, labels
        report.check("a claim brings settings that no other member has")

        session.json("pool", "release", dressed["id"])
        session.json("pool", "release", plain["id"])
        settled(2)
        held = claim("--lease", "60s")
        settled(2, 1)
        session.command("pool", "pause", "warm")
        sandbox = held["state"]["selection"]["attempt"]
        status_file = cluster.workers[0].root / "attempts" / sandbox / "status.json"

        def stopped():
            return json.loads(status_file.read_bytes())["runtime"]["kind"] == "exited"

        session.json("pool", "renew", held["id"], "--lease", "8s")
        session.crash_daemon()
        assert not stopped()
        wait_until(stopped, 30, description="the end of the lease")
        report.check("a worker ends a lease that no controller can end")
        session.start()
        ended = session.wait(
            lambda: (
                value
                if (value := session.json("pool", "lease", held["id"]))["state"]["kind"]
                == "ended"
                else None
            ),
            60,
        )
        assert ended["state"]["reason"] == "expired", ended
        report.check("the controller learns that the lease expired")

        session.command("pool", "rm", "warm")
        session.wait(lambda: session.json("pool", "ls") == [], 120)
        session.wait(lambda: all(terminal(entry.root) for entry in cluster.workers), 60)
        report.succeed()


if __name__ == "__main__":
    main()
