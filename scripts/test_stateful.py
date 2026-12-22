#!/usr/bin/env python3
"""Stateful workloads on one host.

A service that declares `[volumes]` gets one volume per claim for each
replica, named `WORKLOAD-CLAIM-ORDINAL`. Replicas start in ordinal order,
scale down from the highest ordinal, and update one at a time from the
highest. The volumes outlive scale-down and `workload rm`, a redeploy under
the same name adopts them, and `workload rm --volumes` removes them. A
replica captured while it keeps running seeds another workload, whose new
replicas start from the checkpoint with copies of its volume.
"""

import json

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from registry_fixture import RegistryFixture

# Records the replica's ordinal on its volume the first time it starts, and
# serves the volume. Replica 0 waits `DELAY` seconds first, so that replica 1
# is seen waiting for it.
PROGRAM = (
    '[ "$CAPSID_REPLICA_ORDINAL" = 0 ] && sleep "$DELAY"; '
    '[ -f /data/ordinal ] || echo "$CAPSID_REPLICA_ORDINAL" > /data/ordinal; '
    "exec /bin/busybox httpd -f -p 8080 -h /data"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args) as report:
        root = report.root
        registry = RegistryFixture(LAYOUT)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def manifest(name, *, replicas=2, delay=0, value="one", seed=None):
            path = root / f"{name}-{value}.toml"
            seeded = f'seed = "{seed}"\n' if seed else ""
            path.write_text(
                f'name = "{name}"\nkind = "service"\n{seeded}'
                f'image = "{registry.authority}/test/app:latest"\n'
                f'entrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(PROGRAM)}]\n'
                f'user = "0:0"\negress = "none"\nreplicas = {replicas}\n'
                'readiness = { kind = "http", port = 8080, path = "/ordinal", '
                "interval_ms = 200, timeout_ms = 100 }\n"
                f'[environment]\nDELAY = "{delay}"\nVALUE = "{value}"\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
                '[volumes.data]\nsize_mib = 32\npath = "/data"\n'
                "[update]\nready_timeout_ms = 30000\n"
            )
            return path

        def inspect(name):
            return session.json("workload", "inspect", name)

        # The live replicas by ordinal.
        def replicas(name):
            return {
                entry["replica"]["ordinal"]: entry
                for entry in inspect(name)["replicas"]
                if entry["replica"]["state"]["kind"] in ("pending", "bound")
            }

        def ready(name, count):
            def all_ready():
                live = replicas(name)
                if sorted(live) != list(range(count)):
                    return None
                for entry in live.values():
                    instance = entry.get("instance") or {}
                    if not instance.get("observed", {}).get("application_ready"):
                        return None
                return live

            return session.wait(all_ready, 120)

        def read(entry, path):
            instance = entry["instance"]["id"]
            return session.command("exec", instance, "--", "/bin/cat", path).strip()

        def volumes():
            return {
                volume["spec"]["name"]: volume
                for volume in session.json("volume", "ls")
                if volume["state"]["kind"] != "removed"
            }

        session.start()
        session.json("deploy", "-d", manifest("db", delay=6), timeout=300)

        def waiting():
            live = replicas("db")
            second = live.get(1)
            if not second or second.get("instance"):
                return None
            blocked = second["replica"].get("blocked") or {}
            if "waiting for replica 0" not in blocked.get("reason", ""):
                return None
            return live

        early = session.wait(waiting, 60)
        assert (
            not (early[0].get("instance") or {})
            .get("observed", {})
            .get("application_ready")
        ), early[0]
        live = ready("db", 2)
        owned = volumes()
        assert set(owned) == {"db-data-0", "db-data-1"}, owned
        for ordinal in (0, 1):
            volume = owned[f"db-data-{ordinal}"]
            assert volume["owner"] == {
                "workload": "db",
                "claim": "data",
                "ordinal": ordinal,
            }, volume
            assert read(live[ordinal], "/data/ordinal") == str(ordinal)
        report.check("ordered replicas start in turn and each owns its volume")

        session.command(
            "exec",
            live[1]["instance"]["id"],
            "--",
            "/bin/sh",
            "-c",
            "echo kept > /data/marker",
        )
        session.command("--json", "scale", "db", "--replicas", "1")
        session.wait(lambda: sorted(replicas("db")) == [0], 120)
        assert volumes()["db-data-1"]["state"]["kind"] == "ready"
        refused = session.execute(
            "volume", "rm", "db-data-0", "--yes", expected=FAILURE
        )
        assert "belongs to a replica" in refused.stderr, refused.stderr
        session.command("--json", "scale", "db", "--replicas", "2")
        live = ready("db", 2)
        report.check(
            "volumes outlive scale down and return with their ordinal",
            read(live[1], "/data/marker") == "kept",
        )

        updated = session.json("deploy", manifest("db", value="two"), timeout=300)
        revision = updated["workload"]["revision"]
        events = session.json("events", "--kind", "workload", "--name", "db")
        preparing = [
            detail["ordinal"]
            for event in events
            for detail in event.get("details", [])
            if detail["kind"] == "rollout"
            and detail["revision"] == revision
            and detail["phase"] == "preparing"
        ]
        assert preparing and preparing[0] == 1, preparing
        live = ready("db", 2)
        report.check(
            "an update replaces the highest ordinal first and keeps its data",
            read(live[1], "/data/marker") == "kept",
        )

        session.command("workload", "rm", "db", timeout=300)
        assert {v["state"]["kind"] for v in volumes().values()} == {"ready"}
        session.json("deploy", manifest("db"), timeout=300)
        live = ready("db", 2)
        assert read(live[1], "/data/marker") == "kept"
        session.command("workload", "rm", "db", "--volumes", "--yes", timeout=300)
        session.wait(lambda: not volumes(), 60)
        report.check("workload rm keeps the volumes and a redeploy adopts them")

        session.command("volume", "create", "web-data-0", "--size", "32MiB")
        refused = session.execute(
            "deploy", manifest("web", replicas=1), expected=FAILURE, timeout=300
        )
        assert "is not this workload's" in refused.stderr, refused.stderr
        session.command("volume", "rm", "web-data-0", "--yes")
        report.check("a volume with a claimed name and another owner is refused")

        # A replica's checkpoint seeds another workload: each new replica
        # starts from it, with a copy of its volume.
        session.json("deploy", manifest("src", replicas=1), timeout=300)
        source = ready("src", 1)[0]["instance"]["id"]
        session.command(
            "exec", source, "--", "/bin/sh", "-c", "echo warm > /data/marker"
        )
        refused = session.execute(
            "checkpoint", "create", source, expected=FAILURE, timeout=300
        )
        assert "keep_running" in refused.stderr, refused.stderr
        session.json(
            "checkpoint",
            "create",
            source,
            "--name",
            "warm",
            "--keep-running",
            timeout=300,
        )
        session.json("deploy", manifest("copy", seed="warm"), timeout=300)
        live = ready("copy", 2)
        owned = volumes()
        assert {"copy-data-0", "copy-data-1"} <= set(owned), owned
        for ordinal in (0, 1):
            assert read(live[ordinal], "/data/marker") == "warm"
            assert owned[f"copy-data-{ordinal}"]["owner"]["ordinal"] == ordinal
        report.check(
            "a replica checkpoint seeds the replicas of another workload",
            replicas("src")[0]["instance"]["id"] == source,
        )

        session.command("workload", "rm", "copy", "--volumes", "--yes", timeout=300)
        session.command("checkpoint", "rm", "warm", timeout=300)
        session.wait(
            lambda: all(
                record.get("name") != "warm" or record["state"]["kind"] == "deleted"
                for record in session.json("checkpoint", "ls")
            ),
            120,
        )
        session.command("workload", "rm", "src", "--volumes", "--yes", timeout=300)

        report.succeed()


if __name__ == "__main__":
    main()
