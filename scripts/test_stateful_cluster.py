#!/usr/bin/env python3
"""A stateful workload on two workers.

Each replica's volume goes where the replica is placed, so ordered replicas
spread over the workers. Draining a worker moves its replica with its volume
to the other worker under the same ordinal, and the data comes along.
A replica of a workload with `handover_ms` hears `stopping` before a
scale-down stops it, and the stop goes on as soon as it answers.
"""

import json
import os
import time
import traceback
import uuid

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster

PROGRAM = (
    '[ -f /data/ordinal ] || echo "$CAPSID_REPLICA_ORDINAL" > /data/ordinal; '
    "exec /bin/busybox sleep 3600"
)

GUEST = "http://127.0.0.1:7377/v1"

# Waits for `stopping`, then answers it after a while, so the suite sees the
# replica wait.
HANDOVER = (
    "while true; do "
    f"e=$(/bin/busybox wget -q -O- '{GUEST}/self/events?after=0&wait_ms=30000'); "
    'case "$e" in *stopping*) sleep 5; '
    f"/bin/busybox wget -q -O- --post-data '' {GUEST}/self/stop; sleep 60;; "
    "esac; done"
)

HANDOVER_MS = 120_000


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "cstc") as report:
        root, output = report.root, report.directory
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
        cluster = Cluster(report, session, 2)

        @report.defer
        def diagnose():
            if report.passed:
                return
            for key, argv in (
                ("moves", ("moves",)),
                ("db", ("workload", "inspect", "db")),
                ("volumes", ("volume", "ls")),
                ("instances", ("ps",)),
            ):
                try:
                    report[key] = session.json(*argv)
                except Exception:
                    report[key] = traceback.format_exc()

        # The running replicas by ordinal, once there are `count` of them.
        def running(count):
            live = {}
            for entry in session.json("workload", "inspect", "db")["replicas"]:
                instance = entry.get("instance") or {}
                if (
                    entry["replica"]["state"]["kind"] == "bound"
                    and instance.get("observed", {}).get("kind") == "running"
                ):
                    live[entry["replica"]["ordinal"]] = instance
            return live if len(live) == count else None

        def shell(instance, command):
            return session.command(
                "exec", instance["id"], "--", "/bin/busybox", "sh", "-c", command
            )

        def volume(ordinal):
            return session.json("volume", "inspect", f"db-data-{ordinal}")["volume"]

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        nodes = []
        for index in range(2):
            nodes.append(cluster.join(index))
            cluster.start(index, ["pool=compute"])
        layout = args.layout.resolve()
        session.command("image", "import", layout, "--name", "base", timeout=300)

        manifest = root / "db.toml"
        manifest.write_text(
            'name = "db"\nkind = "service"\nimage = "base"\nuser = "0:0"\n'
            f'egress = "none"\nreplicas = 2\nentrypoint = "/bin/sh"\n'
            f'argv = ["-c", {json.dumps(PROGRAM)}]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            '[placement.labels]\npool = "compute"\n'
            '[volumes.data]\nsize_mib = 32\npath = "/data"\n'
            "[update]\nready_timeout_ms = 120000\n"
        )
        session.command("deploy", manifest, timeout=300)
        live = session.wait(lambda: running(2), timeout=300)
        assert {instance["worker"] for instance in live.values()} == set(nodes), live
        for ordinal, instance in live.items():
            assert volume(ordinal)["worker"] == instance["worker"]
            assert shell(instance, "/bin/busybox cat /data/ordinal").strip() == str(
                ordinal
            )
        report.check("each_replica_and_its_volume_are_placed_together_and_spread")

        drained = next(o for o, i in live.items() if i["worker"] == nodes[0])
        probe = f"capsid-plaintext-probe-{uuid.uuid4()}"
        shell(
            live[drained],
            f"echo kept > /data/marker; echo {probe} > /data/probe; /bin/busybox sync",
        )
        old = volume(drained)
        session.json("cluster", "drain", nodes[0], "--timeout", "300s", "-d")

        def moved():
            current = running(2)
            if not current or current[drained]["worker"] != nodes[1]:
                return None
            return current

        live = session.wait(moved, timeout=400)
        assert "kept" in shell(live[drained], "/bin/busybox cat /data/marker")
        new = volume(drained)
        assert new["id"] != old["id"] and new["worker"] == nodes[1]
        assert new["owner"] == old["owner"]
        assert {i["worker"] for i in live.values()} == {nodes[1]}
        # The moved copy is the same ciphertext under the same key.
        moved_disk = cluster.workers[1].root / "volumes" / new["id"] / "data.ext4"
        assert probe.encode() not in moved_disk.read_bytes()
        assert probe in shell(live[drained], "/bin/busybox cat /data/probe")
        session.wait(
            lambda: (
                session.json("cluster", "drain-status", nodes[0])["phase"] == "drained"
            ),
            timeout=120,
        )
        report.check(
            "a_drain_moves_the_replica_with_its_volume_as_ciphertext_and_keeps_its_ordinal"
        )

        # The drained worker's replica moved beside the other, which leaves
        # no vCPU for another workload.
        session.command("workload", "rm", "db", "--volumes", timeout=300)
        session.wait(
            lambda: all(
                v["state"]["kind"] == "removed" for v in session.json("volume", "ls")
            ),
            timeout=120,
        )

        manifest = root / "kv.toml"
        manifest.write_text(
            'name = "kv"\nkind = "service"\nimage = "base"\nuser = "0:0"\n'
            f'egress = "none"\nreplicas = 1\nentrypoint = "/bin/sh"\n'
            f'argv = ["-c", {json.dumps(HANDOVER)}]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            '[placement.labels]\npool = "compute"\n'
            f"[disruption]\nhandover_ms = {HANDOVER_MS}\n"
        )
        session.command("deploy", manifest, timeout=300)

        def kv():
            replicas = session.json("workload", "inspect", "kv")["replicas"]
            return (replicas[0].get("instance") or {}) if replicas else {}

        session.wait(
            lambda: kv().get("observed", {}).get("kind") == "running", timeout=300
        )
        # A retired replica leaves the workload at once; its instance waits.
        retired = kv()["id"]
        started = time.monotonic()
        session.command("scale", "kv", "--replicas", 0)
        told = session.wait(
            lambda: session.json("inspect", retired).get("handover"), timeout=60
        )
        # The scale waits for the stop, which the guest's answer let go on.
        assert told["reason"] == "retire" and told.get("answered"), told
        session.wait(
            lambda: all(i["id"] != retired for i in session.json("ps")),
            timeout=120,
        )
        assert time.monotonic() - started < HANDOVER_MS / 1000, told
        report.check("a_replica_hears_stopping_and_its_answer_lets_the_stop_go_on")

        session.command("workload", "rm", "kv", timeout=300)
        report.succeed()


if __name__ == "__main__":
    main()
