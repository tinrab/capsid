#!/usr/bin/env python3
"""A stateful workload on two workers.

Each replica's volume goes where the replica is placed, so ordered replicas
spread over the workers. Draining a worker moves its replica with its volume
to the other worker under the same ordinal, and the data comes along.
"""

import http.client
import json
import os
import shutil
import signal
import subprocess
import traceback
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_process import process, wait_until
from acceptance_report import Report
from cli_session import CliSession
from cluster_fixture import join, start_worker
from node_observer import NodeObserver

REPO = Path(__file__).resolve().parent.parent

PROGRAM = (
    '[ -f /data/ordinal ] || echo "$CAPSID_REPLICA_ORDINAL" > /data/ordinal; '
    "exec /bin/busybox sleep 3600"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-stc-", default_dir="/var/tmp"))
    capsid = root / "capsid"
    shutil.copyfile(args.capsid.resolve(), capsid)
    capsid.chmod(0o700)
    os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(capsid, state, output, True, args.assets.resolve())
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    observers = [NodeObserver(session), *[NodeObserver(worker) for worker in workers]]
    available = sorted(os.sched_getaffinity(0))
    assert len(available) >= 4, "the suite gives each worker two CPUs"
    cpus = [available[0:2], available[2:4]]
    agents, nodes = [], []
    report = Report(output, capsid=capsid, state_root=str(root))
    checked = report.checked

    # Unlike session.wait, this keeps waiting after the daemon stops, for cleanup.
    def wait(predicate, timeout=120):
        return wait_until(
            predicate,
            timeout,
            0.2,
            description="expected state",
            ignored=(OSError, http.client.HTTPException, subprocess.CalledProcessError),
        )

    def start_agent(index):
        worker = workers[index]
        child = start_worker(
            session,
            worker.root,
            output / f"agent-{index}.log",
            node=nodes[index],
            labels=["pool=compute"],
            cpus=cpus[index],
            timeout=120,
        )
        agents.append(child)
        worker.daemon = child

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

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index, worker in enumerate(workers):
            grant = root / f"grant-{index}.json"
            session.command("cluster", "token", "--output", grant)
            nodes.append(join(session, worker.root, grant, timeout=30))
            start_agent(index)
        layout = args.layout.resolve() if args.layout else REPO / "fixtures/oci/hello"
        session.command("image", "import", layout, "--name", "base", timeout=300)

        manifest = root / "db.toml"
        manifest.write_text(
            'name = "db"\nkind = "service"\nimage = "base"\nuser = "0:0"\n'
            f'egress = "none"\nreplicas = 2\nentrypoint = "/bin/sh"\n'
            f'argv = ["-c", {json.dumps(PROGRAM)}]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            '[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
            '[volumes.data]\nsize_mib = 32\npath = "/data"\n'
            "[update]\nready_timeout_ms = 120000\n"
        )
        session.command("deploy", manifest, timeout=300)
        live = wait(lambda: running(2), timeout=300)
        assert {instance["worker"] for instance in live.values()} == set(nodes), live
        for ordinal, instance in live.items():
            assert volume(ordinal)["worker"] == instance["worker"]
            assert shell(instance, "/bin/busybox cat /data/ordinal").strip() == str(
                ordinal
            )
        checked("each_replica_and_its_volume_are_placed_together_and_spread")

        drained = next(o for o, i in live.items() if i["worker"] == nodes[0])
        shell(live[drained], "echo kept > /data/marker; /bin/busybox sync")
        old = volume(drained)
        session.json("cluster", "drain", nodes[0], "--timeout-seconds", "300", "-d")

        def moved():
            current = running(2)
            if not current or current[drained]["worker"] != nodes[1]:
                return None
            return current

        live = wait(moved, timeout=400)
        assert "kept" in shell(live[drained], "/bin/busybox cat /data/marker")
        new = volume(drained)
        assert new["id"] != old["id"] and new["worker"] == nodes[1]
        assert new["owner"] == old["owner"]
        assert {i["worker"] for i in live.values()} == {nodes[1]}
        wait(
            lambda: (
                session.json("cluster", "drain-status", nodes[0])["phase"] == "drained"
            ),
            timeout=120,
        )
        checked("a_drain_moves_the_replica_with_its_volume_and_keeps_its_ordinal")

        session.command("workload", "rm", "db", "--volumes", timeout=300)
        wait(
            lambda: all(
                v["state"]["kind"] == "removed" for v in session.json("volume", "ls")
            )
        )
        report.succeed()
    except Exception:
        report["error"] = traceback.format_exc()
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
    finally:
        try:
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            session.stop_daemon()
            for node in [session, *workers]:
                for path in (node.root / "attempts").glob("*/status.json"):
                    saved = json.loads(path.read_bytes())
                    if saved.get("runtime", {}).get("kind") == "running" and process(
                        saved["runtime"]["process"]
                    ):
                        os.kill(saved["runtime"]["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in report["processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report.fail()
        report.save()
    if not report.passed:
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
