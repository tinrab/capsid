#!/usr/bin/env python3
"""A system workload on three workers.

Two workers carry `role=edge` and the third `role=batch`. The workload runs
one replica on each edge worker. Restarting the batch worker as an edge
worker gives it a replica, and restarting an edge worker without the label
takes its replica away. A drain neither moves a system replica nor waits on
it, `scale` refuses the workload, an action runs in every replica, and an
update replaces the replicas in place.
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

LABELS = ["role=edge", "role=edge", "role=batch"]

CPUS_PER_WORKER = 2


def manifest(path, value="one"):
    path.write_text(
        'name = "agent"\nkind = "system"\nimage = "base"\negress = "none"\n'
        'entrypoint = "/bin/busybox"\nargv = ["sleep", "3600"]\n'
        f'[environment]\nVALUE = "{value}"\n'
        "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        '[placement]\nmode = "cluster"\n[placement.labels]\nrole = "edge"\n'
        "[update]\nready_timeout_ms = 120000\nmax_parallel = 3\n"
        '[actions.value]\nargv = ["/bin/busybox", "sh", "-c", "echo $VALUE"]\n'
    )
    return path


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-sys-", default_dir="/var/tmp"))
    capsid = root / "capsid"
    shutil.copyfile(args.capsid.resolve(), capsid)
    capsid.chmod(0o700)
    os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(capsid, state, output, True, args.assets.resolve())
    workers = [
        SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(len(LABELS))
    ]
    observers = [NodeObserver(session), *[NodeObserver(worker) for worker in workers]]
    available = sorted(os.sched_getaffinity(0))
    needed = CPUS_PER_WORKER * len(LABELS)
    assert len(available) >= needed, (
        f"the suite gives each worker {CPUS_PER_WORKER} CPUs"
    )
    agents, nodes = [], []
    report = Report(output, capsid=capsid, state_root=str(root))

    # Unlike session.wait, this keeps waiting after the daemon stops, for cleanup.
    def wait(predicate, timeout=120):
        return wait_until(
            predicate,
            timeout,
            0.2,
            description="expected state",
            ignored=(OSError, http.client.HTTPException, subprocess.CalledProcessError),
        )

    def start_agent(index, label):
        worker = workers[index]
        first = index * CPUS_PER_WORKER
        worker.daemon = start_worker(
            session,
            worker.root,
            output / f"agent-{index}-{len(agents)}.log",
            node=nodes[index],
            labels=[label],
            cpus=available[first : first + CPUS_PER_WORKER],
            timeout=120,
        )
        agents.append(worker.daemon)

    def restart_agent(index, label):
        daemon = workers[index].daemon
        daemon.terminate()
        daemon.wait(timeout=30)
        start_agent(index, label)

    def inspect():
        return session.json("workload", "inspect", "agent")

    # The workers of the running replicas on the current revision, once they
    # are exactly `expected`.
    def running(expected):
        def placed():
            inspection = inspect()
            revision = inspection["workload"]["revision"]
            live = []
            for entry in inspection["replicas"]:
                instance = entry.get("instance") or {}
                replica = entry["replica"]
                if (
                    replica["state"]["kind"] == "bound"
                    and replica["revision"] == revision
                    and instance.get("observed", {}).get("kind") == "running"
                ):
                    assert instance["worker"] == replica["node"], entry
                    live.append(instance["worker"])
            active = [
                e
                for e in inspection["replicas"]
                if e["replica"]["state"]["kind"]
                not in ("retiring", "deleting", "removed")
            ]
            if sorted(live) == sorted(expected) and len(active) == len(expected):
                return inspection
            return None

        return placed

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index, label in enumerate(LABELS):
            grant = root / f"grant-{index}.json"
            session.command("cluster", "token", "--output", grant)
            nodes.append(join(session, workers[index].root, grant, timeout=30))
            start_agent(index, label)
        layout = args.layout.resolve() if args.layout else REPO / "fixtures/oci/hello"
        session.command("image", "import", layout, "--name", "base", timeout=300)

        plan = session.json("deploy", "--plan", manifest(root / "agent.toml"))
        planned = sorted(
            r["worker"] for r in plan["replicas"] if r["change"] == "launch"
        )
        assert planned == sorted(nodes[:2]), plan
        report.check("a_plan_names_each_covered_worker")

        session.command("deploy", manifest(root / "agent.toml"), timeout=300)
        inspection = wait(running(nodes[:2]), timeout=300)
        assert inspection["workload"]["desired_replicas"] == 2, inspection["workload"]
        report.check("a_replica_runs_on_each_worker_with_the_labels")

        refused = session.execute("scale", "agent", "--replicas", "3", expected=1)
        assert "system workloads" in refused.stderr, refused.stderr
        refused = session.execute("workload", "move", "agent", "-d", expected=1)
        assert "does not move" in refused.stderr, refused.stderr
        report.check("scale_and_move_refuse_a_system_workload")

        restart_agent(2, "role=edge")
        wait(running(nodes), timeout=300)
        report.check("a_worker_that_gains_the_labels_gains_a_replica")

        session.json("cluster", "drain", nodes[0], "--timeout-seconds", "60", "-d")
        wait(
            lambda: (
                session.json("cluster", "drain-status", nodes[0])["phase"] == "drained"
            ),
            timeout=120,
        )
        assert running(nodes)(), inspect()
        session.command("cluster", "resume", nodes[0])
        report.check("a_drain_neither_moves_nor_waits_on_a_system_replica")

        ran = session.execute("workload", "action", "agent", "value", "--all")
        assert ran.stdout.split() == ["one"] * 3, ran.stdout
        assert ran.stderr.count("replica ") == 3, ran.stderr
        events = session.json("events", "--kind", "workload")
        actions = [
            detail
            for event in events
            for detail in event.get("details", [])
            if detail.get("kind") == "action"
        ]
        assert len(actions) == 3, events
        report.check("an_action_runs_in_every_replica_and_is_an_event")

        session.command("deploy", manifest(root / "two.toml", "two"), timeout=600)

        def updated():
            inspection = running(nodes)()
            status = (inspection or {}).get("workload", {}).get("update_status") or {}
            return status.get("state", {}).get("kind") == "succeeded"

        wait(updated, timeout=600)
        ran = session.execute("workload", "action", "agent", "value", "--all")
        assert ran.stdout.split() == ["two"] * 3, ran.stdout
        report.check("an_update_replaces_each_replica_on_its_worker")

        restart_agent(1, "role=batch")
        wait(running([nodes[0], nodes[2]]), timeout=300)
        report.check("a_worker_that_loses_the_labels_loses_its_replica")

        session.command("workload", "rm", "agent", timeout=300)
        wait(lambda: not session.json("workload", "ls"))
        report.succeed()
    except Exception:
        report["error"] = traceback.format_exc()
        for key, argv in (
            ("agent", ("workload", "inspect", "agent")),
            ("nodes", ("cluster", "nodes")),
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
