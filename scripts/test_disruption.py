#!/usr/bin/env python3
"""Disruption budgets on a stateful workload with two workers.

Both replicas start on one worker. Draining it moves them to the other one
at a time, since the budget keeps one ready, and the drain reports the
replica that waits. A move past the budget is refused unless forced, and a
stop-first update waits on the budget until it is loosened.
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

BUDGET_REASON = "disruption budget"


def manifest(path, min_ready, value="one"):
    path.write_text(
        'name = "db"\nkind = "service"\nimage = "base"\nuser = "0:0"\n'
        'egress = "none"\nreplicas = 2\nentrypoint = "/bin/busybox"\n'
        'argv = ["sleep", "3600"]\n'
        f'[environment]\nVALUE = "{value}"\n'
        "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        '[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
        '[volumes.data]\nsize_mib = 32\npath = "/data"\n'
        "[update]\nready_timeout_ms = 120000\n"
        f"[disruption]\nmin_ready = {min_ready}\n"
    )
    return path


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-dsr-", default_dir="/var/tmp"))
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

    def inspect():
        return session.json("workload", "inspect", "db")

    # The running replicas on the workload's revision by ordinal, once there
    # are two of them.
    def running(inspection=None):
        inspection = inspection or inspect()
        revision = inspection["workload"]["revision"]
        live = {}
        for entry in inspection["replicas"]:
            instance = entry.get("instance") or {}
            replica = entry["replica"]
            if (
                replica["state"]["kind"] == "bound"
                and replica["revision"] == revision
                and instance.get("observed", {}).get("kind") == "running"
            ):
                live[replica["ordinal"]] = instance
        return live if len(live) == 2 else None

    def on(worker):
        def placed():
            live = running()
            if live and all(i["worker"] == worker for i in live.values()):
                return live
            return None

        return placed

    def active_moves():
        return [
            move
            for move in session.json("moves")
            if move["name"] == "db" and move["state"]["kind"] not in ("moved", "failed")
        ]

    # Moves whose replica is down: a move that is removing its source has a
    # ready replacement.
    def disrupting():
        return [
            move
            for move in active_moves()
            if move["state"]["kind"]
            in ("checkpointing", "stopping", "moving_volumes", "starting", "restoring")
        ]

    def waiting(inspection):
        return [
            entry["replica"]["ordinal"]
            for entry in inspection["replicas"]
            if (entry["replica"].get("blocked") or {})
            .get("reason", "")
            .startswith(BUDGET_REASON)
        ]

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

        # Both replicas start on the first worker while the second drains.
        session.json("cluster", "drain", nodes[1], "--timeout-seconds", "60", "-d")
        session.command("deploy", manifest(root / "db.toml", 1), timeout=300)
        wait(on(nodes[0]), timeout=300)
        session.command("cluster", "resume", nodes[1])
        disruption = inspect()["disruption"]
        assert disruption["budget"] == {"min_ready": 1}, disruption
        assert (disruption["ready"], disruption["required"]) == (2, 1), disruption
        checked("inspect_shows_the_budget_and_what_it_allows")

        session.json("cluster", "drain", nodes[0], "--timeout-seconds", "600", "-d")
        blockers = []
        most = 0

        def drained():
            nonlocal most
            most = max(most, len(disrupting()))
            status = session.json("cluster", "drain-status", nodes[0])
            blockers.extend(b for b in status["blockers"] if b["kind"] == "budget")
            return status["phase"] == "drained" and on(nodes[1])()

        wait(drained, timeout=900)
        assert most == 1, most
        assert blockers and blockers[0]["reason"].startswith(BUDGET_REASON), blockers
        checked("a_drain_moves_the_replicas_one_at_a_time_within_the_budget")

        session.command("cluster", "resume", nodes[0])
        strict = manifest(root / "strict.toml", 2)
        plan = session.json("deploy", "--plan", strict)
        assert plan["action"] == "scale", plan
        assert any("keeps all 2 replicas" in w for w in plan["warnings"]), plan
        session.command("deploy", strict, timeout=300)
        refused = session.execute("workload", "move", "db", "-d", expected=1)
        assert BUDGET_REASON in refused.stderr, refused.stderr
        session.json("workload", "move", "db", "--force", "-d")
        wait(lambda: not active_moves() and running(), timeout=600)
        assert {i["worker"] for i in running().values()} == set(nodes), running()
        checked("a_move_past_the_budget_needs_force")

        session.command("deploy", "-d", manifest(root / "two.toml", 2, "two"))
        marked = wait(lambda: waiting(inspect()) or None, timeout=120)
        assert sorted(marked) == [0, 1], marked
        assert not any(e["replica"].get("rollout") for e in inspect()["replicas"])
        session.command("deploy", manifest(root / "loose.toml", 1, "two"), timeout=600)

        def updated():
            inspection = inspect()
            status = inspection["workload"].get("update_status") or {}
            return (
                running(inspection)
                and not waiting(inspection)
                and status.get("state", {}).get("kind") == "succeeded"
            )

        wait(updated, timeout=600)
        checked("a_stop_first_update_waits_on_the_budget_until_it_is_loosened")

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
            ("drain", ("cluster", "drain-status", nodes[0] if nodes else "-")),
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
