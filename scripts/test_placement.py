#!/usr/bin/env python3
"""Placement rules on three workers.

The workers carry `zone=a`, `zone=b`, and `zone=a,pool=x`; the last is also
tainted `pool=x`. Replicas spread over the zones and never double up past
`max_per_worker`, only tolerating work lands on the tainted worker, a
preferred label wins, `avoid` keeps two workloads apart, a high priority
service preempts a lower one, and a drain moves a replica only where its
rules allow.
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

WORKERS = [
    {"labels": ["zone=a"], "taints": []},
    {"labels": ["zone=b"], "taints": []},
    {"labels": ["zone=a", "pool=x"], "taints": ["pool=x"]},
]

CPUS_PER_WORKER = 4


def manifest(name, replicas, placement, priority=None):
    """A service of `replicas` one-CPU sleepers under the `placement` table."""
    lines = [
        f'name = "{name}"',
        'kind = "service"',
        'image = "base"',
        'egress = "none"',
        f"replicas = {replicas}",
        'entrypoint = "/bin/busybox"',
        'argv = ["sleep", "3600"]',
    ]
    if priority is not None:
        lines.append(f"priority = {priority}")
    lines += [
        "[resources]",
        "vcpus = 1",
        "memory_mib = 128",
        "writable_mib = 32",
        "[update]",
        "ready_timeout_ms = 120000",
        "[placement]",
        'mode = "cluster"',
        placement,
    ]
    return "\n".join(lines) + "\n"


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-plc-", default_dir="/var/tmp"))
    capsid = root / "capsid"
    shutil.copyfile(args.capsid.resolve(), capsid)
    capsid.chmod(0o700)
    os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(capsid, state, output, True, args.assets.resolve())
    workers = [
        SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(len(WORKERS))
    ]
    observers = [NodeObserver(session), *[NodeObserver(worker) for worker in workers]]
    available = sorted(os.sched_getaffinity(0))
    needed = CPUS_PER_WORKER * len(WORKERS)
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

    def deploy(name, replicas, placement, priority=None):
        path = root / f"{name}.toml"
        path.write_text(manifest(name, replicas, placement, priority))
        session.command("deploy", "-d", path, timeout=300)

    def replicas(name):
        return session.json("workload", "inspect", name)["replicas"]

    # The workers of the running replicas, once there are `count` of them.
    def running(name, count):
        live = []
        for entry in replicas(name):
            instance = entry.get("instance") or {}
            if (
                entry["replica"]["state"]["kind"] == "bound"
                and instance.get("observed", {}).get("kind") == "running"
            ):
                live.append(instance["worker"])
        return live if len(live) == count else None

    # The reasons pending replicas give, once one does.
    def blocked(name):
        reasons = [
            entry["replica"]["blocked"]["reason"]
            for entry in replicas(name)
            if entry["replica"].get("blocked")
        ]
        return reasons or None

    def remove(name):
        session.command("workload", "rm", name, timeout=300)
        wait(lambda: name not in {w["name"] for w in session.json("workload", "ls")})

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index, (worker, spec) in enumerate(zip(workers, WORKERS, strict=True)):
            grant = root / f"grant-{index}.json"
            session.command("cluster", "token", "--output", grant)
            nodes.append(join(session, worker.root, grant, timeout=30))
            first = index * CPUS_PER_WORKER
            arguments = []
            for taint in spec["taints"]:
                arguments += ["--taint", taint]
            worker.daemon = start_worker(
                session,
                worker.root,
                output / f"agent-{index}.log",
                node=nodes[index],
                labels=spec["labels"],
                cpus=available[first : first + CPUS_PER_WORKER],
                arguments=arguments,
                timeout=120,
            )
            agents.append(worker.daemon)
        listed = session.command("cluster", "nodes")
        assert "pool=x" in listed and "zone=b" in listed, listed
        layout = args.layout.resolve() if args.layout else REPO / "fixtures/oci/hello"
        session.command("image", "import", layout, "--name", "base", timeout=300)

        deploy("web", 2, 'spread = "zone"\nmax_per_worker = 1')
        live = wait(lambda: running("web", 2), timeout=300)
        assert sorted(live) == sorted(nodes[:2]), live
        deploy("web", 3, 'spread = "zone"\nmax_per_worker = 1')
        reasons = wait(lambda: blocked("web"))
        assert any("most replicas" in reason for reason in reasons), reasons
        assert sorted(running("web", 2)) == sorted(nodes[:2])
        deploy("web", 2, 'spread = "zone"\nmax_per_worker = 1')
        report.check("replicas_spread_over_zones_and_never_exceed_max_per_worker")

        deploy("plain", 1, '[placement.labels]\npool = "x"')
        reasons = wait(lambda: blocked("plain"))
        assert any("does not tolerate" in reason for reason in reasons), reasons
        remove("plain")
        deploy(
            "dedicated",
            1,
            '[placement.labels]\npool = "x"\n[placement.tolerate]\npool = "x"',
        )
        assert wait(lambda: running("dedicated", 1), timeout=300) == [nodes[2]]
        report.check("only_tolerating_work_lands_on_the_tainted_worker")

        deploy(
            "preferred",
            1,
            '[[placement.prefer]]\nweight = 50\n[placement.prefer.labels]\nzone = "b"',
        )
        assert wait(lambda: running("preferred", 1), timeout=300) == [nodes[1]]
        report.check("a_preferred_label_wins_while_it_has_room")

        deploy(
            "apart",
            1,
            'avoid = ["preferred"]\n[[placement.prefer]]\nweight = 100\n'
            '[placement.prefer.labels]\nzone = "b"',
        )
        assert wait(lambda: running("apart", 1), timeout=300) == [nodes[0]]
        report.check("avoid_keeps_two_workloads_apart_over_a_preference")

        # The pool worker has four CPUs: `dedicated` holds one and `batch`
        # the other three, so `urgent` needs a preemption.
        pool = '[placement.labels]\npool = "x"\n[placement.tolerate]\npool = "x"'
        deploy("batch", 3, pool, priority=10)
        assert wait(lambda: running("batch", 3), timeout=300) == [nodes[2]] * 3
        deploy("urgent", 1, pool, priority=90)
        assert wait(lambda: running("urgent", 1), timeout=400) == [nodes[2]]

        def preempted():
            live = running("batch", 2)
            return live if live and blocked("batch") else None

        assert wait(preempted, timeout=120) == [nodes[2]] * 2
        events = json.dumps(session.json("events", "--kind", "instance"))
        assert "preempted for" in events, events
        report.check("a_higher_priority_service_preempts_a_lower_replica")
        for name in ("batch", "urgent", "dedicated", "preferred", "apart"):
            remove(name)

        # With `max_per_worker = 1` and the other zone taken, the replica on
        # the drained worker has nowhere to go but the tainted worker, which it
        # does not tolerate.
        session.json("cluster", "drain", nodes[0], "--timeout-seconds", "600", "-d")

        def refused_move():
            phases = [
                (entry["replica"].get("rollout") or {}).get("phase", {})
                for entry in replicas("web")
            ]
            reasons = [phase["blocked"] for phase in phases if phase.get("blocked")]
            return reasons if any("most replicas" in r for r in reasons) else None

        wait(refused_move, timeout=120)
        assert session.json("cluster", "drain-status", nodes[0])["phase"] != "drained"
        assert sorted(running("web", 2)) == sorted(nodes[:2])
        session.command("cluster", "resume", nodes[0])
        report.check("a_drain_moves_a_replica_only_where_its_rules_allow")

        remove("web")
        report.succeed()
    except Exception:
        report["error"] = traceback.format_exc()
        for key, argv in (
            ("workloads", ("workload", "ls")),
            ("instances", ("ps",)),
            ("nodes", ("cluster", "nodes")),
            ("events", ("events",)),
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
