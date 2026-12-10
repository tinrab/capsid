#!/usr/bin/env python3
"""Placement rules on three workers.

The workers carry `zone=a`, `zone=b`, and `zone=a,pool=x`; the last is also
tainted `pool=x`. Replicas spread over the zones and never double up past
`max_per_worker`, only tolerating work lands on the tainted worker, a
preferred label wins, `avoid` keeps two workloads apart, a high priority
service preempts a lower one, a drain moves a replica only where its rules
allow, and a project that fills a worker with jobs does not keep another out.
"""

import json
import os
import traceback

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster

WORKERS = [
    {"labels": ["zone=a"], "taints": []},
    {"labels": ["zone=b"], "taints": []},
    {"labels": ["zone=a", "pool=x"], "taints": ["pool=x"]},
]

CPUS_PER_WORKER = 4

# Jobs of the project that comes first and fills the worker, and of the other.
CROWD, FEW = 24, 4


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
        placement,
    ]
    return "\n".join(lines) + "\n"


def share_a_full_worker(session, root, layout):
    """Two projects want more of one worker than it has."""
    for project in ("crowd", "few"):
        session.command("project", "create", project)
        session.command(
            "--project", project, "image", "import", layout, "--name", "base"
        )

    def submit(project, count):
        for index in range(count):
            path = root / f"{project}-{index}.toml"
            path.write_text(
                f'name = "{project}-{index}"\nkind = "job"\nimage = "base"\n'
                'egress = "none"\nentrypoint = "/bin/busybox"\nargv = ["sleep", "4"]\n'
                "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
                '[placement.labels]\nzone = "b"\n'
            )
            session.command("--project", project, "deploy", "-d", path)

    def finished(project):
        view = ("--project", project, "workload")
        jobs = [
            session.json(*view, "inspect", workload["id"])["job"]
            for workload in session.json(*view, "ls")
        ]
        return sum(job["state"]["kind"] == "finished" for job in jobs)

    submit("crowd", CROWD)
    submit("few", FEW)

    def both_wait():
        listed = session.json("--all-projects", "pending")
        projects = {entry["name"].split("-")[0] for entry in listed}
        return listed if projects == {"crowd", "few"} else None

    listed = session.wait(both_wait, timeout=60)
    assert listed[0]["name"].startswith("few-"), listed
    assert all(entry["blocked"]["reason"] for entry in listed), listed
    session.wait(lambda: finished("few") == FEW, timeout=120)
    ahead = finished("crowd")
    assert 0 < ahead < CROWD - CPUS_PER_WORKER, ahead
    session.wait(lambda: finished("crowd") == CROWD, timeout=300)
    assert session.json("--all-projects", "pending") == []
    return {"crowd_finished_before_few": ahead, "pending": listed}


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args, "capsid-plc-") as report:
        root, output = report.root, report.directory
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            True,
            args.assets.resolve(),
            worker=False,
        )
        cluster = Cluster(report, session, len(WORKERS), cpus=CPUS_PER_WORKER)

        @report.defer
        def diagnose():
            if report.passed:
                return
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
            session.wait(
                lambda: name not in {w["name"] for w in session.json("workload", "ls")},
                timeout=120,
            )

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        nodes = []
        for index, spec in enumerate(WORKERS):
            nodes.append(cluster.join(index))
            arguments = []
            for taint in spec["taints"]:
                arguments += ["--taint", taint]
            cluster.start(index, spec["labels"], arguments=arguments)
        listed = session.command("cluster", "nodes")
        assert "pool=x" in listed and "zone=b" in listed, listed
        layout = args.layout.resolve()
        session.command("image", "import", layout, "--name", "base", timeout=300)

        deploy("web", 2, 'spread = "zone"\nmax_per_worker = 1')
        live = session.wait(lambda: running("web", 2), timeout=300)
        assert sorted(live) == sorted(nodes[:2]), live
        deploy("web", 3, 'spread = "zone"\nmax_per_worker = 1')
        reasons = session.wait(lambda: blocked("web"), timeout=120)
        assert any("most replicas" in reason for reason in reasons), reasons
        assert sorted(running("web", 2)) == sorted(nodes[:2])
        deploy("web", 2, 'spread = "zone"\nmax_per_worker = 1')
        report.check("replicas_spread_over_zones_and_never_exceed_max_per_worker")

        deploy("plain", 1, '[placement.labels]\npool = "x"')
        reasons = session.wait(lambda: blocked("plain"), timeout=120)
        assert any("does not tolerate" in reason for reason in reasons), reasons
        remove("plain")
        deploy(
            "dedicated",
            1,
            '[placement.labels]\npool = "x"\n[placement.tolerate]\npool = "x"',
        )
        assert session.wait(lambda: running("dedicated", 1), timeout=300) == [nodes[2]]
        report.check("only_tolerating_work_lands_on_the_tainted_worker")

        deploy(
            "preferred",
            1,
            '[[placement.prefer]]\nweight = 50\n[placement.prefer.labels]\nzone = "b"',
        )
        assert session.wait(lambda: running("preferred", 1), timeout=300) == [nodes[1]]
        report.check("a_preferred_label_wins_while_it_has_room")

        deploy(
            "apart",
            1,
            'avoid = ["preferred"]\n[[placement.prefer]]\nweight = 100\n'
            '[placement.prefer.labels]\nzone = "b"',
        )
        assert session.wait(lambda: running("apart", 1), timeout=300) == [nodes[0]]
        report.check("avoid_keeps_two_workloads_apart_over_a_preference")

        # The pool worker has four CPUs: `dedicated` holds one and `batch`
        # the other three, so `urgent` needs a preemption.
        pool = '[placement.labels]\npool = "x"\n[placement.tolerate]\npool = "x"'
        deploy("batch", 3, pool, priority=10)
        assert session.wait(lambda: running("batch", 3), timeout=300) == [nodes[2]] * 3
        deploy("urgent", 1, pool, priority=90)
        assert session.wait(lambda: running("urgent", 1), timeout=400) == [nodes[2]]

        def preempted():
            live = running("batch", 2)
            return live if live and blocked("batch") else None

        assert session.wait(preempted, timeout=120) == [nodes[2]] * 2
        events = json.dumps(session.json("events", "--kind", "instance"))
        assert "preempted for" in events, events
        report.check("a_higher_priority_service_preempts_a_lower_replica")
        for name in ("batch", "urgent", "dedicated", "preferred", "apart"):
            remove(name)

        # With `max_per_worker = 1` and the other zone taken, the replica on
        # the drained worker has nowhere to go but the tainted worker, which it
        # does not tolerate.
        session.json("cluster", "drain", nodes[0], "--timeout", "600s", "-d")

        def refused_move():
            phases = [
                (entry["replica"].get("rollout") or {}).get("phase", {})
                for entry in replicas("web")
            ]
            reasons = [phase["blocked"] for phase in phases if phase.get("blocked")]
            return reasons if any("most replicas" in r for r in reasons) else None

        session.wait(refused_move, timeout=120)
        assert session.json("cluster", "drain-status", nodes[0])["phase"] != "drained"
        assert sorted(running("web", 2)) == sorted(nodes[:2])
        session.command("cluster", "resume", nodes[0])
        report.check("a_drain_moves_a_replica_only_where_its_rules_allow")

        remove("web")
        report["shared"] = share_a_full_worker(session, root, layout)
        report.check("two_projects_share_a_full_worker")
        report.succeed()


if __name__ == "__main__":
    main()
