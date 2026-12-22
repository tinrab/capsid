#!/usr/bin/env python3
"""Disruption budgets on a stateful workload with two workers.

Both replicas start on one worker. Draining it moves them to the other one
at a time, since the budget keeps one ready, and the drain reports the
replica that waits. A move past the budget is refused unless forced, and a
stop-first update waits on the budget until it is loosened.
"""

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from cluster_fixture import Cluster

BUDGET_REASON = "disruption budget"


def manifest(path, min_ready, value="one"):
    path.write_text(
        'name = "db"\nkind = "service"\nimage = "base"\nuser = "0:0"\n'
        'egress = "none"\nreplicas = 2\nentrypoint = "/bin/busybox"\n'
        'argv = ["sleep", "3600"]\n'
        f'[environment]\nVALUE = "{value}"\n'
        "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
        '[placement.labels]\npool = "compute"\n'
        '[volumes.data]\nsize_mib = 32\npath = "/data"\n'
        "[update]\nready_timeout_ms = 120000\n"
        f"[disruption]\nmin_ready = {min_ready}\n"
    )
    return path


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    args = parser.parse_args()
    with suite(args) as report:
        root, output = report.root, report.directory
        state = report.state()
        session = CliSession(
            args.capsid,
            state,
            output,
            args.assets,
            worker=False,
        )
        cluster = Cluster(report, session, 2)
        nodes = []

        report.diagnose(
            session,
            {"db": ("workload", "inspect", "db"), "volumes": ("volume", "ls")},
        )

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
                if move["name"] == "db"
                and move["state"]["kind"] not in ("moved", "failed")
            ]

        # Moves whose replica is down: a move that is removing its source has a
        # ready replacement.
        def disrupting():
            return [
                move
                for move in active_moves()
                if move["state"]["kind"]
                in (
                    "checkpointing",
                    "stopping",
                    "moving_volumes",
                    "starting",
                    "restoring",
                )
            ]

        def waiting(inspection):
            return [
                entry["replica"]["ordinal"]
                for entry in inspection["replicas"]
                if (entry["replica"].get("blocked") or {})
                .get("reason", "")
                .startswith(BUDGET_REASON)
            ]

        session.start()
        session.initialize_cluster()
        for index in range(2):
            nodes.append(cluster.join(index))
            cluster.start(index, ["pool=compute"])
        layout = args.layout
        session.import_image(layout, "base")

        # Both replicas start on the first worker while the second drains.
        session.json("cluster", "drain", nodes[1], "--timeout", "60s", "-d")
        session.command("deploy", manifest(root / "db.toml", 1), timeout=300)
        session.wait(on(nodes[0]), timeout=300)
        session.command("cluster", "resume", nodes[1])
        disruption = inspect()["disruption"]
        assert disruption["budget"] == {"min_ready": 1}, disruption
        assert (disruption["ready"], disruption["required"]) == (2, 1), disruption
        report.check("inspect shows the budget and what it allows")

        session.json("cluster", "drain", nodes[0], "--timeout", "600s", "-d")
        blockers = []
        most = 0

        def drained():
            nonlocal most
            most = max(most, len(disrupting()))
            status = session.json("cluster", "drain-status", nodes[0])
            blockers.extend(b for b in status["blockers"] if b["kind"] == "budget")
            return status["phase"] == "drained" and on(nodes[1])()

        session.wait(drained, timeout=900)
        assert most == 1, most
        assert blockers and blockers[0]["reason"].startswith(BUDGET_REASON), blockers
        report.check("a drain moves the replicas one at a time within the budget")

        session.command("cluster", "resume", nodes[0])
        strict = manifest(root / "strict.toml", 2)
        plan = session.json("deploy", "--plan", strict)
        assert plan["action"] == "scale", plan
        assert any("keeps all 2 replicas" in w for w in plan["warnings"]), plan
        session.command("deploy", strict, timeout=300)
        refused = session.execute("workload", "move", "db", "-d", expected=FAILURE)
        assert BUDGET_REASON in refused.stderr, refused.stderr
        session.json("workload", "move", "db", "--force", "-d")
        session.wait(lambda: not active_moves() and running(), timeout=600)
        assert {i["worker"] for i in running().values()} == set(nodes), running()
        report.check("a move past the budget needs force")

        session.command("deploy", "-d", manifest(root / "two.toml", 2, "two"))
        marked = session.wait(lambda: waiting(inspect()) or None, timeout=120)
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

        session.wait(updated, timeout=600)
        report.check("a stop first update waits on the budget until it is loosened")

        session.command("workload", "rm", "db", "--volumes", "--yes", timeout=300)
        session.wait(
            lambda: all(
                v["state"]["kind"] == "removed" for v in session.json("volume", "ls")
            ),
            timeout=120,
        )
        report.succeed()


if __name__ == "__main__":
    main()
