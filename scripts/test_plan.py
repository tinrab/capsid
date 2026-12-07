#!/usr/bin/env python3
"""Deploy plans and placement reasons on a controller with two workers.

A plan shows where each replica of a new service would go, or why every
worker refuses it, and writes nothing. A deploy made with the plan's
`--expect` goes through; one made against a workload that changed since
fails. A replica no worker has room for says why in `workload inspect`, and
loses the reason once a smaller revision places it.
"""

from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_network import stop
from acceptance_report import Report
from cli_session import CliSession
from cluster_fixture import start_cluster
from host_prerequisites import block, prerequisites

# More memory than any worker on one host has, and the most a spec may ask.
TOO_LARGE_MIB = 32768


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "prepared", "diagnostic-unjailed"
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    # Short enough for the guest channel sockets of a jailed attempt.
    root = Path(scratch.mkdtemp(prefix="capsid-p-", default_dir="/var/tmp"))
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        args.capsid.resolve(),
        state,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    report = Report(output, capsid=session.capsid)
    checked = report.checked
    workers = []
    manifest = root / "web.toml"

    def write(memory_mib, replicas=2):
        manifest.write_text(
            'name = "web"\nkind = "service"\ntemplate = "base"\negress = "none"\n'
            f"replicas = {replicas}\n"
            'argv = ["/bin/sh", "-c", "touch /ready; sleep 3600"]\n'
            'readiness = { kind = "file", path = "/ready" }\n'
            '[placement]\nmode = "cluster"\n'
            f"[resources]\nmemory_mib = {memory_mib}\nwritable_mib = 64\n"
        )

    def plan():
        return session.json("deploy", "--plan", manifest)

    def deploy(expect):
        return session.json("deploy", "-d", "--expect", expect, manifest, timeout=300)

    try:
        session.start()
        # A service starts from a template of a plain sandbox.
        session.command(
            "run",
            "-d",
            "--name",
            "base",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--",
            "/bin/sh",
            "-c",
            "touch /ready; sleep 600",
            timeout=300,
        )
        session.command("stop", "base", timeout=120)
        session.json("template", "create", "base", "--from", "base", timeout=300)
        session.command("rm", "base", timeout=120)
        nodes = start_cluster(session, root, output, args.assets.resolve(), workers)

        write(128)
        planned = plan()
        assert planned["action"] == "create", planned
        assert "generation" not in planned, planned
        assert [replica["change"] for replica in planned["replicas"]] == [
            "launch",
            "launch",
        ], planned
        placed = {replica.get("worker") for replica in planned["replicas"]}
        assert placed == set(nodes), planned
        assert session.json("workload", "ls") == []
        checked("a_plan_spreads_a_new_service_over_the_workers_and_writes_nothing")

        write(TOO_LARGE_MIB)
        refused = plan()
        for replica in refused["replicas"]:
            blocked = replica["blocked"]
            assert "lack unreserved memory" in blocked["reason"], refused
            assert {worker["node"] for worker in blocked["workers"]} == set(nodes)
            assert all(
                worker["rejection"] == {"kind": "capacity", "resource": "memory"}
                for worker in blocked["workers"]
            ), refused
        human = session.command("deploy", "--plan", manifest)
        assert "not enough unreserved memory" in human, human
        assert f"capsid deploy --expect new {manifest}" in human, human
        checked("a_plan_names_why_each_worker_refuses_a_replica")

        created = deploy("new")["workload"]
        session.refused(
            "deploy",
            "-d",
            "--expect",
            "new",
            manifest,
            contains="changed since the plan",
        )

        def blocked():
            replicas = session.json("workload", "inspect", "web")["replicas"]
            return (
                all(
                    (entry["replica"].get("blocked") or {}).get("workers")
                    for entry in replicas
                )
                and len(replicas) == 2
            )

        session.wait(blocked, 120)
        inspected = session.command("workload", "inspect", "web")
        assert "lack unreserved memory" in inspected, inspected
        checked("a_replica_no_worker_has_room_for_says_why")

        write(128)
        update = plan()
        assert update["action"] == "update", update
        assert update["generation"] == created["generation"], update
        assert "resources.memory_mib" in update["changes"], update
        deploy(str(update["generation"]))
        session.refused(
            "deploy",
            "-d",
            "--expect",
            str(update["generation"]),
            manifest,
            contains="changed since the plan",
        )
        checked("a_deploy_against_a_stale_plan_fails")

        def serving():
            replicas = [
                entry
                for entry in session.json("workload", "inspect", "web")["replicas"]
                if entry["replica"]["state"]["kind"] == "bound"
            ]
            return len(replicas) == 2 and all(
                not entry["replica"].get("blocked")
                and entry["instance"]["observed"]["kind"] == "running"
                and entry["instance"]["worker"] in nodes
                for entry in replicas
            )

        session.wait(serving, 300)
        checked("a_smaller_revision_places_the_replicas_and_clears_the_reason")
        report.succeed()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for workload in session.json("workload", "ls"):
                    session.command("workload", "rm", workload["id"], timeout=300)
        except Exception:
            report.fail()
            raise
        finally:
            for worker in workers:
                stop(worker)
            session.stop_daemon()
            report.save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
