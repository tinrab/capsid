#!/usr/bin/env python3
"""Qualify stateless replacement while a disconnected worker's VMMs still live."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tarfile
import time
import traceback
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument(
        "--older",
        type=Path,
        help="genuine controller-34 archive for live upgrade qualification",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-failure-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    cell = root / "cell"
    shutil.copyfile(args.cell.resolve() if args.cell else package / "bin/cell", cell)
    cell.chmod(0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        cell, state, output, True, package / "share/cell/guests/builder.json"
    )
    if args.older:
        with tarfile.open(args.older) as archive:
            manifest = json.load(archive.extractfile("release.json"))
            assert manifest["state_versions"] == {"controller": 34, "worker": 21}
            session.cell.write_bytes(archive.extractfile("bin/cell").read())
        assert digest(session.cell) == manifest["files"]["bin/cell"]["sha256"]
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    observers = [NodeObserver(session), *[NodeObserver(w) for w in workers]]
    cpus = sorted(os.sched_getaffinity(0))[:4]
    assert len(cpus) == 4, "qualification requires four available CPUs"
    nodes, agents = [], []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "older_archive_sha256": digest(args.older) if args.older else None,
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "one Linux kernel; actual independent agents and surviving VMMs, mTLS and Firecracker; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=100):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected worker failure state did not arrive")

    def inventory():
        return json.loads(session.command("cluster", "nodes", "--json"))

    def source_node():
        return next(node for node in inventory() if node["id"] == nodes[0])

    def start_agent(index):
        worker = workers[index]
        with (output / f"agent-{index}-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    ",".join(map(str, cpus if index == 0 else cpus[:2])),
                    str(cell),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                    "--label",
                    "pool=compute",
                    "--label",
                    f"host={'source' if index == 0 else 'target'}",
                    "--ingress-endpoint",
                    f"127.0.0.1:{unused_port()}",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        agents.append(child)
        worker.daemon = child

        def online():
            assert child.poll() is None, "worker exited"
            return any(
                node["id"] == nodes[index] and node["availability"] == "online"
                for node in inventory()
            )

        wait(online)

    def inspect(name):
        return json.loads(session.command("workload", "inspect", name))

    def active(name):
        return [
            r
            for r in inspect(name)["replicas"]
            if r["replica"]["state"]["kind"] not in ("retiring", "deleting", "removed")
        ]

    def running(name, count, node):
        current = active(name)
        return (
            current
            if len(current) == count
            and all(
                r["instance"]
                and r["instance"]["worker"] == node
                and r["instance"]["observed"]["kind"] == "running"
                for r in current
            )
            else None
        )

    def shell(instance, command):
        return session.command(
            "exec", instance, "--", "/bin/busybox", "sh", "-c", command
        )

    def definition(name, port=None, stateful=False, job=False):
        path = root / f"{name}.toml"
        command = (
            SERVER
            if port
            else "while ! test -e /tmp/finish; do /bin/busybox sleep 0.1; done; echo completed"
            if job
            else "exec /bin/busybox sleep 3600"
        )
        path.write_text(
            f'name = "{name}"\nkind = "{"job" if job else "service"}"\nimage = "base"\nreplicas = {2 if port else 1}\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(command)}]\n'
            + ('failover = "replace_unreachable"\n' if not job else "")
            + (f'publish = ["127.0.0.1:{port}:8080"]\n' if port else "")
            + ('[[mounts]]\nvolume = "data"\ntarget = "/data"\n' if stateful else "")
            + '[environment]\nVALUE = "available"\n[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
            + ('host = "source"\n' if job else "")
            + (
                '[job]\nretry = "on-failure"\nmax_attempts = 3\nbackoff_ms = 100\n'
                if job
                else "[update]\ndrain_timeout_ms = 1000\nready_timeout_ms = 120000\n"
            )
        )
        return path

    def snapshot(instance):
        index = nodes.index(instance["worker"])
        return json.loads(
            (
                workers[index].root / "attempts" / instance["attempt"] / "status.json"
            ).read_bytes()
        )

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index, worker in enumerate(workers):
            grant = root / f"grant-{index}.json"
            session.command("cluster", "token", "--output", grant)
            joined = subprocess.run(
                [
                    str(cell),
                    "node",
                    "join",
                    "--state-dir",
                    str(worker.root),
                    "--enrollment-file",
                    str(grant),
                ],
                capture_output=True,
                text=True,
                check=True,
                timeout=30,
            )
            nodes.append(json.loads(joined.stdout)["node"])
        start_agent(0)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        volume = json.loads(
            session.command(
                "volume",
                "create",
                "data",
                "--node",
                nodes[0],
                "--size",
                "32MiB",
                "--json",
            )
        )
        session.command("deploy", definition("stateful", stateful=True))
        stateful = wait(lambda: running("stateful", 1, nodes[0]))[0]["instance"]
        shell(stateful["id"], "echo pinned-data > /data/marker; /bin/busybox sync")
        session.command("deploy", definition("job", job=True), "-d")
        job = wait(lambda: running("job", 1, nodes[0]))[0]["instance"]
        wait(lambda: inspect("job")["job"]["state"]["kind"] == "watching")
        port = unused_port()
        session.command("deploy", definition("web", port=port))
        original = wait(lambda: running("web", 2, nodes[0]))
        wait(lambda: fetch(port) == b"available\n")
        old_ids = {r["instance"]["id"] for r in original}
        old_vmm = [snapshot(r["instance"])["vmm"]["process"] for r in original]
        data_vmm = snapshot(stateful)["vmm"]["process"]
        job_vmm = snapshot(job)["vmm"]["process"]
        if args.older:
            publisher_path = (
                state / "publishers" / inspect("web")["workload"]["id"] / "status.json"
            )
            publisher = json.loads(publisher_path.read_bytes())["process"]
            before = inspect("job")["job"]
            with sqlite3.connect(
                f"file:{state / 'controller.db'}?mode=ro", uri=True
            ) as db:
                assert db.execute("PRAGMA user_version").fetchone()[0] == 34
            session.stop_daemon()
            replacement = session.cell.with_name("cell-next")
            shutil.copyfile(cell, replacement)
            replacement.chmod(0o700)
            replacement.replace(session.cell)
            session.start()
            wait(lambda: source_node()["availability"] == "online")
            with sqlite3.connect(
                f"file:{state / 'controller.db'}?mode=ro", uri=True
            ) as db:
                assert db.execute("PRAGMA user_version").fetchone()[0] == 35
            assert {r["instance"]["id"] for r in active("web")} == old_ids
            assert all(process(identity) for identity in [*old_vmm, data_vmm, job_vmm])
            assert (
                inspect("job")["job"]["id"] == before["id"]
                and inspect("job")["job"]["attempts"] == 1
            )
            assert "pinned-data" in shell(
                stateful["id"], "/bin/busybox cat /data/marker"
            )
            assert json.loads(publisher_path.read_bytes())["process"] == publisher
            wait(lambda: fetch(port) == b"available\n")
            checked(
                "controller_schema_34_to_35_preserves_live_replicas_volume_data_job_run_and_publisher"
            )
        start_agent(1)
        workers[0].daemon.kill()
        workers[0].daemon.wait(timeout=10)
        suspected = wait(
            lambda: (
                source_node().get("loss")
                if source_node().get("loss", {}).get("phase") == "suspected"
                else None
            )
        )
        assert {r["instance"]["id"] for r in active("web")} == old_ids
        assert all(process(identity) for identity in [*old_vmm, data_vmm, job_vmm])
        session.crash_daemon()
        session.start()
        renewed = wait(
            lambda: (
                source_node().get("loss")
                if source_node().get("loss", {}).get("phase") == "suspected"
                else None
            )
        )
        assert renewed["incident"] != suspected["incident"]
        assert {r["instance"]["id"] for r in active("web")} == old_ids
        checked(
            "controller_restart_restarts_suspicion_and_no_early_replacement_claims_live_vmm_termination"
        )

        unavailable = wait(
            lambda: (
                source_node().get("loss")
                if source_node().get("loss", {}).get("phase") == "unavailable"
                else None
            )
        )
        replacement = wait(lambda: running("web", 2, nodes[1]))
        new_ids = {r["instance"]["id"] for r in replacement}
        assert old_ids.isdisjoint(new_ids)
        retired = [
            r
            for r in inspect("web")["replicas"]
            if r["replica"]["state"]["kind"] == "retiring"
        ]
        assert {r["instance"]["id"] for r in retired} == old_ids
        assert all(
            r["replica"]["failure"]["incident"] == unavailable["incident"]
            for r in retired
        )
        assert all(process(identity) for identity in old_vmm)
        assert all(r["instance"]["observed"]["kind"] != "removed" for r in retired)
        wait(lambda: fetch(port) == b"available\n")
        checked(
            "two_stateless_replicas_restore_capacity_while_old_live_execution_remains_owned_and_reserved"
        )

        wait(lambda: inspect("job")["job"]["state"]["kind"] == "unknown")
        uncertain = inspect("job")["job"]
        assert (
            uncertain["unavailability"]["attempt"] == job["attempt"]
            and uncertain["attempts"] == 1
        )
        assert inspect("stateful")["instance"]["id"] == stateful["id"]
        assert active("stateful")[0]["replica"]["blocked"]
        assert process(data_vmm) and process(job_vmm)
        assert not (workers[1].root / "volumes" / volume["id"]).exists()
        checked(
            "volume_owner_stays_pinned_and_on_failure_job_policy_preserves_unknown_outcome_without_rerun"
        )

        requests = {r["replica"]["id"]: r["replica"]["state"] for r in retired}
        session.crash_daemon()
        session.start()
        wait(lambda: source_node().get("loss", {}).get("phase") == "unavailable")
        current = inspect("web")
        assert {r["instance"]["id"] for r in active("web")} == new_ids
        assert {
            r["replica"]["id"]: r["replica"]["state"]
            for r in current["replicas"]
            if r["replica"]["state"]["kind"] == "retiring"
        } == requests
        assert (
            inspect("job")["job"]["id"] == uncertain["id"]
            and inspect("job")["job"]["state"]["kind"] == "unknown"
        )
        checked(
            "controller_loss_preserves_replacement_selection_cleanup_requests_and_uncertain_job_incident"
        )

        start_agent(0)
        wait(lambda: source_node().get("loss") is None)
        wait(lambda: all(not process(identity) for identity in old_vmm))
        wait(
            lambda: all(
                json.loads(session.command("inspect", identity))["observed"]["kind"]
                == "removed"
                for identity in old_ids
            )
        )
        assert {r["instance"]["id"] for r in active("web")} == new_ids
        assert inspect("stateful")["instance"]["attempt"] == stateful["attempt"]
        assert "pinned-data" in shell(stateful["id"], "/bin/busybox cat /data/marker")
        assert inspect("job")["job"]["state"]["kind"] == "unknown" and process(job_vmm)
        checked(
            "reconnecting_worker_stops_superseded_services_with_proof_and_retains_stateful_and_uncertain_execution"
        )

        shell(job["id"], "echo finish > /tmp/finish")
        wait(lambda: inspect("job")["job"]["state"]["kind"] == "finished")
        finished = inspect("job")["job"]
        assert finished["id"] == uncertain["id"] and finished["attempts"] == 1
        assert (
            finished["state"]["result"]["kind"] == "exited"
            and finished["state"]["result"]["attempt"] == job["attempt"]
        )
        for name in ("job", "stateful", "web"):
            session.command("workload", "rm", name)
        session.command("volume", "rm", volume["id"])
        checked(
            "fresh_terminal_worker_facts_resolve_the_original_job_outcome_without_creating_another_attempt"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve feature evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            session.stop_daemon()
            for owner in [session, *workers]:
                for path in (owner.root / "attempts").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if value.get("vmm", {}).get("kind") == "running" and process(
                        value["vmm"]["process"]
                    ):
                        os.kill(value["vmm"]["process"]["pid"], signal.SIGTERM)
                for path in (owner.root / "publishers").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if process(value["process"]):
                        os.kill(value["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in report["processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain uncertain owned state
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
