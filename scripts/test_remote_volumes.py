#!/usr/bin/env python3
"""Qualify worker-owned volumes through the real CLI, mTLS, and Firecracker."""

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
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument(
        "--older",
        type=Path,
        help="genuine pre-volume controller archive with worker journal 20",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-remote-volumes-", default_dir="/var/tmp"))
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
            assert manifest["state_versions"]["controller"] < 33
            assert manifest["state_versions"]["worker"] == 20
            previous = archive.extractfile("bin/cell").read()
        preceding = root / "preceding-cell"
        preceding.write_bytes(previous)
        preceding.chmod(0o700)
        session.cell.write_bytes(previous)
        assert digest(session.cell) == manifest["files"]["bin/cell"]["sha256"]
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    observers = [NodeObserver(session), *[NodeObserver(worker) for worker in workers]]
    agents = []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "older_archive_sha256": digest(args.older) if args.older else None,
        "actual_separate_machine": False,
        "scope": "one Linux kernel; real CLI, mTLS, disk formatter and Firecracker; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected remote volume state did not arrive")

    def start_agent(index, legacy=False):
        worker = workers[index]
        with (output / f"agent-{index}-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(preceding if legacy else cell),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        agents.append(child)
        worker.daemon = child

        def online():
            assert child.poll() is None, "worker exited"
            status = worker.root / "agent-status.json"
            if not status.exists():
                return False
            record = json.loads(status.read_bytes())
            return record["process"]["pid"] == child.pid and any(
                node["id"] == nodes[index]
                and node["availability"] == "online"
                and node["agent"] == record["agent"]
                for node in json.loads(session.command("cluster", "nodes", "--json"))
            )

        wait(online)
        return child

    def inspect(name):
        return json.loads(session.command("inspect", name))

    def run(name, node, volume="data"):
        return session.command(
            "run",
            "-d",
            "--node",
            node,
            "--name",
            name,
            "--prepared",
            REPO / "fixtures/hello/prepared.json",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "--mount",
            f"volume={volume},target=/data",
            "--",
            "/bin/busybox",
            "sleep",
            "3600",
        )

    def shell(name, command):
        return session.command("exec", name, "--", "/bin/busybox", "sh", "-c", command)

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        nodes = []
        for index, worker in enumerate(workers):
            grant = root / f"grant-{index}.json"
            session.command("cluster", "token", "--output", grant)
            joined = subprocess.run(
                [
                    str(preceding if args.older and index == 0 else cell),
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
            start_agent(index, legacy=bool(args.older and index == 0))

        if args.older:
            session.command(
                "run",
                "-d",
                "--node",
                nodes[1],
                "--name",
                "legacy",
                "--prepared",
                REPO / "fixtures/hello/prepared.json",
                "--memory-mib",
                "128",
                "--writable-mib",
                "32",
                "--",
                "/bin/busybox",
                "sleep",
                "3600",
            )
            before = inspect("legacy")
            shell("legacy", "/bin/busybox true")
            checked(
                "new_worker_executes_ordinary_workloads_against_genuine_pre_volume_controller"
            )
            session.stop_daemon()
            shutil.copyfile(cell, session.cell)
            session.start()
            wait(
                lambda: all(
                    any(
                        node["id"] == wanted and node["availability"] == "online"
                        for node in json.loads(
                            session.command("cluster", "nodes", "--json")
                        )
                    )
                    for wanted in nodes
                )
            )
            assert inspect("legacy")["attempt"] == before["attempt"]
            shell("legacy", "/bin/busybox true")
            session.command("stop", "legacy")
            session.command("rm", "legacy")
            checked(
                "controller_schema_upgrade_preserves_existing_worker_execution_before_volume_negotiation"
            )

            # The other node is still running the genuine preceding worker.
            with sqlite3.connect(workers[0].root / "worker.db") as db:
                assert db.execute("PRAGMA user_version").fetchone()[0] == 20
            denied = session.execute(
                "volume",
                "create",
                "unsupported",
                "--node",
                nodes[0],
                "--size",
                "32MiB",
                expected=1,
            )
            assert "volume support" in denied.stderr, denied.stderr
            session.command(
                "run",
                "-d",
                "--node",
                nodes[0],
                "--name",
                "upgrading",
                "--prepared",
                REPO / "fixtures/hello/prepared.json",
                "--memory-mib",
                "128",
                "--writable-mib",
                "32",
                "--",
                "/bin/busybox",
                "sleep",
                "3600",
            )
            shell("upgrading", "echo journal-migration > /tmp/marker")
            before = inspect("upgrading")
            status = json.loads(
                (
                    workers[0].root / "attempts" / before["attempt"] / "status.json"
                ).read_bytes()
            )
            vmm = status["vmm"]["process"]
            workers[0].daemon.terminate()
            workers[0].daemon.wait(timeout=15)
            start_agent(0)
            with sqlite3.connect(workers[0].root / "worker.db") as db:
                assert db.execute("PRAGMA user_version").fetchone()[0] == 21
            assert inspect("upgrading")["attempt"] == before["attempt"] and process(vmm)
            assert "journal-migration" in shell(
                "upgrading", "/bin/busybox cat /tmp/marker"
            )
            workers[0].daemon.terminate()
            workers[0].daemon.wait(timeout=15)
            refused = subprocess.run(
                [
                    str(preceding),
                    "worker",
                    "--state-dir",
                    str(workers[0].root),
                    "--diagnostic-unjailed",
                ],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            assert (
                refused.returncode != 0
                and "unsupported database schema 21" in refused.stderr
            ), refused.stderr
            assert process(vmm)
            start_agent(0)
            assert inspect("upgrading")["attempt"] == before["attempt"]
            assert "journal-migration" in shell(
                "upgrading", "/bin/busybox cat /tmp/marker"
            )
            session.command("stop", "upgrading")
            session.command("rm", "upgrading")
            checked(
                "enrolled_worker_journal_upgrade_preserves_vm_and_data_and_older_agent_is_fenced"
            )

        request = str(uuid.uuid4())
        create = (
            "volume",
            "create",
            "data",
            "--node",
            nodes[0],
            "--size",
            "32MiB",
            "--request-id",
            request,
            "--json",
        )
        volume = json.loads(session.command(*create))
        assert volume["worker"] == nodes[0] and volume["state"]["kind"] == "ready"
        backing = workers[0].root / "volumes" / volume["id"] / "data.ext4"
        assert backing.is_file()
        assert not (state / "volumes" / volume["id"]).exists()
        assert not (workers[1].root / "volumes" / volume["id"]).exists()
        identity = backing.stat().st_ino
        assert json.loads(session.command(*create))["id"] == volume["id"]
        session.execute(
            "volume",
            "create",
            "data",
            "--node",
            nodes[1],
            "--size",
            "32MiB",
            "--request-id",
            request,
            expected=1,
        )
        checked("provisioning_is_worker_local_and_creation_replay_binds_storage_node")

        result = session.execute(
            "run",
            "-d",
            "--node",
            nodes[1],
            "--name",
            "wrong-node",
            "--prepared",
            REPO / "fixtures/hello/prepared.json",
            "--mount",
            "volume=data,target=/data",
            "--",
            "/bin/busybox",
            "sleep",
            "3600",
            expected=1,
        )
        assert "different node" in result.stderr, result.stderr
        run("writer", nodes[0])
        shell("writer", "echo persistent-volume > /data/marker; /bin/busybox sync")
        assert "persistent-volume" in shell("writer", "/bin/busybox cat /data/marker")
        session.execute("volume", "rm", "data", expected=1)
        checked("wrong_node_is_refused_and_real_guest_writes_pin_deletion")

        live = inspect("writer")
        workers[0].daemon.kill()
        workers[0].daemon.wait(timeout=10)
        session.daemon.kill()
        session.daemon.wait(timeout=10)
        session.start()
        start_agent(0)
        assert inspect("writer")["attempt"] == live["attempt"]
        assert "persistent-volume" in shell("writer", "/bin/busybox cat /data/marker")
        assert backing.stat().st_ino == identity
        checked("agent_and_controller_loss_preserve_vm_attempt_disk_identity_and_data")

        session.command("stop", "writer")
        session.execute("volume", "rm", "data", expected=1)
        session.command("rm", "writer")
        run("replacement", nodes[0])
        assert "persistent-volume" in shell(
            "replacement", "/bin/busybox cat /data/marker"
        )
        session.command("stop", "replacement")
        session.command("rm", "replacement")
        checked("instance_removal_retains_volume_data_for_a_new_instance")

        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        definition = root / "storage.toml"
        definition.write_text("""name = "storage"
kind = "service"
image = "base"
egress = "none"
entrypoint = "/bin/busybox"
command = ["sleep", "3600"]
[[mounts]]
volume = "data"
target = "/data"
[resources]
cpu = 1
memory = "128MiB"
writable = "32MiB"
[placement]
mode = "cluster"
""")
        session.command("deploy", definition)
        workload = json.loads(session.command("workload", "inspect", "storage"))
        placed = workload["instance"]
        assert placed["worker"] == nodes[0], workload
        assert "persistent-volume" in shell(
            placed["spec"]["name"], "/bin/busybox cat /data/marker"
        )
        session.command("workload", "rm", "storage")
        checked(
            "cluster_service_placement_uses_the_volume_owner_among_two_online_workers"
        )

        workers[0].daemon.terminate()
        workers[0].daemon.wait(timeout=15)
        connection = session.send(
            f"/v1/volumes/{volume['id']}/remove", {"request_id": str(uuid.uuid4())}
        )
        try:
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200, body
            assert json.loads(body)["state"]["kind"] == "deleting", body
        finally:
            connection.close()
        session.crash_daemon()
        session.start()
        assert backing.exists()
        assert (
            json.loads(session.command("volume", "inspect", volume["id"]))["volume"][
                "state"
            ]["kind"]
            == "deleting"
        )
        start_agent(0)
        session.command("volume", "rm", volume["id"])
        assert not backing.parent.exists()
        removed = json.loads(session.command("volume", "inspect", volume["id"]))[
            "volume"
        ]
        assert removed["state"]["kind"] == "removed"
        replay = session.execute(*create, expected=1)
        assert "original request cannot create a replacement" in replay.stderr
        fresh = json.loads(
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
        assert fresh["id"] != volume["id"]
        run("fresh", nodes[0])
        shell("fresh", "test ! -e /data/marker")
        session.command("stop", "fresh")
        session.command("rm", "fresh")
        session.command("volume", "rm", "data")
        checked(
            "deletion_waits_for_worker_proof_and_name_reuse_gets_a_new_empty_identity"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain the failure evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            for worker in workers:
                for path in (worker.root / "attempts").glob("*/status.json"):
                    saved = json.loads(path.read_bytes())
                    if saved.get("vmm", {}).get("kind") == "running" and process(
                        saved["vmm"]["process"]
                    ):
                        os.kill(saved["vmm"]["process"]["pid"], signal.SIGTERM)
            wait(
                lambda: all(
                    not process(json.loads(path.read_bytes())["supervisor"])
                    for worker in workers
                    for path in (worker.root / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
            session.stop_daemon()
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            assert all(not process(identity) for identity in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain any uncertain owned resources
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
