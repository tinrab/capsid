#!/usr/bin/env python3
"""Verify offline inventory against a surviving enrolled-worker VM."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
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
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--reproduce-gap", action="store_true")
    parser.add_argument("--volumes", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-ri-", default_dir="/var/tmp"))
    package, state, worker = [root / name for name in ["node", "s", "w"]]
    unpack(args.archive.resolve(), package)
    cell = (args.cell or package / "bin/cell").resolve()
    state.mkdir(mode=0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
        MKE2FS_CONFIG=str(package / "share/cell/mke2fs.conf"),
    )
    source = CliSession(
        cell, state, output, True, package / "share/cell/guests/builder.json"
    )
    worker_cell = root / "worker-cell"
    shutil.copyfile(cell, worker_cell)
    worker_cell.chmod(0o700)
    owner = SimpleNamespace(root=worker, daemon=None)
    observers = [NodeObserver(source), NodeObserver(owner)]
    children = []
    report = {
        "result": "failed",
        "checks": [],
        "inventories": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(source.cell),
        "worker_cell_sha256": digest(worker_cell),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "baseline_gap": args.reproduce_gap,
        "volume_inventory": args.volumes,
        "actual_separate_machine": False,
        "scope": "one kernel; independent controller and enrolled worker roots; actual mTLS and Firecracker; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print("PASS: " + label, flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.1)
        raise TimeoutError("expected remote recovery state did not arrive")

    def start_worker():
        with (output / f"worker-{len(children)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(worker_cell),
                    "worker",
                    "--state-dir",
                    str(worker),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        owner.daemon = child
        children.append(child)
        wait(
            lambda: any(
                n["id"] == worker_id
                and n["availability"] == "online"
                and n["agent"]
                == json.loads((worker / "agent-status.json").read_text())["agent"]
                for n in json.loads(source.command("cluster", "nodes", "--json"))
            )
        )
        return child

    def inventory():
        # Empty WAL and SHM entries are SQLite reader coordination, not data.
        before = {
            p.name: digest(p)
            for p in state.glob("*.db*")
            if p.is_file()
            and not p.name.endswith("-shm")
            and not (p.name.endswith("-wal") and p.stat().st_size == 0)
        }
        result = subprocess.run(
            [str(source.cell), "recovery", "inspect", "--state-dir", str(state)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert result.returncode in {0, 1}, result.stderr
        value = json.loads(result.stdout)
        after = {
            p.name: digest(p)
            for p in state.glob("*.db*")
            if p.is_file()
            and not p.name.endswith("-shm")
            and not (p.name.endswith("-wal") and p.stat().st_size == 0)
        }
        if before != after:
            report["inventory_file_changes"] = {
                name: {"before": before.get(name), "after": after.get(name)}
                for name in before.keys() | after.keys()
                if before.get(name) != after.get(name)
            }
        assert before == after, report.get("inventory_file_changes")
        report["inventories"].append(value)
        return value

    try:
        source.start()
        source.initialize_cluster(f"127.0.0.1:{unused_port()}")
        grant = root / "grant.json"
        source.command("cluster", "token", "--output", grant)
        result = subprocess.run(
            [
                str(source.cell),
                "node",
                "join",
                "--state-dir",
                str(worker),
                "--enrollment-file",
                str(grant),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        worker_id = json.loads(result.stdout)["node"]
        grant.unlink()
        agent = start_worker()
        source.command("image", "import", REPO / "fixtures/oci/hello", "--name", "base")
        source.command(
            "run",
            "-d",
            "--node",
            worker_id,
            "--name",
            "remote",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "-c",
            "echo once >> /tmp/boots; while :; do /bin/busybox sleep 1; done",
        )
        instance = wait(
            lambda: (
                value
                if (value := source.inspect("remote"))["observed"]["kind"] == "running"
                else None
            )
        )
        vmm = json.loads(
            (worker / "attempts" / instance["attempt"] / "status.json").read_text()
        )["vmm"]["process"]
        report["worker"], report["instance"], report["vmm"] = (
            worker_id,
            instance["id"],
            vmm,
        )
        assert not list((state / "attempts").glob("*/status.json"))
        source.stop_daemon()
        first = inventory()
        assert process(vmm)

        def remote_blocked(value):
            return not value["quiescent"] and any(
                b["kind"] == "remote_execution"
                and b["instance"] == instance["id"]
                and b["attempt"] == instance["attempt"]
                and b["node"] == worker_id
                for b in value["blockers"]
            )

        if args.reproduce_gap:
            assert first["quiescent"] and not first["blockers"], first
            checked(
                "reproduced_local_inventory_claiming_quiescence_while_a_remote_worker_vm_still_executes"
            )
            source.start()
            source.command("stop", "remote")
        else:
            assert first["schema_version"] >= 2 and remote_blocked(first), first
            checked(
                "offline_inventory_reports_remote_execution_without_local_attempts_or_database_mutation"
            )
            agent.kill()
            agent.wait(timeout=10)
            assert remote_blocked(inventory()) and process(vmm)
            checked("loss_of_the_remote_agent_does_not_establish_remote_termination")
            source.start()
            connection = source.send(
                f"/v1/instances/{instance['id']}/stop",
                {"request_id": str(uuid.uuid4())},
            )
            response = connection.getresponse()
            assert response.status in {200, 202}, response.read()
            response.read()
            connection.close()
            source.stop_daemon()
            assert remote_blocked(inventory()) and process(vmm)
            checked(
                "accepted_stop_without_worker_termination_proof_remains_a_recovery_blocker"
            )
            source.start()
            start_worker()
            wait(lambda: source.inspect("remote")["observed"]["kind"] == "stopped")
            wait(lambda: not process(vmm))
            source.stop_daemon()
            stopped = inventory()
            assert stopped["quiescent"] and len(stopped["remote_instances"]) == 1, (
                stopped
            )
            dependency = stopped["remote_instances"][0]
            assert (
                dependency["node"] == worker_id
                and dependency["instance"] == instance["id"]
            )
            assert (
                dependency["cleanup"] == "termination_confirmed"
                and stopped["disks"] == 0
            )
            checked(
                "accepted_remote_termination_allows_quiescence_while_retaining_a_separate_remote_disk_dependency"
            )
            source.start()
        source.command("rm", "remote")
        wait(lambda: not process(vmm))
        source.stop_daemon()
        assert inventory()["quiescent"]
        checked(
            "confirmed_remote_removal_clears_execution_ownership_and_preserves_offline_read_only_inventory"
        )
        if args.volumes:
            source.start()
            wait(
                lambda: any(
                    n["id"] == worker_id and n["availability"] == "online"
                    for n in json.loads(source.command("cluster", "nodes", "--json"))
                )
            )
            volume = json.loads(
                source.command(
                    "volume",
                    "create",
                    "retained",
                    "--node",
                    worker_id,
                    "--size",
                    "32MiB",
                    "--json",
                )
            )
            backing = worker / "volumes" / volume["id"] / "data.ext4"
            assert backing.is_file() and not (state / "volumes" / volume["id"]).exists()
            backing_sha = digest(backing)
            report["volume"] = volume
            report["volume_backing_sha256"] = backing_sha
            source.stop_daemon()
            ready = inventory()
            dependencies = ready.get("remote_volumes", [])
            assert (
                ready["quiescent"]
                and ready["disks"] == 0
                and not ready["remote_instances"]
            ), ready
            assert ready["schema_version"] == 3 and len(dependencies) == 1, ready
            assert dependencies[0] == {
                "node": worker_id,
                "volume": volume["id"],
                "attempt": volume["attempt"],
                "state": {"kind": "ready"},
            }, dependencies
            assert digest(backing) == backing_sha
            checked(
                "unattached_ready_remote_volume_is_a_separate_backup_dependency_without_local_disk_files_or_mutation"
            )
            source.start()
            wait(
                lambda: any(
                    n["id"] == worker_id and n["availability"] == "online"
                    for n in json.loads(source.command("cluster", "nodes", "--json"))
                )
            )
            os.kill(owner.daemon.pid, signal.SIGSTOP)
            connection = source.send(
                "/v1/volumes",
                {
                    "worker": worker_id,
                    "request_id": str(uuid.uuid4()),
                    "spec": {"name": "pending", "size_mib": 32, "uid": 0, "gid": 0},
                },
            )
            response = connection.getresponse()
            body = response.read()
            connection.close()
            assert response.status == 200, body
            pending = json.loads(body)
            report["pending_volume"] = pending
            assert pending["state"]["kind"] == "creating", pending
            owner.daemon.kill()
            owner.daemon.wait(timeout=10)
            source.stop_daemon()
            creating = inventory()
            assert not creating["quiescent"] and any(
                b["kind"] == "remote_volume"
                and b["volume"] == pending["id"]
                and b["node"] == worker_id
                for b in creating["blockers"]
            ), creating
            assert not (worker / "volumes" / pending["id"]).exists()
            checked(
                "unacknowledged_remote_provisioning_blocks_quiescence_before_any_worker_disk_exists"
            )
            source.start()
            connection = source.send(
                f"/v1/volumes/{volume['id']}/remove", {"request_id": str(uuid.uuid4())}
            )
            response = connection.getresponse()
            body = response.read()
            connection.close()
            assert (
                response.status == 200
                and json.loads(body)["state"]["kind"] == "deleting"
            ), body
            source.stop_daemon()
            deleting = inventory()
            blocked = {
                b["volume"]
                for b in deleting["blockers"]
                if b["kind"] == "remote_volume" and b["node"] == worker_id
            }
            assert not deleting["quiescent"] and blocked == {
                pending["id"],
                volume["id"],
            }, deleting
            assert digest(backing) == backing_sha
            checked(
                "accepted_remote_deletion_remains_blocked_and_preserves_the_worker_disk_while_its_agent_is_down"
            )
            source.start()
            start_worker()
            wait(
                lambda: (
                    json.loads(source.command("volume", "inspect", volume["id"]))[
                        "volume"
                    ]["state"]["kind"]
                    == "removed"
                )
            )
            wait(
                lambda: (
                    json.loads(source.command("volume", "inspect", pending["id"]))[
                        "volume"
                    ]["state"]["kind"]
                    == "ready"
                )
            )
            assert (
                not backing.exists()
                and (worker / "volumes" / pending["id"] / "data.ext4").is_file()
            )
            source.stop_daemon()
            settled = inventory()
            assert settled["quiescent"] and [
                v["volume"] for v in settled["remote_volumes"]
            ] == [pending["id"]], settled
            checked(
                "accepted_worker_receipts_clear_deleted_storage_and_retain_the_new_ready_volume_dependency"
            )
            source.start()
            source.command("volume", "rm", pending["id"])
            source.stop_daemon()
            final = inventory()
            assert final["quiescent"] and not final["remote_volumes"], final
            checked(
                "confirmed_remote_volume_removal_clears_the_final_backup_dependency"
            )
        report["result"] = "reproduced" if args.reproduce_gap else "pass"
    except Exception:  # noqa: BLE001 - retain original failure and owned cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in children:
                if child.poll() is None:
                    os.kill(child.pid, signal.SIGCONT)
                    child.terminate()
                    child.wait(timeout=20)
            source.stop_daemon()
            for path in (worker / "attempts").glob("*/status.json"):
                value = json.loads(path.read_text())
                for record in [
                    value["supervisor"],
                    *(
                        [value["vmm"]["process"]]
                        if value.get("vmm", {}).get("kind") == "running"
                        else []
                    ),
                ]:
                    if process(record):
                        os.kill(record["pid"], signal.SIGTERM)
            report["processes"] = [p for observer in observers for p in observer.stop()]
            wait(lambda: all(not process(p) for p in report["processes"]), timeout=30)
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain ownership
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] not in {"pass", "reproduced"}:
        print(report.get("error", report.get("cleanup_error", "failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
