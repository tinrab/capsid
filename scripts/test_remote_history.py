#!/usr/bin/env python3
"""Qualify bounded remote history while preserving a live VM and its private disk."""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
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
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent
COUNTER = 'n=0; if [ -e /tmp/count ]; then n=$(/bin/busybox cat /tmp/count); fi; n=$((n+1)); echo "$n" > /tmp/count; /bin/busybox sync; echo "cycle-$n"; '


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    assert len(os.sched_getaffinity(0)) >= 2, "this exercise needs two logical CPUs"
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-rh-", default_dir="/var/tmp"))
    node = root / "node"
    unpack(args.archive.resolve(), node)
    with tarfile.open(args.older) as archive:
        older_manifest = json.load(archive.extractfile("release.json"))
        older_bytes = archive.extractfile("bin/cell").read()
    assert (
        hashlib.sha256(older_bytes).hexdigest()
        == older_manifest["files"]["bin/cell"]["sha256"]
    )
    older = root / "old-cell"
    older.write_bytes(older_bytes)
    older.chmod(0o700)
    cell = node / "bin/cell"
    if args.cell:
        cell = root / "candidate-cell"
        shutil.copyfile(args.cell.resolve(), cell)
        cell.chmod(0o700)
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        cell, state, report_dir, True, node / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "w", daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker)]
    children = []
    blocker = None
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "probe_sha256": digest(args.probe),
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "one Linux kernel, enrolled mTLS worker, real Firecracker VM history collection and retained disk; no injected execution commands",
        "samples": [],
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected remote collection state did not arrive")

    def run(binary, *argv, expected=0):
        result = subprocess.run(
            [str(binary), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def query(path, sql, params=()):
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as connection:
            return connection.execute(sql, params).fetchall()

    def inspect():
        return json.loads(session.command("workload", "inspect", "retained"))

    def start_agent(legacy=False):
        binary = older if legacy else cell
        with (report_dir / f"worker-{len(children)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    ",".join(map(str, sorted(os.sched_getaffinity(0))[:2])),
                    str(binary),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        children.append(child)
        worker.daemon = child

        def online():
            assert child.poll() is None, "worker exited"
            status = worker.root / "agent-status.json"
            if not status.exists():
                return False
            saved = json.loads(status.read_bytes())
            if saved["process"]["pid"] != child.pid:
                return False
            return any(
                n["id"] == node_id
                and n["availability"] == "online"
                and n["agent"] == saved["agent"]
                for n in json.loads(session.command("cluster", "nodes", "--json"))
            )

        wait(online)
        return child

    def snapshot(attempt):
        return json.loads(
            (worker.root / "attempts" / attempt / "status.json").read_bytes()
        )

    def complete(number):
        result = json.loads(session.command("workload", "wait", "retained", "--json"))
        current = inspect()["instance"]
        assert f"cycle-{number}\n" in session.command("logs", current["id"])
        return result, current

    def retry():
        request = str(uuid.uuid4())
        result = json.loads(
            session.command(
                "workload", "retry", "retained", "--request-id", request, "-d", "--json"
            )
        )
        return request, result["job_submission"]["id"]

    def release(attempt):
        request = str(uuid.uuid4())
        action = {
            "kind": "exec",
            "argv": [
                "/bin/sh",
                "-c",
                "/bin/busybox touch /tmp/release; /bin/busybox sync",
            ],
        }
        response = subprocess.run(
            [str(args.probe.resolve()), str(worker.root), "guest"],
            input=json.dumps(
                {"attempt": attempt, "request": request, "action": action}
            ),
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert response.returncode == 0, response.stderr

    def sample():
        value = inspect()["instance"]
        identifier = value["id"]
        result = {
            "history": query(
                state / "controller.db",
                "SELECT count(*) FROM attempt_history WHERE instance=?",
                (identifier,),
            )[0][0],
            "worker_graph": query(
                worker.root / "worker.db",
                "SELECT count(*) FROM execution_attempts WHERE instance=?",
                (identifier,),
            )[0][0],
            "heavy_records": query(
                worker.root / "worker.db",
                "SELECT count(*) FROM attempts WHERE json_extract(record,'$.instance')=?",
                (identifier,),
            )[0][0],
            "directories": len(list((worker.root / "attempts").glob("*/status.json"))),
            "retired": query(
                worker.root / "worker.db",
                "SELECT count(*) FROM execution_retired_attempts WHERE instance=?",
                (identifier,),
            )[0][0],
            "pruned": value["pruned_attempts"],
        }
        return result

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        node_id = json.loads(
            run(
                older,
                "node",
                "join",
                "--state-dir",
                worker.root,
                "--enrollment-file",
                grant,
            ).stdout
        )["node"]
        legacy = start_agent(legacy=True)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        definition = root / "retained.toml"
        command = (
            COUNTER
            + 'if [ "$n" -eq 17 ]; then while [ ! -e /tmp/release ]; do /bin/busybox sleep 0.1; done; /bin/busybox sleep 1; fi; exit 0'
        )
        definition.write_text(
            f'name = "retained"\nkind = "job"\nimage = "base"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = ["-c",{json.dumps(command)}]\n[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n[placement]\nmode = "cluster"\n'
        )
        session.command("deploy", definition, "-d")
        first_result, first = complete(1)
        requests = []
        for number in range(2, 17):
            requests.append(retry())
            complete(number)
        checked(
            "preceding_agent_preserves_one_instance_disk_and_counter_through_sixteen_real_job_executions"
        )
        requests.append(retry())
        live = wait(
            lambda: (
                value
                if (value := inspect())["instance"]["observed"]["kind"] == "running"
                else None
            )
        )["instance"]
        current = snapshot(live["attempt"])
        vmm = current["vmm"]["process"]
        private = worker.root / "instances" / live["id"] / "private.ext4"
        inode = private.stat().st_ino
        wait(
            lambda: (
                "cycle-17"
                in bytes(
                    json.loads(
                        (
                            worker.root
                            / "attempts"
                            / live["attempt"]
                            / "application-log.json"
                        ).read_bytes()
                    )["bytes"]
                ).decode()
            )
        )
        assert (
            query(
                state / "controller.db",
                "SELECT count(*) FROM attempt_history WHERE instance=?",
                (live["id"],),
            )[0][0]
            == 16
        )
        jail = worker.root / "jails/firecracker"
        jail.mkdir(mode=0o700, parents=True, exist_ok=True)
        blocker = jail / first["attempt"]
        blocker.write_text("deliberate collection obstruction")
        blocker.chmod(0o600)
        session.command(
            "run",
            "-d",
            "--node",
            node_id,
            "--name",
            "companion",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            "while :; do sleep 1; done",
        )
        companion = session.inspect("companion")
        companion_process = snapshot(companion["attempt"])["vmm"]["process"]
        legacy.terminate()
        legacy.wait(timeout=15)
        agent = start_agent()
        wait(
            lambda: any(
                first["attempt"] in json.loads(row[0]).get("collect", [])
                for row in query(
                    worker.root / "worker.db", "SELECT record FROM execution_intents"
                )
            )
        )
        wait(lambda: not (worker.root / "attempts" / first["attempt"]).exists())
        assert blocker.exists() and inspect()["instance"].get("pruned_attempts", 0) == 0
        checked(
            "upgrade_accepts_a_durable_collection_grant_but_a_filesystem_error_keeps_controller_history_and_ownership_proof"
        )
        start = time.monotonic()
        session.command("stop", "companion")
        assert time.monotonic() - start < 15
        session.command("rm", "companion")
        assert not process(companion_process)
        assert (
            process(vmm)
            and snapshot(live["attempt"])["vmm"]["process"] == vmm
            and private.stat().st_ino == inode
        )
        checked(
            "blocked_history_collection_does_not_block_another_vm_stop_or_change_the_running_job_or_its_disk"
        )
        agent.kill()
        agent.wait(timeout=10)
        session.crash_daemon()
        assert process(vmm)
        for suffix in ["", "-wal", "-shm"]:
            (state / f"controller.db{suffix}").unlink(missing_ok=True)
        session.start()
        assert inspect()["instance"].get("pruned_attempts", 0) == 0
        blocker.unlink()
        agent = start_agent()
        wait(lambda: inspect()["instance"].get("pruned_attempts", 0) == 1)
        wait(
            lambda: (
                not query(
                    worker.root / "worker.db",
                    "SELECT 1 FROM attempts WHERE id=?",
                    (first["attempt"],),
                )
            )
        )
        assert (
            process(vmm)
            and snapshot(live["attempt"])["vmm"]["process"] == vmm
            and private.stat().st_ino == inode
        )
        assert "cycle-1\n" in session.command(
            "logs", live["id"], "--attempt", first["attempt"]
        )
        checked(
            "agent_crash_and_lost_controller_projection_resume_collection_only_after_durable_resource_removal_and_preserve_live_execution"
        )
        release(live["attempt"])
        complete(17)
        for number in range(18, 41):
            requests.append(retry())
            complete(number)
            wait(
                lambda: (
                    sample()["history"] < 16
                    and sample()["worker_graph"] <= 16
                    and sample()["heavy_records"] <= 16
                )
            )
            value = sample()
            assert value["directories"] <= 16
            report["samples"].append({"cycle": number, **value})
        last = inspect()["instance"]
        assert last["id"] == first["id"] and last["worker"] == node_id
        final = sample()
        assert final["pruned"] == 24 and final["retired"] == 24
        checked(
            "forty_real_executions_keep_fifteen_predecessors_and_bounded_attempt_files_graph_and_runtime_records_with_retired_identity_tombstones"
        )
        old_request, old_run = requests[0]
        replay = json.loads(
            session.command(
                "workload",
                "retry",
                "retained",
                "--request-id",
                old_request,
                "-d",
                "--json",
            )
        )
        assert (
            replay["job_submission"]["id"] == old_run
            and inspect()["instance"]["attempt"] == last["attempt"]
        )
        assert (
            json.loads(
                session.command(
                    "workload",
                    "wait",
                    "retained",
                    "--run",
                    first_result["id"],
                    "--json",
                )
            )["id"]
            == first_result["id"]
        )
        checked(
            "pruned_internal_attempt_receipts_preserve_operator_retry_replay_and_earlier_finite_run_results"
        )
        workload = inspect()["workload"]["id"]
        session.command("workload", "rm", "retained")
        assert (
            json.loads(session.command("workload", "inspect", workload))["workload"][
                "state"
            ]["kind"]
            == "removed"
        )
        assert not private.exists() and not list(
            (worker.root / "attempts").glob("*/status.json")
        )
        assert "cycle-1\n" in session.command(
            "logs", first["id"], "--attempt", first["attempt"]
        )
        assert not (worker.root / "controller.db").exists()
        checked(
            "final_removal_collects_every_remaining_remote_disk_and_attempt_while_retained_completion_output_survives"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure and owned execution evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in children:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            if blocker and blocker.exists() and blocker.is_file():
                blocker.unlink()
            for path in (worker.root / "attempts").glob("*/status.json"):
                saved = json.loads(path.read_bytes())
                if saved.get("vmm", {}).get("kind") == "running" and process(
                    saved["vmm"]["process"]
                ):
                    os.kill(saved["vmm"]["process"]["pid"], 15)
            wait(
                lambda: all(
                    not process(json.loads(p.read_bytes())["supervisor"])
                    for p in (worker.root / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
            session.stop_daemon()
            report["processes"] = [p for observer in observers for p in observer.stop()]
            assert all(not process(p) for p in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain ownership
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
