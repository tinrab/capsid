#!/usr/bin/env python3
"""Exercise placed finite jobs, retained attempts, and uncertain worker ownership."""

import argparse
import hashlib
import json
import os
import shutil
import signal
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
COUNTER = 'n=0; if [ -e /tmp/count ]; then n=$(/bin/busybox cat /tmp/count); fi; n=$((n+1)); echo "$n" > /tmp/count; /bin/busybox sync; echo "attempt-$n"; '
LOOP = "while :; do sleep 1; done"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-rj-", default_dir="/var/tmp"))
    node = root / "node"
    unpack(args.archive.resolve(), node)
    with tarfile.open(args.older) as archive:
        previous = json.load(archive.extractfile("release.json"))
        older_bytes = archive.extractfile("bin/cell").read()
    assert (
        hashlib.sha256(older_bytes).hexdigest()
        == previous["files"]["bin/cell"]["sha256"]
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
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    observers = [NodeObserver(s) for s in [session, *workers]]
    children = []
    ids = []
    cpus = sorted(os.sched_getaffinity(0))
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "two enrolled worker profiles and real mTLS/KVM on one Linux kernel; no cross-host qualification",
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
        raise TimeoutError("expected remote job state did not arrive")

    def run(binary, *argv, expected=0):
        result = subprocess.run(
            [str(binary), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def enroll(index):
        grant = root / f"grant-{index}.json"
        session.command("cluster", "token", "--output", grant)
        return json.loads(
            run(
                older if index == 0 else cell,
                "node",
                "join",
                "--state-dir",
                workers[index].root,
                "--enrollment-file",
                grant,
            ).stdout
        )["node"]

    def start_agent(index, legacy=False):
        binary = older if legacy else cell
        worker = workers[index]
        with (report_dir / f"worker-{index}-{len(children)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    str(cpus[index % len(cpus)]),
                    str(binary),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                    "--label",
                    "pool=compute",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        children.append(child)
        worker.daemon = child

        def online():
            assert child.poll() is None, f"worker {index} exited"
            status = worker.root / "agent-status.json"
            if not status.exists():
                return False
            saved = json.loads(status.read_bytes())
            if saved["process"]["pid"] != child.pid:
                return False
            return any(
                n["id"] == ids[index]
                and n["availability"] == "online"
                and n["agent"] == saved["agent"]
                for n in json.loads(session.command("cluster", "nodes", "--json"))
            )

        wait(online)
        return child

    def inspect(name):
        return json.loads(session.command("workload", "inspect", name))

    def job_state(name, kind):
        value = inspect(name)
        return value if value["job"]["state"]["kind"] == kind else None

    def running(name):
        value = inspect(name)
        if value["job"]["state"]["kind"] == "finished":
            raise RuntimeError(
                f"{name} finished before the running-state observation: {value['job']['state']}"
            )
        return (
            value
            if value.get("instance")
            and value["instance"]["observed"]["kind"] == "running"
            else None
        )

    def snapshot(instance):
        return json.loads(
            (
                workers[ids.index(instance["worker"])].root
                / "attempts"
                / instance["attempt"]
                / "status.json"
            ).read_bytes()
        )

    def definition(name, command, settings=""):
        file = root / f"{name}.toml"
        file.write_text(f"""name = {json.dumps(name)}
kind = "job"
image = "base"
egress = "none"
entrypoint = "/bin/sh"
command = ["-c", {json.dumps(command)}]
[resources]
cpu = 1
memory = "128MiB"
writable = "32MiB"
[placement]
mode = "cluster"
[placement.labels]
pool = "compute"
[job]
{settings}
""")
        return file

    def result(name, expected=0, identity=None):
        return json.loads(
            session.command(
                "workload",
                "wait",
                name,
                "--json",
                *(["--run", identity] if identity else []),
                expected=expected,
            )
        )

    def remove(name):
        identity = inspect(name)["workload"]["id"]
        session.command("workload", "rm", name)
        assert inspect(identity)["workload"]["state"]["kind"] == "removed"
        return identity

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        ids.append(enroll(0))
        legacy = start_agent(0, legacy=True)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        request = str(uuid.uuid4())
        file = definition(
            "uncertain",
            COUNTER + 'if [ "$n" -ge 2 ]; then exit 0; fi; ' + LOOP,
            'retry = "on-failure"\nmax_attempts = 3\nbackoff_ms = 100',
        )
        session.command("deploy", file, "-d", "--request-id", request)
        blocked = wait(
            lambda: (
                value
                if (value := inspect("uncertain"))["replicas"][0]["replica"].get(
                    "blocked"
                )
                else None
            )
        )
        assert blocked["instance"] is None
        assert not list((workers[0].root / "attempts").glob("*/launch.intent"))
        checked(
            "preceding_agent_without_job_capability_keeps_the_declaration_pending_without_any_launch"
        )
        legacy.terminate()
        legacy.wait(timeout=15)
        agent = start_agent(0)
        first = wait(lambda: running("uncertain"))["instance"]
        first_snapshot = snapshot(first)
        owned = first_snapshot["vmm"]["process"]
        wait(
            lambda: (
                "attempt-1"
                in bytes(
                    json.loads(
                        (
                            workers[0].root
                            / "attempts"
                            / first["attempt"]
                            / "application-log.json"
                        ).read_bytes()
                    )["bytes"]
                ).decode()
            )
        )
        assert not (state / "attempts" / first["attempt"]).exists()
        checked(
            "job_placement_resumes_after_agent_upgrade_and_uses_authenticated_image_transfer"
        )
        ids.append(enroll(1))
        start_agent(1)
        session.crash_daemon()
        assert process(owned)
        session.start()
        session.command("deploy", file, "-d", "--request-id", request)
        assert (
            inspect("uncertain")["instance"]["attempt"] == first["attempt"]
            and snapshot(first)["vmm"]["process"] == owned
        )
        checked(
            "controller_loss_and_deployment_replay_preserve_the_original_job_and_actual_vm"
        )
        agent.kill()
        agent.wait(timeout=10)
        refused = run(
            older,
            "worker",
            "--state-dir",
            workers[0].root,
            "--diagnostic-unjailed",
            expected=1,
        )
        assert "unsupported database schema" in refused.stderr and process(owned)
        agent = start_agent(0)
        assert snapshot(first)["vmm"]["process"] == owned
        checked(
            "agent_loss_preserves_execution_and_preceding_worker_refuses_the_new_journal_before_touching_the_vm"
        )
        supervisor = snapshot(first)["supervisor"]
        assert process(supervisor)
        os.kill(supervisor["pid"], signal.SIGKILL)
        unknown = wait(lambda: job_state("uncertain", "unknown"))["job"]
        assert result("uncertain", expected=125)["id"] == unknown["id"]
        assert process(owned) and inspect("uncertain")["job"]["attempts"] == 1
        assert (
            "allow-unknown"
            in session.execute("workload", "retry", "uncertain", expected=1).stderr
        )
        assert inspect("uncertain")["instance"]["worker"] == first["worker"]
        checked(
            "uncertain_remote_execution_never_autoretries_or_moves_to_another_available_worker"
        )
        retry_id = str(uuid.uuid4())
        connection = session.send(
            "/v1/workloads/uncertain/retry",
            {"request_id": retry_id, "allow_unknown": True},
        )
        assert connection.getresponse().status == 200
        connection.close()
        retried = json.loads(
            session.command(
                "workload",
                "retry",
                "uncertain",
                "--allow-unknown",
                "--request-id",
                retry_id,
                "-d",
                "--json",
            )
        )
        second = result("uncertain")
        current = inspect("uncertain")["instance"]
        assert (
            second["id"] == retried["job_submission"]["id"]
            and current["worker"] == first["worker"]
        )
        assert not process(owned) and current["attempt"] != first["attempt"]
        assert "attempt-2" in session.command("logs", current["id"])
        assert "attempt-1" in session.command(
            "logs", current["id"], "--attempt", first["attempt"]
        )
        assert (
            result("uncertain", expected=125, identity=unknown["id"])["state"]["kind"]
            == "unknown"
        )
        checked(
            "acknowledged_lost_response_retry_fences_the_surviving_vm_keeps_its_disk_and_preserves_per_attempt_output_and_unknown_result"
        )
        retained = remove("uncertain")
        assert "attempt-1" in session.command(
            "logs", current["id"], "--attempt", first["attempt"]
        )

        file = definition(
            "bounded",
            COUNTER + 'if [ "$n" -lt 3 ]; then exit 7; fi; exit 0',
            'retry = "on-failure"\nmax_attempts = 3\nbackoff_ms = 100',
        )
        request = str(uuid.uuid4())
        session.command("deploy", file, "-d", "--request-id", request)
        finished = result("bounded")
        instance = inspect("bounded")["instance"]
        assert finished["attempts"] == 3
        history = json.loads(session.command("attempts", instance["id"], "--json"))
        assert len(history) == 3
        outputs = [
            session.command("logs", instance["id"], "--attempt", a["id"])
            for a in history
        ]
        assert all(
            sum(f"attempt-{n}" in output for output in outputs) == 1
            for n in range(1, 4)
        )
        session.command("deploy", file, "-d", "--request-id", request)
        assert inspect("bounded")["instance"]["attempt"] == instance["attempt"]
        checked(
            "bounded_known_failure_retries_keep_the_selected_worker_private_state_and_distinct_historical_logs_without_reapply_execution"
        )
        remove("bounded")

        file = definition("timeout", COUNTER + LOOP, "timeout_ms = 15000")
        session.command("deploy", file, "-d")
        live = wait(lambda: running("timeout"))["instance"]
        index = ids.index(live["worker"])
        vmm = snapshot(live)["vmm"]["process"]
        workers[index].daemon.kill()
        workers[index].daemon.wait(timeout=10)
        wait(lambda: job_state("timeout", "stopping"))
        assert (
            process(vmm)
            and inspect("timeout")["instance"]["attempt"] == live["attempt"]
        )
        checked(
            "timeout_on_a_disconnected_worker_keeps_the_job_unfinished_and_does_not_reassign_its_execution"
        )
        start_agent(index)
        assert result("timeout", expected=124)["state"]["result"]["kind"] == "timed_out"
        assert not process(vmm) and "attempt-1" in session.command("logs", live["id"])
        remove("timeout")
        checked(
            "reconnection_completes_timeout_only_after_actual_remote_termination_and_completion_transfer"
        )

        file = definition(
            "cancel",
            COUNTER + "exit 9",
            'retry = "on-failure"\nmax_attempts = 3\nbackoff_ms = 10000',
        )
        session.command("deploy", file, "-d")
        paused = wait(lambda: job_state("cancel", "retrying"))
        session.command("stop", paused["instance"]["id"])
        assert result("cancel", expected=130)["attempts"] == 1
        remove("cancel")
        checked("manual_stop_during_remote_retry_backoff_cancels_further_attempts")

        session.crash_daemon()
        for suffix in ["", "-wal", "-shm"]:
            (state / f"controller.db{suffix}").unlink(missing_ok=True)
        session.start()
        assert (
            result(retained, expected=125, identity=unknown["id"])["state"]["kind"]
            == "unknown"
        )
        assert "attempt-1" in session.command(
            "logs", current["id"], "--attempt", first["attempt"]
        )
        assert all(not (w.root / "controller.db").exists() for w in workers)
        checked(
            "accepted_history_rebuild_preserves_remote_job_results_and_historical_output_without_worker_controller_databases"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure before cleaning owned execution
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in children:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            for worker in workers:
                for path in (worker.root / "attempts").glob("*/status.json"):
                    saved = json.loads(path.read_bytes())
                    if saved.get("vmm", {}).get("kind") == "running" and process(
                        saved["vmm"]["process"]
                    ):
                        os.kill(saved["vmm"]["process"]["pid"], 15)
            wait(
                lambda: all(
                    not process(json.loads(p.read_bytes())["supervisor"])
                    for w in workers
                    for p in (w.root / "attempts").glob("*/status.json")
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
