#!/usr/bin/env python3
"""Qualify real workload placement on two enrolled, CPU-bounded worker profiles."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import fetch_ready, unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-cp-", default_dir="/var/tmp"))
    node = root / "node"
    unpack(args.archive.resolve(), node)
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
    endpoints = [f"127.0.0.{i + 2}:{unused_port()}" for i in range(2)]
    observers = [NodeObserver(s) for s in [session, *workers]]
    agents = []
    cpus = sorted(os.sched_getaffinity(0))
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "one Linux kernel and routing table; two enrolled mTLS workers with distinct loopback ingress addresses, each pinned to one logical CPU; actual Firecracker VMs and authenticated image transfer",
        "worker_ingress_endpoints": endpoints,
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
        raise TimeoutError("expected cluster placement state did not arrive")

    def run(*argv):
        result = subprocess.run(
            [str(cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def enroll(index):
        grant = root / f"grant-{index}.json"
        session.command("cluster", "token", "--output", grant)
        return run(
            "node",
            "join",
            "--state-dir",
            workers[index].root,
            "--enrollment-file",
            grant,
        )["node"]

    def start_agent(index, label="compute"):
        worker = workers[index]
        with (report_dir / f"worker-{index}-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    str(cpus[index % len(cpus)]),
                    str(cell),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                    "--label",
                    f"pool={label}",
                    "--ingress-endpoint",
                    endpoints[index],
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        worker.daemon = child
        agents.append(child)

        def online():
            assert child.poll() is None, f"worker {index} exited"
            nodes = json.loads(session.command("cluster", "nodes", "--json"))
            return any(
                n["id"] == ids[index]
                and n["availability"] == "online"
                and n["agent"]
                == json.loads((worker.root / "agent-status.json").read_bytes())["agent"]
                for n in nodes
            )

        wait(online)
        return child

    def inspect(name="distributed"):
        return json.loads(session.command("workload", "inspect", name))

    def running(count, name="distributed"):
        current = inspect(name)
        active = [
            r
            for r in current["replicas"]
            if r["replica"]["state"]["kind"] not in ("removed", "retiring", "deleting")
        ]
        instances = [
            r["instance"]
            for r in active
            if r["instance"] and r["instance"]["observed"]["kind"] == "running"
        ]
        return instances if len(active) == count and len(instances) == count else None

    def snapshot(instance):
        index = ids.index(instance["worker"])
        return json.loads(
            (
                workers[index].root / "attempts" / instance["attempt"] / "status.json"
            ).read_bytes()
        )

    def write_definition(name, pool="compute", marker="v1"):
        file = root / f"{name}.toml"
        file.write_text(f'''name = "{name}"
kind = "service"
image = "base"
egress = "none"
entrypoint = "/bin/sh"
command = ["-c", "echo {marker}; while :; do sleep 1; done"]
[resources]
cpu = 1
memory = "128MiB"
writable = "32MiB"
[placement]
mode = "cluster"
[placement.labels]
pool = "{pool}"
''')
        return file

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        ids = [enroll(i) for i in range(2)]
        agent0 = start_agent(0)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        file = write_definition("distributed")
        original = hashlib.sha256(file.read_bytes()).hexdigest()
        deployment = str(uuid.uuid4())
        session.command("deploy", file, "-d", "--request-id", deployment)
        first = wait(lambda: running(1))[0]
        workload_id = inspect()["workload"]["id"]
        assert first["worker"] == ids[0]
        assert not (state / "attempts" / first["attempt"]).exists()
        assert not (workers[0].root / "controller.db").exists()
        checked(
            "unchanged_declaration_runs_on_the_only_online_worker_with_network_image_transfer"
        )

        session.execute(
            "run",
            "-d",
            "--node",
            ids[0],
            "--name",
            "overcommit",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            expected=1,
        )
        rejected = session.inspect("overcommit")
        assert (
            rejected["observed"]["kind"] == "failed"
            and "CPU admission" in rejected["observed"]["reason"]
        )
        assert not (
            workers[0].root / "attempts" / rejected["attempt"] / "launch.intent"
        ).exists()
        session.command("stop", "overcommit")
        session.command("rm", "overcommit")
        checked(
            "worker_final_cpu_admission_rejects_an_explicit_overcommit_before_any_vmm_launch"
        )

        scale = str(uuid.uuid4())
        session.command(
            "scale", "distributed", "--replicas", 2, "-d", "--request-id", scale
        )
        blocked = wait(
            lambda: next(
                (r for r in inspect()["replicas"] if r["replica"].get("blocked")), None
            )
        )
        assert (
            blocked["instance"] is None and "capacity" in blocked["replica"]["blocked"]
        )
        assert len(list((workers[0].root / "attempts").glob("*/launch.intent"))) == 1
        checked(
            "one_cpu_reservation_blocks_a_second_allocation_without_creating_an_instance"
        )

        agent1 = start_agent(1)
        both = wait(lambda: running(2))
        assert {i["worker"] for i in both} == set(ids)
        assert hashlib.sha256(file.read_bytes()).hexdigest() == original
        assert all(not (w.root / "controller.db").exists() for w in workers)
        checked(
            "enrolling_a_second_online_worker_unblocks_manual_scale_and_spreads_replicas"
        )

        bad = write_definition("unmatched", pool="absent")
        session.command("deploy", bad, "-d")
        no_match = wait(
            lambda: next(
                (
                    r
                    for r in inspect("unmatched")["replicas"]
                    if r["replica"].get("blocked")
                ),
                None,
            )
        )
        assert no_match["instance"] is None
        session.command("workload", "rm", "unmatched")
        checked(
            "unmatched_labels_remain_visible_and_pending_removal_never_launches_a_vm"
        )

        owned = {i["id"]: snapshot(i)["vmm"]["process"] for i in both}
        session.crash_daemon()
        assert all(process(p) for p in owned.values())
        session.start()
        session.command("deploy", file, "-d", "--request-id", deployment)
        recovered = wait(lambda: running(2))
        assert {i["id"] for i in recovered} == set(owned)
        assert all(snapshot(i)["vmm"]["process"] == owned[i["id"]] for i in recovered)
        checked(
            "controller_sigkill_and_deploy_replay_preserve_scale_assignments_and_actual_vmm_identities"
        )

        agent1.kill()
        agent1.wait(timeout=10)

        def nodes():
            return json.loads(session.command("cluster", "nodes", "--json"))

        wait(
            lambda: any(
                n["id"] == ids[1] and n["availability"] == "offline" for n in nodes()
            ),
            timeout=20,
        )
        session.command("scale", "distributed", "--replicas", 0, "-d")
        # Replaying the old scale receipt must not reassert count two.
        session.command(
            "scale", "distributed", "--replicas", 2, "-d", "--request-id", scale
        )
        assert inspect()["workload"]["desired_replicas"] == 0
        assert process(next(owned[i["id"]] for i in both if i["worker"] == ids[1]))
        checked(
            "offline_worker_execution_is_retained_and_old_scale_replay_cannot_reassert_replicas"
        )
        agent1 = start_agent(1)
        wait(
            lambda: all(
                r["replica"]["state"]["kind"] == "removed"
                for r in inspect()["replicas"]
            )
        )
        assert all(not process(p) for p in owned.values())
        for instance in both:
            assert "v1" in session.command("logs", instance["id"])
            assert not (
                workers[ids.index(instance["worker"])].root
                / "instances"
                / instance["id"]
            ).exists()
        checked(
            "worker_reconnection_finishes_scale_to_zero_with_termination_proof_resource_cleanup_and_retained_logs"
        )

        session.command("scale", "distributed", "--replicas", 1, "-d")
        serving = wait(lambda: running(1))[0]
        write_definition("distributed", marker="v2")
        session.command("deploy", file, "-d")

        def updated():
            current = inspect()
            for replica in current["replicas"]:
                rollout = replica["replica"].get("rollout")
                if rollout and rollout["phase"]["kind"] == "succeeded":
                    return replica["instance"]
            return None

        replacement = wait(updated)
        assert replacement["id"] != serving["id"]
        assert replacement["worker"] != serving["worker"]
        assert session.inspect(serving["id"])["observed"]["kind"] == "removed"
        assert "v1" in session.command("logs", serving["id"])
        checked(
            "rolling_revision_uses_another_worker_then_collects_the_previous_execution_and_preserves_its_logs"
        )

        session.command("workload", "rm", "distributed")
        wait(lambda: inspect(workload_id)["workload"]["state"]["kind"] == "removed")
        assert all(
            not list((w.root / "instances").glob("*/private.ext4")) for w in workers
        )
        checked("declaration_removal_waits_for_all_remote_instances_and_private_disks")
        port = unused_port()
        web = root / "alpha-web.toml"
        web.write_text(
            (REPO / "examples/alpha/web.toml")
            .read_text()
            .replace('name = "web"', 'name = "alpha-web"')
            .replace('"8080:80"', f'"{port}:80"')
            + '\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
        )
        original_web = hashlib.sha256(web.read_bytes()).hexdigest()
        session.command("deploy", web)
        wait(lambda: fetch_ready(port, "/"))
        session.command("scale", "alpha-web", "--replicas", 2)
        ordinary = wait(lambda: running(2, "alpha-web"))
        assert {instance["worker"] for instance in ordinary} == set(ids)
        assert hashlib.sha256(web.read_bytes()).hexdigest() == original_web
        assert b"nginx" in fetch_ready(port, "/").lower()
        checked(
            "ordinary_pinned_http_example_runs_and_scales_on_both_workers_with_only_explicit_cluster_placement"
        )
        session.command("scale", "alpha-web", "--replicas", 1)
        job = root / "alpha-job.toml"
        job.write_text(
            (REPO / "examples/alpha/job.toml").read_text()
            + '\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
        )
        completed = json.loads(session.command("deploy", job, "--json"))
        assert completed["instance"]["worker"] in ids
        repeated = json.loads(session.command("deploy", job, "--json"))
        assert completed["job_submission"] == repeated["job_submission"]
        result = root / "job-result"
        session.command("cp", f"{completed['instance']['id']}:/tmp/result.txt", result)
        assert result.read_bytes() == b"hello from Cell\n"
        session.command("workload", "rm", "hello-job")
        session.command("workload", "rm", "alpha-web")
        checked(
            "ordinary_finite_job_example_runs_on_a_worker_retains_its_result_and_copies_files_after_exit_without_reexecution"
        )
        assert agent0.poll() is None and agent1.poll() is None
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure and clean only owned execution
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
        except Exception:  # noqa: BLE001 - preserve uncertain state
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
