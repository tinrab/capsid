#!/usr/bin/env python3
"""Exercise durable node drain, service migration, and retained data with real VMs."""

import argparse
import http.client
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
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--cell", type=Path)
    parser.add_argument(
        "--assets", type=Path, help="development guest assets instead of an archive"
    )
    parser.add_argument(
        "--layout",
        type=Path,
        help="development OCI fixture instead of the repository fixture",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    if args.archive is None and (
        args.cell is None or args.assets is None or args.layout is None
    ):
        parser.error("provide --archive or all of --cell, --assets, and --layout")
    if args.archive is not None and (
        args.assets is not None or args.layout is not None
    ):
        parser.error(
            "--assets and --layout select development inputs without --archive"
        )
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-drain-", default_dir="/var/tmp"))
    package = root / "package"
    if args.archive:
        unpack(args.archive.resolve(), package)
    cell = root / "cell"
    shutil.copyfile(args.cell.resolve() if args.cell else package / "bin/cell", cell)
    cell.chmod(0o700)
    os.environ["CELL_CONFIG_DIR"] = str(root / "client")
    if args.archive:
        os.environ["PATH"] = str(package / "bin") + os.pathsep + os.environ["PATH"]
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        cell,
        state,
        output,
        True,
        args.assets.resolve()
        if args.assets
        else package / "share/cell/guests/builder.json",
    )
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    observers = [NodeObserver(session), *[NodeObserver(worker) for worker in workers]]
    cpus = sorted(os.sched_getaffinity(0))[:2]
    assert len(cpus) == 2, "qualification requires two available CPUs"
    agents, streams, nodes = [], [], []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive) if args.archive else None,
        "guest_assets": json.loads(session.guest_assets.read_bytes()),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "one Linux kernel; two actual worker agents, mTLS ingress and Firecracker; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                value = predicate()
                if value:
                    return value
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.1)
        raise TimeoutError("expected drain state did not arrive")

    def start_agent(index):
        worker = workers[index]
        with (output / f"agent-{index}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    "taskset",
                    "-c",
                    ",".join(map(str, cpus)),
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
                for node in session.json("cluster", "nodes")
            )

        wait(online)

    def workload(name="web"):
        return session.json("workload", "inspect", name)

    def status():
        return session.json("cluster", "drain-status", nodes[0])

    def serving_on(node, name="web"):
        current = workload(name)
        instance = current["instance"]
        return (
            current
            if instance
            and instance["worker"] == node
            and instance["observed"]["kind"] == "running"
            else None
        )

    def shell(name, command):
        return session.command("exec", name, "--", "/bin/busybox", "sh", "-c", command)

    def definition(name, kind="service", port=None, host=None, volume=None):
        path = root / f"{name}.toml"
        command = ["-c", SERVER] if port else ["-c", "exec /bin/busybox sleep 3600"]
        publication = f'published_ports = ["127.0.0.1:{port}:8080"]\n' if port else ""
        path.write_text(
            f'name = "{name}"\nkind = "{kind}"\nimage = "base"\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\nargv = {json.dumps(command)}\n{publication}[environment]\nVALUE = "drain"\n[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
            + (f'host = "{host}"\n' if host else "")
            + (
                "[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 10000\n"
                if kind == "service"
                else ""
            )
            + (
                f'strategy = "stop_before_start"\n[[mounts]]\nvolume = "{volume}"\ntarget = "/data"\n'
                if volume
                else ""
            )
        )
        return path

    def direct(name, expected=0, mount=False):
        return session.execute(
            "run",
            "-d",
            "--node",
            nodes[0],
            "--name",
            name,
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            *(["--mount", "volume=data,target=/data"] if mount else []),
            "--entrypoint",
            "/bin/busybox",
            "base",
            "--",
            "sleep",
            "3600",
            expected=expected,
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
                    "--json",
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
            "image",
            "import",
            args.layout.resolve() if args.layout else REPO / "fixtures/oci/hello",
            "--name",
            "base",
        )
        volume = session.json(
            "volume",
            "create",
            "data",
            "--node",
            nodes[0],
            "--size",
            "32MiB",
        )
        direct("held", mount=True)
        held = session.json("inspect", "held")
        shell("held", "echo retained-data > /data/marker; /bin/busybox sync")
        port = unused_port()
        session.command("deploy", definition("web", port=port))
        original = wait(lambda: serving_on(nodes[0]))
        wait(lambda: fetch(port) == b"drain\n")
        publisher_path = (
            state / "publishers" / original["workload"]["id"] / "status.json"
        )
        publisher = json.loads(publisher_path.read_bytes())["process"]
        original_status = (
            workers[0].root
            / "attempts"
            / original["instance"]["attempt"]
            / "status.json"
        )
        original_vmm = json.loads(original_status.read_bytes())["runtime"]["process"]
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        assert response.status == 200 and response.read(5) == b"tick\n"
        streams.extend([response, connection])

        request = str(uuid.uuid4())
        drain = (
            "cluster",
            "drain",
            nodes[0],
            "--request-id",
            request,
            "--timeout-seconds",
            "300",
            "-d",
            "--json",
        )
        initial = session.json(*drain)
        assert initial["phase"] == "blocked"
        kinds = {blocker["kind"] for blocker in initial["blockers"]}
        assert "volume" in kinds and kinds & {"direct_instance", "moving"}, kinds
        candidate = wait(lambda: workload()["replicas"][0]["replica"].get("rollout"))
        assert candidate["migration"]["request_id"] == request
        assert session.json(*drain)["policy"] == initial["policy"]
        assert "draining" in direct("refused", expected=1).stderr
        refused = session.execute(
            "volume",
            "create",
            "refused",
            "--node",
            nodes[0],
            "--size",
            "32MiB",
            expected=1,
        )
        assert "draining" in refused.stderr
        session.command("deploy", definition("waiting"), "-d")
        wait(lambda: workload("waiting")["replicas"][0]["replica"].get("blocked"))
        assert workload("waiting")["instance"] is None
        checked(
            "drain_disables_explicit_and_scheduled_admission_and_exposes_retained_volume_and_instance"
        )

        session.crash_daemon()
        session.start()
        assert status()["policy"] == initial["policy"]
        assert (
            workload()["replicas"][0]["replica"]["rollout"]["selection"]
            == candidate["selection"]
        )
        assert response.read(5) == b"tick\n"
        assert json.loads(publisher_path.read_bytes())["process"] == publisher
        # With no other worker online the sandbox that mounts the volume has
        # nowhere to go, so it keeps running.
        assert session.json("inspect", "held")["attempt"] == held["attempt"]
        checked(
            "controller_loss_preserves_drain_receipt_candidate_identity_publisher_and_captured_stream"
        )

        # The target worker has two CPUs: one for the service, one for the
        # sandbox that moves with its volume.
        session.command("workload", "rm", "waiting")
        start_agent(1)
        moved = wait(lambda: serving_on(nodes[1]))
        assert moved["revision"]["id"] == original["revision"]["id"]
        assert moved["workload"]["generation"] == original["workload"]["generation"]
        assert moved["instance"]["id"] != original["instance"]["id"]
        assert response.read(5) == b"tick\n" and process(original_vmm)
        response.close()
        connection.close()
        streams.clear()
        wait(
            lambda: (
                workload()["replicas"][0]["replica"]["rollout"]["phase"]["kind"]
                == "succeeded"
            )
        )
        wait(lambda: fetch(port) == b"drain\n")
        assert json.loads(publisher_path.read_bytes())["process"] == publisher
        assert (
            session.json("inspect", original["instance"]["id"])["observed"]["kind"]
            == "removed"
        )
        assert not process(original_vmm)

        # The drain stops the sandbox, moves its volume, and starts it on the
        # other worker under the same name.
        def held_moved():
            current = session.json("inspect", "held")
            return (
                current
                if current["worker"] == nodes[1]
                and current["observed"]["kind"] == "running"
                else None
            )

        moved_held = wait(held_moved, timeout=400)
        assert moved_held["id"] != held["id"]
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        moved_volume = session.json("volume", "inspect", "data")["volume"]
        assert moved_volume["worker"] == nodes[1]
        assert moved_volume["id"] != volume["id"]
        assert moved_held["spec"]["mounts"][0]["volume"] == moved_volume["id"]
        assert any(
            entry["instance"] == held["id"] and entry["state"]["kind"] == "moved"
            for entry in session.json("moves")
        )
        wait(lambda: status()["phase"] == "drained", timeout=120)
        checked(
            "drain_moves_the_service_and_the_sandbox_with_its_volume_and_keeps_listener_stream_and_data"
        )

        resume = str(uuid.uuid4())
        session.command("cluster", "resume", nodes[0], "--request-id", resume)
        replay = session.execute(*drain, expected=1)
        assert json.loads(replay.stdout)["phase"] == "enabled"
        assert status()["phase"] == "enabled"
        session.command("deploy", definition("job", kind="job", host="source"), "-d")
        wait(lambda: serving_on(nodes[0], "job"))
        job = workload("job")["instance"]
        session.command(
            "cluster", "drain", nodes[0], "--timeout-seconds", "1", "-d", "--json"
        )
        wait(lambda: status()["phase"] == "deadline_exceeded")
        assert any(b["kind"] == "job" for b in status()["blockers"])
        assert workload("job")["instance"]["attempt"] == job["attempt"]
        assert workload("job")["instance"]["observed"]["kind"] == "running"
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        checked(
            "old_drain_replay_cannot_undo_resume_and_deadline_expiry_never_discards_jobs_or_volume_data"
        )

        session.command("workload", "rm", "job")
        wait(lambda: status()["phase"] == "drained", timeout=120)
        listed = session.json("cluster", "nodes")
        assert next(node for node in listed if node["id"] == nodes[0])["draining"]
        assert "draining" in direct("still-refused", expected=1).stderr
        session.command("cluster", "resume", nodes[0])
        direct("resumed")
        session.command("stop", "resumed")
        session.command("rm", "resumed")
        checked(
            "drained_requires_worker_removal_proof_and_only_explicit_resume_reenables_admission"
        )

        # An explicit move takes the sandbox and its volume back, and then
        # the detached volume moves on its own.
        session.command("move", "held", "--node", nodes[0], timeout=700)
        returned = session.json("inspect", "held")
        assert returned["worker"] == nodes[0]
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        back = session.json("volume", "inspect", "data")["volume"]
        assert back["worker"] == nodes[0]
        assert back["id"] not in (volume["id"], moved_volume["id"])
        session.command("stop", "held")
        session.command("rm", "held")
        detached = session.json(
            "volume", "move", "data", "--node", nodes[1], timeout=300
        )
        assert detached["worker"] == nodes[1]
        session.command("volume", "rm", "data")
        session.command("workload", "rm", "web")
        checked(
            "cell_move_takes_a_sandbox_and_its_volume_back_and_moves_a_detached_volume"
        )

        # A single-replica service with a volume moves with it: a drain stops
        # the replica, moves the volume, and starts the service on the other
        # worker from a revision that names the moved volume.
        session.command(
            "volume", "create", "state", "--node", nodes[0], "--size", "32MiB"
        )
        session.command("deploy", definition("stateful", volume="state"))
        first = wait(lambda: serving_on(nodes[0], "stateful"))
        shell(
            first["instance"]["id"],
            "echo service-data > /data/marker; /bin/busybox sync",
        )
        session.command(
            "cluster", "drain", nodes[0], "--timeout-seconds", "300", "-d", "--json"
        )
        second = wait(lambda: serving_on(nodes[1], "stateful"), timeout=400)
        assert second["revision"]["id"] != first["revision"]["id"]
        assert "service-data" in shell(
            second["instance"]["id"], "/bin/busybox cat /data/marker"
        )
        assert (
            session.json("volume", "inspect", "state")["volume"]["worker"] == nodes[1]
        )
        wait(lambda: status()["phase"] == "drained", timeout=120)
        session.command("cluster", "resume", nodes[0])
        session.command("workload", "move", "stateful", "--node", nodes[0], timeout=700)
        third = wait(lambda: serving_on(nodes[0], "stateful"), timeout=120)
        assert "service-data" in shell(
            third["instance"]["id"], "/bin/busybox cat /data/marker"
        )
        session.command("workload", "rm", "stateful")
        session.command("volume", "rm", "state")
        checked("drain_and_workload_move_take_a_service_with_its_volume_and_data")
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain feature and cleanup evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for stream in streams:
                stream.close()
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
                for path in (node.root / "publishers").glob("*/status.json"):
                    saved = json.loads(path.read_bytes())
                    if process(saved["process"]):
                        os.kill(saved["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in report["processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - keep uncertain owned state for inspection
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
