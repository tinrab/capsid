#!/usr/bin/env python3
"""Exercise durable node drain, service migration, and retained data with real VMs."""

import argparse
import http.client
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
    parser.add_argument(
        "--older",
        type=Path,
        help="genuine controller-33 archive for live upgrade qualification",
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
    if args.older is not None and args.archive is None:
        parser.error("--older requires --archive")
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
    if args.older:
        with tarfile.open(args.older) as archive:
            manifest = json.load(archive.extractfile("release.json"))
            assert manifest["state_versions"] == {"controller": 33, "worker": 21}
            session.cell.write_bytes(archive.extractfile("bin/cell").read())
        assert digest(session.cell) == manifest["files"]["bin/cell"]["sha256"]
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
        "older_archive_sha256": digest(args.older) if args.older else None,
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
                for node in json.loads(session.command("cluster", "nodes", "--json"))
            )

        wait(online)

    def workload(name="web"):
        return json.loads(session.command("workload", "inspect", name))

    def status():
        return json.loads(session.command("cluster", "drain-status", nodes[0]))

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

    def definition(name, kind="service", port=None, host=None):
        path = root / f"{name}.toml"
        command = ["-c", SERVER] if port else ["-c", "exec /bin/busybox sleep 3600"]
        publication = f'publish = ["127.0.0.1:{port}:8080"]\n' if port else ""
        path.write_text(
            f'name = "{name}"\nkind = "{kind}"\nimage = "base"\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = {json.dumps(command)}\n{publication}[environment]\nVALUE = "drain"\n[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "compute"\n'
            + (f'host = "{host}"\n' if host else "")
            + (
                "[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 10000\n"
                if kind == "service"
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
        direct("held", mount=True)
        held = json.loads(session.command("inspect", "held"))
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
        original_vmm = json.loads(original_status.read_bytes())["vmm"]["process"]
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        assert response.status == 200 and response.read(5) == b"tick\n"
        streams.extend([response, connection])

        if args.older:
            with sqlite3.connect(
                f"file:{state / 'controller.db'}?mode=ro", uri=True
            ) as db:
                assert db.execute("PRAGMA user_version").fetchone()[0] == 33
            session.stop_daemon()
            # The independent older publisher still executes the old inode.
            # Replace the launcher atomically instead of truncating that file.
            replacement = session.cell.with_name("cell-next")
            shutil.copyfile(cell, replacement)
            replacement.chmod(0o700)
            replacement.replace(session.cell)
            session.start()
            with sqlite3.connect(
                f"file:{state / 'controller.db'}?mode=ro", uri=True
            ) as db:
                assert db.execute("PRAGMA user_version").fetchone()[0] == 34
            wait(
                lambda: any(
                    node["id"] == nodes[0] and node["availability"] == "online"
                    for node in json.loads(
                        session.command("cluster", "nodes", "--json")
                    )
                )
            )
            assert workload()["instance"]["id"] == original["instance"]["id"]
            assert (
                json.loads(session.command("inspect", "held"))["attempt"]
                == held["attempt"]
            )
            assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
            assert response.read(5) == b"tick\n" and process(original_vmm)
            assert json.loads(publisher_path.read_bytes())["process"] == publisher
            checked(
                "controller_schema_33_to_34_preserves_live_vms_publisher_stream_and_volume_data"
            )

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
        initial = json.loads(session.command(*drain))
        assert initial["phase"] == "blocked"
        assert {blocker["kind"] for blocker in initial["blockers"]} >= {
            "volume",
            "direct_instance",
        }
        candidate = wait(lambda: workload()["replicas"][0]["replica"].get("rollout"))
        assert candidate["migration"]["request_id"] == request
        assert json.loads(session.command(*drain))["policy"] == initial["policy"]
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
        checked(
            "controller_loss_preserves_drain_receipt_candidate_identity_publisher_and_captured_stream"
        )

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
            json.loads(session.command("inspect", original["instance"]["id"]))[
                "observed"
            ]["kind"]
            == "removed"
        )
        assert not process(original_vmm)
        assert (
            json.loads(session.command("inspect", "held"))["attempt"] == held["attempt"]
        )
        assert "retained-data" in shell("held", "/bin/busybox cat /data/marker")
        assert status()["phase"] == "blocked"
        checked(
            "ordinary_rollout_moves_only_the_stateless_service_and_keeps_revision_listener_stream_and_pinned_data"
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
        session.command("stop", "held")
        session.command("rm", "held")
        session.command("volume", "rm", volume["id"])
        wait(lambda: status()["phase"] == "drained")
        listed = json.loads(session.command("cluster", "nodes", "--json"))
        assert next(node for node in listed if node["id"] == nodes[0])["draining"]
        assert "draining" in direct("still-refused", expected=1).stderr
        session.command("cluster", "resume", nodes[0])
        direct("resumed")
        session.command("stop", "resumed")
        session.command("rm", "resumed")
        for name in ("waiting", "web"):
            session.command("workload", "rm", name)
        checked(
            "drained_requires_worker_removal_proof_and_only_explicit_resume_reenables_admission"
        )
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
                    if saved.get("vmm", {}).get("kind") == "running" and process(
                        saved["vmm"]["process"]
                    ):
                        os.kill(saved["vmm"]["process"]["pid"], signal.SIGTERM)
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
