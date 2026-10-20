#!/usr/bin/env python3
"""Control real enrolled-worker VMs through the CLI and authenticated protocol."""

import argparse
import copy
import hashlib
import http.client
import json
import os
import shutil
import sqlite3
import ssl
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument(
        "--probe", type=Path, required=True, help="guest-only inspection fixture"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-rd-", default_dir="/var/tmp"))
    node, state, worker = (root / name for name in ("node", "s", "w"))
    unpack(args.archive.resolve(), node)
    with tarfile.open(args.older) as bundle:
        old_manifest = json.load(bundle.extractfile("release.json"))
        old_bytes = bundle.extractfile("bin/cell").read()
    assert (
        hashlib.sha256(old_bytes).hexdigest()
        == old_manifest["files"]["bin/cell"]["sha256"]
    )
    old_cell = root / "old-cell"
    old_cell.write_bytes(old_bytes)
    old_cell.chmod(0o700)
    state.mkdir(mode=0o700)
    cell = node / "bin/cell"
    if args.cell:
        cell = root / "selected-cell"
        shutil.copyfile(args.cell.resolve(), cell)
        cell.chmod(0o700)
    probe = args.probe.resolve()
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    session = CliSession(
        cell, state, report_dir, True, node / "share/cell/guests/builder.json"
    )
    worker_session = SimpleNamespace(root=worker, daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker_session)]
    agents = []
    clients = []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(probe),
        "cell_override": args.cell is not None,
        "actual_separate_machine": False,
        "scope": "CLI controller and enrolled worker on one Linux kernel; actual mTLS command delivery and image transfer; guest fixture only inspects running VMs",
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
        raise TimeoutError("expected remote execution state did not arrive")

    def run(*argv, expected=0):
        result = subprocess.run(
            [str(cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result.stdout

    def status():
        return json.loads(run("node", "status", "--state-dir", worker))

    def start_agent(label):
        with (report_dir / f"{label}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(cell),
                    "worker",
                    "--state-dir",
                    str(worker),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        agents.append(child)
        worker_session.daemon = child

        def ready():
            if child.poll() is not None:
                raise RuntimeError((report_dir / f"{label}.log").read_text())
            if not (worker / "agent-status.json").exists():
                return None
            saved = status()
            return (
                saved
                if saved["process_live"]
                and saved["record"]["process"]["pid"] == child.pid
                and saved["record"]["state"]["kind"] == "connected"
                else None
            )

        return child, wait(ready)

    def snapshot(attempt):
        return json.loads((worker / "attempts" / attempt / "status.json").read_bytes())

    def artifact_request(body, authenticated=True):
        membership = json.loads((worker / "membership.json").read_bytes())
        context = ssl.create_default_context(
            cadata=membership["cluster"]["ca_certificate"]
        )
        if authenticated:
            certificate = root / "client.pem"
            key = root / "client-key.pem"
            certificate.write_text(membership["certificate"]["certificate"])
            key.write_text(membership["key"])
            certificate.chmod(0o600)
            key.chmod(0o600)
            context.load_cert_chain(certificate, key)
        host, port = membership["cluster"]["endpoint"].rsplit(":", 1)
        connection = http.client.HTTPSConnection(
            host, int(port), context=context, timeout=10
        )
        try:
            connection.request(
                "POST",
                "/worker/v1/artifact",
                json.dumps(body),
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def guest(attempt, argv):
        request = str(uuid.uuid4())

        def call(action):
            result = subprocess.run(
                [str(probe), str(worker), "guest"],
                input=json.dumps(
                    {"attempt": attempt, "request": str(uuid.uuid4()), "action": action}
                ),
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            assert result.returncode == 0, result.stderr
            return json.loads(result.stdout)

        # Keep the creation identity stable while polling the guest result.
        result = subprocess.run(
            [str(probe), str(worker), "guest"],
            input=json.dumps(
                {
                    "attempt": attempt,
                    "request": request,
                    "action": {"kind": "exec", "argv": argv},
                }
            ),
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        reply = json.loads(result.stdout)
        if reply["state"]["kind"] == "running":
            reply = wait(
                lambda: (
                    value
                    if (value := call({"kind": "exec_status", "exec_id": request}))[
                        "state"
                    ]["kind"]
                    == "exited"
                    else None
                )
            )
        assert reply["state"]["outcome"] == {"kind": "code", "value": 0}, reply
        return bytes(reply["state"]["stdout"]).decode()

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        grant = root / "enroll.json"
        session.command("cluster", "token", "--output", grant)
        member = json.loads(
            run("node", "join", "--state-dir", worker, "--enrollment-file", grant)
        )
        agent, before = start_agent("worker")
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        request = str(uuid.uuid4())
        launch = (
            "run",
            "-d",
            "--node",
            member["node"],
            "--name",
            "remote",
            "--request-id",
            request,
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "sleep",
            3600,
        )
        with (report_dir / "cancelled-client.log").open("wb") as log:
            client = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    *map(str, launch),
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=session.environment,
            )
        clients.append(client)

        def accepted():
            try:
                return session.inspect("remote")
            except AssertionError:
                return None

        accepted_instance = wait(accepted)
        assert client.poll() is None, (
            "launch completed before the lost-response checkpoint"
        )
        client.kill()
        client.wait(timeout=10)
        session.command(*launch)
        first = session.inspect("remote")
        assert (
            first["id"] == accepted_instance["id"]
            and first["attempt"] == accepted_instance["attempt"]
        )
        checked(
            "cancelled_cli_response_replays_the_controller_selected_remote_instance_and_attempt"
        )
        assert (
            first["worker"] == member["node"] and first["observed"]["kind"] == "running"
        )
        vmm = snapshot(first["attempt"])["vmm"]["process"]
        assert process(vmm) and not (state / "attempts" / first["attempt"]).exists()
        assert not (worker / "controller.db").exists()
        image = worker / "images" / first["spec"]["image"]
        assert digest(image / "prepared.json") == first["spec"]["image"]
        manifest = json.loads((image / "prepared.json").read_bytes())
        for name in ("kernel", "runtime", "application"):
            entry = manifest[name]
            assert digest(image / entry["path"]) == entry["sha256"]
        checked(
            "cli_run_targets_the_enrolled_worker_and_downloads_verified_immutable_image_bytes_over_mtls"
        )
        saved = status()["record"]
        asset = {
            "session": {
                "node": member["node"],
                "agent": saved["agent"],
                "controller_epoch": saved["state"]["controller_epoch"],
            },
            "instance": first["id"],
            "image": first["spec"]["image"],
            "digest": manifest["kernel"]["sha256"],
            "offset": 0,
        }
        allowed, content = artifact_request(asset)
        assert (
            allowed == 200
            and content
            == (image / manifest["kernel"]["path"]).read_bytes()[: 1024 * 1024]
        )
        assert artifact_request(asset, authenticated=False)[0] == 403
        foreign = copy.deepcopy(asset)
        foreign["digest"] = "0" * 64
        assert artifact_request(foreign)[0] == 403
        foreign = copy.deepcopy(asset)
        foreign["image"] = "0" * 64
        assert artifact_request(foreign)[0] == 403
        checked(
            "artifact_requests_require_mtls_and_are_limited_to_the_workers_assigned_image"
        )
        session.command(*launch)
        assert (
            session.inspect("remote")["attempt"] == first["attempt"]
            and snapshot(first["attempt"])["vmm"]["process"] == vmm
        )
        guest(
            first["attempt"],
            ["/bin/sh", "-c", "echo retained > /tmp/remote-marker; /bin/busybox sync"],
        )
        checked("retry_preserves_controller_receipts_and_the_exact_remote_vm")
        session.crash_daemon()
        wait(lambda: status()["record"]["state"]["kind"] == "disconnected")
        assert agent.poll() is None and process(vmm)
        assert (
            guest(first["attempt"], ["/bin/cat", "/tmp/remote-marker"]) == "retained\n"
        )
        session.start()
        wait(lambda: status()["record"]["state"]["kind"] == "connected")
        refreshed = status()["record"]
        asset["session"]["controller_epoch"] = refreshed["state"]["controller_epoch"]
        assert session.inspect("remote")["attempt"] == first["attempt"]
        checked(
            "controller_sigkill_and_reconnection_preserve_remote_execution_and_guest_data"
        )
        agent.kill()
        agent.wait(timeout=10)

        def identity_history():
            with sqlite3.connect(
                (worker / "worker.db").as_uri() + "?mode=ro", uri=True
            ) as connection:
                return (
                    connection.execute("PRAGMA user_version").fetchone(),
                    connection.execute(
                        "SELECT generation,agent,controller_epoch FROM agent_state"
                    ).fetchall(),
                )

        before_old = identity_history()
        refused = subprocess.run(
            [
                str(old_cell),
                "worker",
                "--state-dir",
                str(worker),
                "--diagnostic-unjailed",
            ],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert (
            refused.returncode == 1 and "unsupported database schema" in refused.stderr
        ), refused.stderr
        assert identity_history() == before_old and process(vmm)
        checked(
            "genuine_older_agent_refuses_the_new_worker_format_without_changing_identity_or_the_live_vm"
        )
        agent, restarted = start_agent("worker-restarted")
        assert (
            restarted["record"]["agent"]["generation"]
            > before["record"]["agent"]["generation"]
        )
        assert process(vmm) and snapshot(first["attempt"])["vmm"]["process"] == vmm
        assert artifact_request(asset)[0] == 409
        checked("superseded_agent_sessions_cannot_fetch_assigned_artifacts")
        session.command("stop", "remote")
        assert (
            not process(vmm)
            and session.inspect("remote")["observed"]["kind"] == "stopped"
        )
        checked(
            "worker_sigkill_adopts_the_original_vm_and_controller_stop_waits_for_remote_termination"
        )
        session.command("start", "remote")
        second = session.inspect("remote")
        assert second["attempt"] != first["attempt"]
        assert (
            guest(second["attempt"], ["/bin/cat", "/tmp/remote-marker"]) == "retained\n"
        )
        checked(
            "controller_start_uses_a_new_remote_attempt_and_preserves_the_private_disk"
        )
        config = worker / "cache/config.json"
        original_config = config.read_bytes()
        limited = json.loads(original_config)
        limited["limit_bytes"] = 1
        temporary = config.with_suffix(".tmp")
        temporary.write_text(json.dumps(limited))
        temporary.replace(config)
        variant = root / "variant"
        shutil.copytree(image, variant)
        variant_manifest = variant / "prepared.json"
        changed = json.loads(variant_manifest.read_bytes())
        changed["argv"] = ["/bin/busybox", "sleep", "3599"]
        variant_manifest.chmod(0o600)
        variant_manifest.write_text(json.dumps(changed))
        with (report_dir / "blocked-client.log").open("wb") as log:
            blocked = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "run",
                    "-d",
                    "--node",
                    member["node"],
                    "--name",
                    "blocked",
                    "--memory-mib",
                    "128",
                    "--writable-mib",
                    "32",
                    "--prepared",
                    str(variant_manifest),
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=session.environment,
            )
        clients.append(blocked)
        wait(lambda: status()["record"].get("execution_error"))
        blocked_instance = session.inspect("blocked")
        assert not (
            worker / "attempts" / blocked_instance["attempt"] / "launch.intent"
        ).exists()
        started = time.monotonic()
        session.command("stop", "remote")
        assert time.monotonic() - started < 15
        session.command("stop", "blocked")
        session.command("rm", "blocked")
        if blocked.poll() is None:
            blocked.kill()
        blocked.wait(timeout=10)
        temporary.write_bytes(original_config)
        temporary.replace(config)
        checked(
            "image_acquisition_failure_does_not_block_other_vm_stop_commands_or_cancellation_before_launch"
        )
        session.command("stop", "remote")
        session.command("rm", "remote")
        assert not (worker / "instances" / first["id"]).exists()
        assert not (worker / "controller.db").exists()
        checked(
            "controller_remove_collects_remote_resources_after_confirmed_termination"
        )
        finite_request = str(uuid.uuid4())
        session.command(
            "run",
            "--rm",
            "-d",
            "--node",
            member["node"],
            "--name",
            "finite",
            "--request-id",
            finite_request,
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "-c",
            "echo remote-completed; sleep 1",
        )
        finite = json.loads(session.command("inspect", finite_request, "--request"))[
            "instance"
        ]["id"]
        wait(lambda: session.inspect(finite)["observed"]["kind"] == "removed")
        assert "remote-completed" in session.command("logs", finite)
        assert not (worker / "instances" / finite).exists()
        checked(
            "remote_automatic_completion_preserves_logs_and_removes_resources_through_controller_authority"
        )
        session.command("cluster", "revoke", member["node"])
        assert agent.wait(timeout=15) == 1
        assert artifact_request(asset)[0] == 403
        session.command(*launch)
        assert session.inspect(first["id"])["observed"]["kind"] == "removed"
        checked(
            "revocation_blocks_execution_transport_while_creation_receipts_remain_replayable"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain exact failure and clean owned execution
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in [*clients, *agents]:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            for path in (worker / "attempts").glob("*/status.json"):
                saved = json.loads(path.read_bytes())
                if saved.get("vmm", {}).get("kind") == "running" and process(
                    saved["vmm"]["process"]
                ):
                    identity = saved["vmm"]["process"]
                    if process(identity):
                        os.kill(identity["pid"], 15)
            wait(
                lambda: all(
                    not process(json.loads(path.read_bytes())["supervisor"])
                    for path in (worker / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
        except Exception:  # noqa: BLE001 - retain uncertain ownership
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        report["processes"] = [
            identity for observer in observers for identity in observer.stop()
        ]
        if any(process(identity) for identity in report["processes"]):
            report["result"] = "failed"
        elif "cleanup_error" not in report:
            shutil.rmtree(root)
            report["state_removed"] = True
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "owned process remains")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
