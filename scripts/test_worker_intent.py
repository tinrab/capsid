#!/usr/bin/env python3
"""Boot real VMs from accepted worker intent without a worker controller DB.

The local Rust probe injects fixture commands and supplies image files. This
qualifies the runtime, not remote command dispatch or authenticated image transfer.
"""

import argparse
import base64
import copy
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
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--assets", type=Path)
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    if args.archive is None and (args.cell is None or args.assets is None):
        parser.error("use --archive or both --cell and --assets")
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-wi-", default_dir="/var/tmp"))
    node, state, worker, source = (root / name for name in ("node", "s", "w", "source"))
    if args.archive:
        unpack(args.archive.resolve(), node)
        os.environ["PATH"] = str(node / "bin") + os.pathsep + os.environ["PATH"]
    state.mkdir(mode=0o700)
    os.environ["CELL_CONFIG_DIR"] = str(root / "config")
    cell = args.cell.resolve() if args.cell else node / "bin/cell"
    assets = (
        args.assets.resolve()
        if args.assets
        else node / "share/cell/guests/builder.json"
    )
    probe = args.probe.resolve()
    session = CliSession(cell, state, report_dir, True, assets)
    worker_session = SimpleNamespace(root=worker, daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker_session)]
    agents, commands = [], []
    sequence = 0
    report = {
        "result": "failed",
        "checks": [],
        "archive_sha256": digest(args.archive) if args.archive else None,
        "guest_assets": json.loads(assets.read_bytes()),
        "cell_sha256": digest(cell),
        "probe_sha256": digest(probe),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "state_root": str(root),
        "actual_separate_machine": False,
        "scope": "real CLI agent and microVM runtime on one kernel; local fixture command injection and image copy; no remote command dispatch",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=35):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected accepted worker state did not arrive")

    def run(*arguments, expected=0):
        result = subprocess.run(
            [str(cell), *map(str, arguments)],
            text=True,
            capture_output=True,
            timeout=35,
            check=False,
        )
        assert result.returncode == expected, result.stderr
        if expected:
            return result.stderr
        return json.loads(result.stdout) if result.stdout.strip() else None

    def invoke(action, payload=None, directory=worker, expected=0):
        result = subprocess.run(
            [str(probe), str(directory), action],
            input=json.dumps(payload) if payload is not None else "",
            text=True,
            capture_output=True,
            timeout=35,
            check=False,
        )
        assert result.returncode == expected, (action, result.stdout, result.stderr)
        return json.loads(result.stdout) if expected == 0 else result.stderr

    def status():
        return run("node", "status", "--state-dir", worker)

    def start_agent(label):
        with (report_dir / f"{label}.log").open("wb") as output:
            child = subprocess.Popen(
                [
                    str(cell),
                    "worker",
                    "--state-dir",
                    str(worker),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=output,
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

    def observation(instance, kind=None):
        rows = invoke("observations")
        return next(
            (
                row
                for row in rows
                if row["instance"]["id"] == instance
                and (kind is None or row["instance"]["observed"]["kind"] == kind)
            ),
            None,
        )

    def deliver(value):
        nonlocal sequence
        sequence += 1
        saved = status()["record"]
        envelope = {
            "session": {
                "cluster": saved["cluster"],
                "node": saved["node"],
                "agent": saved["agent"],
                "controller_epoch": saved["state"]["controller_epoch"],
            },
            "command": {"protocol": execution_version, "sequence": sequence, **value},
        }
        receipt = invoke("apply", envelope)
        commands.append(envelope)
        return envelope, receipt

    def step(instance, action, observed=None):
        return invoke(
            "step",
            {
                "instance": instance,
                "request_id": str(uuid.uuid4()),
                "action": action,
                "observed": observed,
            },
            directory=source,
        )

    def guest(attempt, argv):
        request = str(uuid.uuid4())
        reply = invoke(
            "guest",
            {
                "attempt": attempt,
                "request": request,
                "action": {"kind": "exec", "argv": argv},
            },
        )
        if reply["kind"] == "exec" and reply["state"]["kind"] == "running":

            def finished():
                result = invoke(
                    "guest",
                    {
                        "attempt": attempt,
                        "request": str(uuid.uuid4()),
                        "action": {"kind": "exec_status", "exec_id": request},
                    },
                )
                return (
                    result
                    if result["kind"] == "exec" and result["state"]["kind"] == "exited"
                    else None
                )

            reply = wait(finished)
        assert reply["kind"] == "exec" and reply["state"]["kind"] == "exited", reply
        assert reply["state"]["outcome"] == {"kind": "code", "value": 0}, reply
        return base64.b64decode(reply["state"]["stdout"]).decode()

    def snapshot(attempt):
        return json.loads((worker / "attempts" / attempt / "status.json").read_bytes())

    try:
        execution_version = invoke("version")["cluster_protocol_version"]
        report["execution_version"] = execution_version
        session.start()
        session.command("image", "import", args.layout.resolve(), "--name", "base")
        selected = json.loads(session.command("image", "inspect", "base"))[
            "preparation"
        ]["state"]["image"]["id"]
        endpoint = f"127.0.0.1:{unused_port()}"
        session.command("cluster", "init", "--endpoint", endpoint)
        grant = root / "worker.json"
        session.command("cluster", "token", "--output", grant)
        run("node", "join", "--state-dir", worker, "--enrollment-file", grant)
        agent, before = start_agent("agent")
        # Image transport is a separate milestone. Preserve and verify the exact
        # prepared manifest and regular artifact bytes for this runtime fixture.
        image_source = state / "images" / selected.removeprefix("sha256:")
        image_target = worker / "images" / selected.removeprefix("sha256:")
        shutil.copytree(image_source, image_target)
        for path in image_source.iterdir():
            assert path.is_file() and digest(path) == digest(image_target / path.name)
        assert f"sha256:{digest(image_target / 'prepared.json')}" == selected
        spec = {
            "name": "accepted",
            "image": selected,
            "argv": ["/bin/busybox", "sleep", "3600"],
            "environment": {"PATH": "/bin:/usr/bin"},
            "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
        }
        original = invoke(
            "source", {"request_id": str(uuid.uuid4()), "spec": spec}, directory=source
        )
        first, receipt = deliver(original)
        id, attempt = original["instance"]["id"], original["instance"]["attempt"]
        running = wait(lambda: observation(id, "running"))
        vmm = snapshot(attempt)["runtime"]["process"]
        assert process(vmm) and not (worker / "controller.db").exists()
        assert (
            invoke("apply", first) == receipt
            and snapshot(attempt)["runtime"]["process"] == vmm
        )
        assert (
            guest(
                attempt,
                [
                    "/bin/sh",
                    "-c",
                    "echo retained > /tmp/worker-marker; /bin/busybox sync",
                ],
            )
            == ""
        )
        checked(
            "accepted_ordered_command_boots_a_real_vm_once_without_a_worker_controller_database"
        )
        old_ack = {"instance": id, "attempt": attempt, "sequence": running["sequence"]}
        session.crash_daemon()
        wait(lambda: status()["record"]["state"]["kind"] == "disconnected")
        assert agent.poll() is None and process(vmm)
        assert guest(attempt, ["/bin/cat", "/tmp/worker-marker"]) == "retained\n"
        session.start()
        wait(lambda: status()["record"]["state"]["kind"] == "connected")
        checked("controller_outage_preserves_cached_execution_and_private_guest_data")
        agent.kill()
        agent.wait(timeout=10)
        assert process(vmm)
        agent, restarted = start_agent("agent-restarted")
        assert (
            restarted["record"]["agent"]["generation"]
            > before["record"]["agent"]["generation"]
        )
        assert "current enrolled worker session" in invoke("apply", first, expected=1)
        replay = copy.deepcopy(first)
        replay["session"]["agent"] = restarted["record"]["agent"]
        replay["session"]["controller_epoch"] = restarted["record"]["state"][
            "controller_epoch"
        ]
        assert invoke("apply", replay) == receipt
        assert process(vmm) and snapshot(attempt)["runtime"]["process"] == vmm
        checked(
            "agent_sigkill_and_reconnect_adopt_the_same_vm_and_fence_the_old_process_envelope"
        )
        stopped_command = step(id, "stop")
        deliver(stopped_command)
        stopped = wait(
            lambda: (
                row
                if (row := observation(id, "stopped"))
                and row["ownership"]
                and row["ownership"]["cleanup"] == "termination_confirmed"
                else None
            )
        )
        assert not process(vmm)
        assert not invoke("ack", old_ack)
        assert observation(id)["sequence"] >= stopped["sequence"]
        checked(
            "stop_waits_for_actual_termination_and_a_stale_ack_cannot_discard_newer_proof"
        )
        start = step(id, "start", observed=stopped["instance"]["observed"])
        _, _ = deliver(start)
        next_attempt = start["instance"]["attempt"]
        wait(lambda: observation(id, "running"))
        assert (
            next_attempt != attempt
            and guest(next_attempt, ["/bin/cat", "/tmp/worker-marker"]) == "retained\n"
        )
        invoke("apply", replay, expected=1)
        checked(
            "controller_selected_restart_uses_a_new_attempt_and_the_original_private_disk"
        )
        deliver(step(id, "stop"))
        stopped_again = wait(
            lambda: (
                row
                if (row := observation(id, "stopped"))
                and row["ownership"]
                and row["ownership"]["cleanup"] == "termination_confirmed"
                else None
            )
        )
        deliver(step(id, "remove", observed=stopped_again["instance"]["observed"]))
        wait(lambda: observation(id, "removed"))
        assert not (worker / "instances" / id).exists()
        checked("explicit_removal_cleans_all_retained_attempts_after_termination")
        auto_spec = {
            **spec,
            "name": "automatic",
            "auto_remove": True,
            "argv": ["/bin/sh", "-c", "echo completed; sleep 1"],
        }
        automatic = invoke(
            "source",
            {"request_id": str(uuid.uuid4()), "spec": auto_spec},
            directory=source,
        )
        deliver(automatic)
        auto_id = automatic["instance"]["id"]
        completed = wait(
            lambda: (
                row
                if (row := observation(auto_id, "stopped"))
                and row["completion"]
                and row["ownership"]["cleanup"] == "termination_confirmed"
                else None
            )
        )
        assert completed["instance"]["desired"] == "running"
        assert (worker / "instances" / auto_id / "private.ext4").exists()
        assert b"completed" in base64.b64decode(
            completed["completion"]["application"]["bytes"]
        )
        deliver(step(auto_id, "remove", observed=completed["instance"]["observed"]))
        removed = wait(lambda: observation(auto_id, "removed"))
        assert removed["completion"] and not (worker / "instances" / auto_id).exists()
        assert invoke(
            "ack",
            {
                "instance": auto_id,
                "attempt": removed["instance"]["attempt"],
                "sequence": removed["sequence"],
            },
        )
        checked(
            "automatic_completion_retains_logs_and_waits_for_controller_authorized_removal"
        )
        agent.terminate()
        assert agent.wait(timeout=15) == 0
        before_fence = (worker / "worker.db").read_bytes()
        (worker / "recovery.json").write_text("{}\n")
        diagnostic = run(
            "worker", "--state-dir", worker, "--diagnostic-unjailed", expected=1
        )
        assert "state recovery is incomplete" in diagnostic
        assert (worker / "worker.db").read_bytes() == before_fence
        (worker / "recovery.json").unlink()
        checked(
            "recovery_fence_refuses_agent_startup_before_modifying_accepted_history"
        )
        assert (
            not (worker / "controller.db").exists()
            and not (worker / "controller.db.raft").exists()
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve failures and terminate owned execution
        report["error"] = traceback.format_exc()
    finally:
        try:
            # Stop actual owned VMMs even if a protocol assertion failed. Their
            # supervisors then finish durable shutdown; never erase live state.
            for path in (worker / "attempts").glob("*/status.json"):
                saved = json.loads(path.read_bytes())
                if saved.get("runtime", {}).get("kind") == "running" and process(
                    saved["runtime"]["process"]
                ):
                    identity = saved["runtime"]["process"]
                    if process(identity):
                        os.kill(identity["pid"], 15)
            wait(
                lambda: all(
                    not process(json.loads(p.read_bytes())["supervisor"])
                    for p in (worker / "attempts").glob("*/status.json")
                ),
                timeout=35,
            )
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
        except Exception:  # noqa: BLE001 - retain unsafe-to-remove state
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
