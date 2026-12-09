#!/usr/bin/env python3
"""Boot real VMs from accepted worker intent without a worker controller DB.

The local Rust probe injects fixture commands and supplies image files. This
qualifies the runtime, not remote command dispatch or authenticated image transfer.
"""

import base64
import copy
import json
import os
import shutil
import subprocess
import uuid

from acceptance_arguments import PROBE, suite_parser
from acceptance_http import unused_port
from acceptance_process import process, wait_until
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from guest_images import digest


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", probe=PROBE)
    args = parser.parse_args()
    with suite(
        args,
        "capsid-wi-",
        actual_separate_machine=False,
        scope="real CLI agent and microVM runtime on one kernel; local fixture command injection and image copy; no remote command dispatch",
    ) as report:
        root, report_dir = report.root, report.directory
        shutil.copyfile(__file__, report_dir / "driver.py")
        node, state, source = (root / name for name in ("node", "s", "source"))
        state.mkdir(mode=0o700)
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "config")
        capsid = args.capsid.resolve()
        assets = args.assets.resolve()
        probe = args.probe.resolve()
        report["guest_assets"] = json.loads(assets.read_bytes())
        report["probe_sha256"] = digest(probe)
        session = CliSession(capsid, state, report_dir, True, assets, worker=False)
        cluster = Cluster(report, session, 1, cpus=None)
        worker = cluster.workers[0].root
        commands = []
        sequence = 0

        def run(*arguments, expected=0):
            result = subprocess.run(
                [str(capsid), "--json", *map(str, arguments)],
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

        def start_agent():
            child = cluster.start(0, ingress=False, expect_online=False)

            def ready():
                if child.poll() is not None:
                    raise RuntimeError(
                        f"worker exited {child.returncode}; inspect the agent logs in {report_dir}"
                    )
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

            return child, wait_until(ready, timeout=35)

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
                "command": {
                    "protocol": execution_version,
                    "sequence": sequence,
                    **value,
                },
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
                        if result["kind"] == "exec"
                        and result["state"]["kind"] == "exited"
                        else None
                    )

                reply = wait_until(finished, timeout=35)
            assert reply["kind"] == "exec" and reply["state"]["kind"] == "exited", reply
            assert reply["state"]["outcome"] == {"kind": "code", "value": 0}, reply
            return base64.b64decode(reply["state"]["stdout"]).decode()

        def snapshot(attempt):
            return json.loads(
                (worker / "attempts" / attempt / "status.json").read_bytes()
            )

        execution_version = invoke("version")["cluster_protocol_version"]
        report["execution_version"] = execution_version
        session.start()
        session.command("image", "import", args.layout.resolve(), "--name", "base")
        selected = session.json("image", "inspect", "base")["preparation"]["state"][
            "image"
        ]["id"]
        endpoint = f"127.0.0.1:{unused_port()}"
        session.command("cluster", "init", "--endpoint", endpoint)
        grant = root / "worker.json"
        session.command("cluster", "token", "--output", grant)
        run("node", "join", "--state-dir", worker, "--enrollment-file", grant)
        agent, before = start_agent()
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
        running = wait_until(lambda: observation(id, "running"), timeout=35)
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
        report.check(
            "accepted_ordered_command_boots_a_real_vm_once_without_a_worker_controller_database"
        )
        old_ack = {"instance": id, "attempt": attempt, "sequence": running["sequence"]}
        session.crash_daemon()
        wait_until(
            lambda: status()["record"]["state"]["kind"] == "disconnected", timeout=35
        )
        assert agent.poll() is None and process(vmm)
        assert guest(attempt, ["/bin/cat", "/tmp/worker-marker"]) == "retained\n"
        session.start()
        wait_until(
            lambda: status()["record"]["state"]["kind"] == "connected", timeout=35
        )
        report.check(
            "controller_outage_preserves_cached_execution_and_private_guest_data"
        )
        agent.kill()
        agent.wait(timeout=10)
        assert process(vmm)
        agent, restarted = start_agent()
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
        report.check(
            "agent_sigkill_and_reconnect_adopt_the_same_vm_and_fence_the_old_process_envelope"
        )
        stopped_command = step(id, "stop")
        deliver(stopped_command)
        stopped = wait_until(
            lambda: (
                row
                if (row := observation(id, "stopped"))
                and row["ownership"]
                and row["ownership"]["cleanup"] == "termination_confirmed"
                else None
            ),
            timeout=35,
        )
        assert not process(vmm)
        assert not invoke("ack", old_ack)
        assert observation(id)["sequence"] >= stopped["sequence"]
        report.check(
            "stop_waits_for_actual_termination_and_a_stale_ack_cannot_discard_newer_proof"
        )
        start = step(id, "start", observed=stopped["instance"]["observed"])
        _, _ = deliver(start)
        next_attempt = start["instance"]["attempt"]
        wait_until(lambda: observation(id, "running"), timeout=35)
        assert (
            next_attempt != attempt
            and guest(next_attempt, ["/bin/cat", "/tmp/worker-marker"]) == "retained\n"
        )
        invoke("apply", replay, expected=1)
        report.check(
            "controller_selected_restart_uses_a_new_attempt_and_the_original_private_disk"
        )
        deliver(step(id, "stop"))
        stopped_again = wait_until(
            lambda: (
                row
                if (row := observation(id, "stopped"))
                and row["ownership"]
                and row["ownership"]["cleanup"] == "termination_confirmed"
                else None
            ),
            timeout=35,
        )
        deliver(step(id, "remove", observed=stopped_again["instance"]["observed"]))
        wait_until(lambda: observation(id, "removed"), timeout=35)
        assert not (worker / "instances" / id).exists()
        report.check("explicit_removal_cleans_all_retained_attempts_after_termination")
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
        completed = wait_until(
            lambda: (
                row
                if (row := observation(auto_id, "stopped"))
                and row["completion"]
                and row["ownership"]["cleanup"] == "termination_confirmed"
                else None
            ),
            timeout=35,
        )
        assert completed["instance"]["desired"] == "running"
        assert (worker / "instances" / auto_id / "private.ext4").exists()
        assert b"completed" in base64.b64decode(
            completed["completion"]["application"]["bytes"]
        )
        deliver(step(auto_id, "remove", observed=completed["instance"]["observed"]))
        removed = wait_until(lambda: observation(auto_id, "removed"), timeout=35)
        assert removed["completion"] and not (worker / "instances" / auto_id).exists()
        assert invoke(
            "ack",
            {
                "instance": auto_id,
                "attempt": removed["instance"]["attempt"],
                "sequence": removed["sequence"],
            },
        )
        report.check(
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
        report.check(
            "recovery_fence_refuses_agent_startup_before_modifying_accepted_history"
        )
        assert (
            not (worker / "controller.db").exists()
            and not (worker / "controller.db.raft").exists()
        )
        report.succeed()


if __name__ == "__main__":
    main()
