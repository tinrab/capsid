#!/usr/bin/env python3
"""Exercise automatic cleanup and retained results through the real CLI and KVM."""

import argparse
import json
import os
import re
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
BARRIER = (
    "echo waiting; while [ ! -e /tmp/finish ]; do sleep 1; done; echo finished; exit 7"
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--lease-probe", type=Path, default=REPO / "target/debug/examples/disk_lease"
    )
    parser.add_argument(
        "--older",
        type=Path,
        help="optional host executable built before automatic removal",
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-auto-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/identity"
    )
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.lease_probe, probe)
    probe.chmod(0o700)
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, identities, children, sessions = [], [], [], [session]
    clean = False
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_bytes()),
        "host_kernel": os.uname().release,
        "faults_injected": args.faults,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def arguments(
        name, command=None, request=None, auto=True, detached=False, mounts=()
    ):
        values = [
            "run",
            "--name",
            name,
            "--request-id",
            request or str(uuid.uuid4()),
            "--prepared",
            str(args.prepared),
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
        ]
        if auto:
            values.append("--rm")
        if detached:
            values.append("-d")
        for mount in mounts:
            values.extend(["--mount", mount])
        if command is not None:
            values.extend(["--", "/bin/sh", "-c", command])
        return values

    def spawn(values):
        child = subprocess.Popen(
            [str(session.cell), "--socket", str(session.socket_path), *values],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=session.environment,
        )
        children.append(child)
        return child

    def finish(child, expected):
        stdout, stderr = child.communicate(timeout=60)
        assert child.returncode == expected, (child.returncode, stdout, stderr)
        return stdout, stderr

    def selected(result):
        match = re.search(r"instance ([0-9a-f-]{36}) attempt", result.stderr)
        assert match, result
        return session.inspect(match[1])

    def running(name):
        def poll():
            return next(
                (
                    value
                    for value in json.loads(session.command("ps", "--json"))
                    if value["spec"]["name"] == name
                    and value["observed"]["kind"] == "running"
                ),
                None,
            )

        instance = session.wait(poll, timeout=30)
        status = json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )
        identities.extend([status["supervisor"], status["vmm"]["process"]])
        return instance, status

    def removed(instance, target=session):
        value = target.wait(
            lambda: (
                value
                if (value := target.inspect(instance["id"]))["observed"]["kind"]
                == "removed"
                else None
            ),
            timeout=30,
        )
        assert not (target.root / "instances" / instance["id"]).exists()
        assert not (target.root / "attempts" / instance["attempt"]).exists()
        assert value["completion"]["attempt"]["id"] == instance["attempt"]
        return value

    def release_application(name):
        session.command("exec", name, "--", "/bin/busybox", "touch", "/tmp/finish")

    def kill(identity):
        subprocess.run(
            [str(probe), "kill", str(identity["pid"]), str(identity["start_ticks"])],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        session.wait(lambda: not process(identity))

    try:
        session.start()
        request = str(uuid.uuid4())
        fast = arguments("fast", "echo actual-output; exit 37", request=request)
        result = session.execute(*fast, expected=37)
        assert (
            result.stdout == "actual-output\n" and "actual-output" not in result.stderr
        )
        first = selected(result)
        removed(first)
        assert first["completion"]["attempt"]["observed"] == {
            "kind": "stopped",
            "outcome": {"kind": "code", "value": 37},
        }
        assert json.loads(session.command("ps", "--json")) == []
        assert (root / "images" / first["spec"]["image"]).is_dir()
        checked(
            "fast_foreground_job_returns_actual_output_and_exit_status_after_automatic_cleanup"
        )

        signalled = session.execute(*arguments("signal", "kill -TERM $$"), expected=143)
        removed(selected(signalled))
        checked("signal_exit_is_preserved_without_inventing_a_successful_result")

        session.command(*arguments("fast", auto=False, detached=True))
        replacement, status = running("fast")
        replay = session.execute(*fast, expected=37)
        assert replay.stdout == "actual-output\n"
        assert session.inspect("fast")["id"] == replacement["id"]
        assert process(status["vmm"]["process"])
        changed = list(fast)
        changed.remove("--rm")
        assert "request" in session.execute(*changed, expected=1).stderr
        session.command("stop", "fast")
        assert session.inspect("fast")["observed"]["kind"] == "stopped"
        assert session.inspect("fast").get("completion") is None
        session.command("rm", "fast")
        checked(
            "creation_retry_after_name_reuse_keeps_old_result_and_policy_without_touching_replacement"
        )

        session.command(*arguments("detached", BARRIER, detached=True))
        detached, before = running("detached")
        session.crash_daemon()
        session.start()
        assert session.inspect("detached")["attempt"] == detached["attempt"]
        assert process(before["vmm"]["process"])
        release_application("detached")
        final = removed(detached)
        assert final["completion"]["attempt"]["observed"]["outcome"]["value"] == 7
        assert session.command("logs", detached["id"]) == "waiting\nfinished\n"
        assert session.command("logs", detached["id"], "--serial")
        checked(
            "detached_policy_survives_controller_restart_and_retains_logs_after_cleanup"
        )

        child = spawn(arguments("disconnected", BARRIER))
        disconnected, before = running("disconnected")
        child.terminate()
        child.communicate(timeout=5)
        assert process(before["vmm"]["process"])
        session.crash_daemon()
        session.start()
        release_application("disconnected")
        removed(disconnected)
        checked(
            "losing_foreground_client_does_not_stop_application_or_disable_persisted_cleanup"
        )

        child = spawn(arguments("paused", BARRIER))
        paused, _ = running("paused")
        assert select.select([child.stdout], [], [], 10)[0]
        assert child.stdout.readline() == "waiting\n"
        child.send_signal(signal.SIGSTOP)
        release_application("paused")
        removed(paused)
        session.command(*arguments("paused", auto=False, detached=True))
        newer, status = running("paused")
        child.send_signal(signal.SIGCONT)
        stdout, _ = finish(child, 7)
        assert stdout == "finished\n"
        assert session.inspect("paused")["id"] == newer["id"]
        assert process(status["vmm"]["process"])
        session.command("stop", "paused")
        session.command("rm", "paused")
        checked(
            "paused_attached_client_resumes_original_receipt_after_instance_name_has_been_reused"
        )

        large_command = "echo waiting; while [ ! -e /tmp/finish ]; do sleep 1; done; /bin/busybox head -c 81920 /dev/zero | /bin/busybox tr '\\000' x; echo; exit 23"
        child = spawn(arguments("bounded-output", large_command))
        bounded, _ = running("bounded-output")
        assert select.select([child.stdout], [], [], 10)[0]
        assert child.stdout.readline() == "waiting\n"
        child.send_signal(signal.SIGSTOP)
        release_application("bounded-output")
        completed = removed(bounded)
        assert completed["completion"]["application_end"] == 81929
        child.send_signal(signal.SIGCONT)
        stdout, stderr = finish(child, 23)
        assert stdout == "x" * 65535 + "\n"
        assert "log history was truncated" in stderr
        checked(
            "paused_client_receives_bounded_final_output_tail_and_truncation_notice_with_actual_exit"
        )

        volume = json.loads(
            session.command("volume", "create", "data", "--size", "32MiB", "--json")
        )
        stored = session.execute(
            *arguments(
                "stored",
                "echo persistent > /data/marker; echo saved",
                mounts=["volume=data,target=/data"],
            )
        )
        removed(selected(stored))
        assert stored.stdout == "saved\n"
        info = json.loads(session.command("volume", "inspect", "data"))
        assert info["volume"]["id"] == volume["id"] and info["instances"] == []
        read = session.execute(
            *arguments(
                "read", "cat /data/marker", mounts=["volume=data,target=/data,mode=ro"]
            )
        )
        assert read.stdout == "persistent\n"
        removed(selected(read))
        session.command("volume", "rm", "data")
        checked(
            "automatic_removal_releases_references_and_preserves_named_volume_contents_for_another_instance"
        )

        cold_request = str(uuid.uuid4())
        cold_args = [
            "run",
            "--rm",
            "--name",
            "cold",
            "--request-id",
            cold_request,
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            f"{registry.authority}/test/app:latest",
        ]
        cold = session.execute(*cold_args)
        assert cold.stdout == "works\n"
        cold_instance = selected(cold)
        removed(cold_instance)
        assert cold_instance["creation_input"]["run"]["auto_remove"]
        catalog = json.loads(
            session.command("image", "inspect", f"{registry.authority}/test/app:latest")
        )
        assert catalog["preparation"]["state"]["kind"] == "ready"
        session.command("image", "prune", "--all", "--json")
        before = len(registry.records)
        assert session.execute(*cold_args).stdout == "works\n"
        assert len(registry.records) == before
        checked(
            "cold_registry_acquisition_persists_auto_remove_policy_and_receipt_retry_needs_no_evicted_image"
        )

        session.command(
            "volume",
            "create",
            "owned",
            "--size",
            "32MiB",
            "--uid",
            "1001",
            "--gid",
            "1002",
        )
        registry.selected = registry.other
        session.command("pull", f"{registry.authority}/test/app:latest", "--json")
        named_args = [
            "run",
            "--rm",
            "--name",
            "nonroot",
            "--request-id",
            str(uuid.uuid4()),
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            "--mount",
            "volume=owned,target=/workspace/data",
            "--entrypoint",
            "/bin/sh",
            f"{registry.authority}/test/app:latest",
            "--",
            "-c",
            "id -u; echo named-data > /workspace/data/marker; exit 29",
        ]
        nonroot = session.execute(*named_args, expected=29)
        assert nonroot.stdout == "1001\n"
        named_instance = selected(nonroot)
        removed(named_instance)
        assert (
            named_instance["spec"]["auto_remove"]
            and named_instance["creation_input"]["run"]["auto_remove"]
        )
        registry.selected = registry.primary
        session.command("pull", f"{registry.authority}/test/app:latest", "--json")
        assert session.execute(*named_args, expected=29).stdout == "1001\n"
        read = session.execute(
            *arguments(
                "read-owned",
                "cat /data/marker",
                mounts=["volume=owned,target=/data,mode=ro"],
            )
        )
        assert read.stdout == "named-data\n"
        removed(selected(read))
        session.command("volume", "rm", "owned")
        checked(
            "nonroot_oci_run_preserves_policy_owned_volume_and_original_receipt_after_image_alias_changes"
        )

        bad = arguments("bad-start") + ["--", "/cell-no-such-executable"]
        failed = selected(session.execute(*bad, expected=1))
        failure = removed(failed)["completion"]["attempt"]["observed"]
        assert failure["kind"] == "failed" and failure["stage"] == "application"
        assert failure["reason"]
        checked(
            "startup_failure_cleans_owned_files_and_retains_its_actual_stage_and_diagnostic"
        )

        lost_request = str(uuid.uuid4())
        lost_args = arguments("unknown", BARRIER, request=lost_request, detached=True)
        session.command(*lost_args)
        lost, status = running("unknown")
        kill(status["vmm"]["process"])
        session.wait(
            lambda: session.inspect(lost["id"])["observed"]["kind"] == "unknown"
        )
        assert (root / "instances" / lost["id"] / "private.ext4").is_file()
        assert "completion" not in session.inspect(lost["id"])
        session.command("stop", lost["id"])
        unknown = removed(lost)
        assert unknown["completion"]["attempt"]["observed"] == {
            "kind": "stopped",
            "outcome": None,
        }
        retry = [value for value in lost_args if value != "-d"]
        session.execute(*retry, expected=125)
        checked(
            "unobserved_vmm_loss_retains_data_until_explicit_stop_then_preserves_unknown_exit_on_retry"
        )

        if args.faults:
            for checkpoint in (
                "worker_auto_remove",
                "worker_auto_remove_committed",
                "worker_deleting",
                "worker_deleted_attempt",
            ):
                flag = faults / checkpoint
                flag.with_suffix(".reached").unlink(missing_ok=True)
                flag.touch(mode=0o600)
                values = arguments(checkpoint, "echo crash-result; exit 19")
                child = spawn(values)
                marker = session.wait(
                    lambda flag=flag: json.loads(
                        flag.with_suffix(".reached").read_bytes()
                    ),
                    timeout=30,
                )
                assert marker["process"]["pid"] == session.daemon.pid
                attempt = marker["attempt"]
                session.crash_daemon()
                if checkpoint == "worker_auto_remove":
                    # Both processes are confirmed dead at this checkpoint.
                    # Simulate the prior-boot recovery branch without rebooting
                    # the host or treating a live process as terminated.
                    path = root / "attempts" / attempt / "status.json"
                    snapshot = json.loads(path.read_bytes())
                    assert snapshot["vmm"]["kind"] == "exited"
                    assert not process(snapshot["supervisor"])
                    snapshot["host_boot_id"] = "simulated-prior-boot"
                    path.write_text(json.dumps(snapshot))
                    with sqlite3.connect(root / "worker.db") as database:
                        record = json.loads(
                            database.execute(
                                "SELECT record FROM attempts WHERE id=?", [attempt]
                            ).fetchone()[0]
                        )
                        assert record["cleanup"] == "termination_confirmed"
                        record["host_boot_id"] = "simulated-prior-boot"
                        database.execute(
                            "UPDATE attempts SET record=? WHERE id=?",
                            [json.dumps(record), attempt],
                        )
                flag.unlink()
                child.communicate(timeout=10)
                session.start()
                replay = session.execute(*values, expected=19)
                assert replay.stdout == "crash-result\n"
                recovered = selected(replay)
                assert recovered["attempt"] == attempt
                removed(recovered)
                checked(
                    f"controller_loss_at_{checkpoint}_keeps_one_execution_result_and_resumes_cleanup"
                )

        if args.older:
            legacy_dir = args.report_dir / "legacy"
            legacy_dir.mkdir(mode=0o700)
            legacy_root = Path(
                scratch.mkdtemp(prefix="cell-auto-old-", default_dir="/var/tmp")
            )
            legacy = CliSession(
                args.older,
                legacy_root,
                legacy_dir,
                args.diagnostic_unjailed,
                args.assets,
            )
            sessions.append(legacy)
            legacy.start()
            legacy.command(*arguments("legacy", auto=False, detached=True))
            old = legacy.inspect("legacy")
            old_status = json.loads(
                (legacy_root / "attempts" / old["attempt"] / "status.json").read_bytes()
            )
            identities.extend([old_status["supervisor"], old_status["vmm"]["process"]])
            old_binary = legacy.cell
            report["older_cell_sha256"] = digest(old_binary)
            current = legacy_root / "test-bin/current"
            shutil.copyfile(session.cell, current)
            current.chmod(0o700)
            legacy.cell = current
            rejected_flag = legacy.execute(
                *arguments("unsupported", "echo must-not-run"), expected=1
            )
            assert (
                "selected daemon does not support automatic removal"
                in rejected_flag.stderr
            )
            assert len(json.loads(legacy.command("ps", "--json"))) == 1
            checked(
                "older_daemon_capability_is_rejected_before_acquisition_or_instance_creation"
            )
            legacy.crash_daemon()
            legacy.start()
            assert legacy.inspect("legacy")["attempt"] == old["attempt"]
            assert not legacy.inspect("legacy")["spec"].get("auto_remove", False)
            legacy.command("stop", "legacy")
            assert legacy.inspect("legacy")["observed"]["kind"] == "stopped"
            assert (legacy_root / "instances" / old["id"] / "private.ext4").is_file()
            legacy.command("rm", "legacy")
            legacy.stop_daemon()
            rejected = subprocess.run(
                [
                    str(old_binary),
                    "--socket",
                    str(legacy.socket_path),
                    "daemon",
                    "--state-dir",
                    str(legacy_root),
                    "--diagnostic-unjailed",
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert (
                rejected.returncode == 1
                and "unsupported database schema" in rejected.stderr
            ), rejected
            checked(
                "upgrade_preserves_legacy_retention_and_actual_older_executable_rejects_upgraded_state"
            )

        assert json.loads(session.command("ps", "--json")) == []
        assert list((root / "instances").iterdir()) == []
        assert list((root / "attempts").iterdir()) == []
        assert all(not process(identity) for identity in identities)
        clean = True
    finally:
        for flag in faults.iterdir():
            if flag.suffix != ".reached":
                flag.unlink()
        for child in children:
            if child.poll() is None:
                child.send_signal(signal.SIGCONT)
                child.kill()
            child.communicate(timeout=10)
        for active in sessions:
            try:
                if active.daemon is not None and active.daemon.poll() is None:
                    for instance in json.loads(active.command("ps", "--json")):
                        active.command("stop", instance["id"])
                        if instance["spec"].get("auto_remove", False):
                            removed(instance, target=active)
                        else:
                            active.command("rm", instance["id"])
                    for volume in json.loads(active.command("volume", "ls", "--json")):
                        active.command("volume", "rm", volume["id"])
            except Exception:  # noqa: BLE001 - preserve evidence after cleanup failure.
                clean = False
                traceback.print_exc()
            finally:
                active.stop_daemon()
        if any(process(identity) for identity in identities):
            clean = False
        registry.close()
        report["processes"] = identities
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        for active in sessions:
            if clean:
                shutil.rmtree(active.root)
            else:
                print(
                    f"state retained at {active.root}; confirm VM termination before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} automatic-removal checks through real KVM")
    return 0 if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - retain failure reports.
        traceback.print_exc()
        sys.exit(1)
