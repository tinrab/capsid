#!/usr/bin/env python3
"""Verify retained-instance start, attempt history, retries, and crash recovery."""

import argparse
import json
import os
import select
import shutil
import signal
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites
from test_copy import RawCopy

REPO = Path(__file__).resolve().parent.parent
APPLICATION = b"""#!/bin/sh
count=$(cat /tmp/count)
count=$((count + 1))
echo "$count" > /tmp/count
echo "boot-$count"
if [ "$(cat /tmp/exit-next 2>/dev/null)" = yes ]; then exit 23; fi
trap 'exit 0' TERM INT
while :; do sleep 1; done
"""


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
        "--older", type=Path, help="executable built before retained-instance start"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--faults", action="store_true", help="requires a fault-injection executable"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-start-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, identities, children = [], [], []
    sessions = [session]
    clean, connection, follower, disk_backup, registry = False, None, None, None, None
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_bytes()),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "host_kernel": os.uname().release,
        "faults_injected": args.faults,
    }

    def spawn(*arguments):
        child = subprocess.Popen(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                *map(str, arguments),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=session.environment,
        )
        children.append(child)
        return child

    def finish(child, expected=0):
        stdout, stderr = child.communicate(timeout=60)
        assert child.returncode == expected, (child.returncode, stdout, stderr)
        return stdout

    def run(name="restart"):
        session.command(
            "run",
            "-d",
            "--name",
            name,
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        return session.inspect(name)

    def start(request=None, expected=0, attach=False):
        arguments = ["start", "restart", "--request-id", request or str(uuid.uuid4())]
        arguments += ["--attach"] if attach else ["--json"]
        result = session.execute(*arguments, expected=expected)
        return result if attach or expected else json.loads(result.stdout)

    def history():
        return json.loads(session.command("attempts", "restart", "--json"))

    def running(count):
        session.wait(
            lambda: session.inspect("restart")["observed"]["kind"] == "running"
        )
        session.wait(
            lambda: (
                session.command("exec", "restart", "--", "cat", "/tmp/count").strip()
                == str(count)
            )
        )
        instance = session.inspect("restart")
        snapshot = json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )
        identities.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])
        session.wait(lambda: f"boot-{count}\n" in session.command("logs", "restart"))
        return instance

    def empty_management():
        return not list((root / "management").iterdir()) and not list(
            (root / "management-gc").iterdir()
        )

    try:
        session.start()
        original = run()
        initial_snapshot = json.loads(
            (root / "attempts" / original["attempt"] / "status.json").read_bytes()
        )
        identities.extend(
            [initial_snapshot["supervisor"], initial_snapshot["vmm"]["process"]]
        )
        program = root / "program"
        program.write_bytes(APPLICATION)
        program.chmod(0o755)
        session.command("cp", program, "restart:/app/hello")
        copied = root / "copy-source"
        copied.write_bytes(b"before application update\n")
        copy_request = str(uuid.uuid4())
        copy_receipt = json.loads(
            session.command(
                "cp",
                copied,
                "restart:/tmp/retained",
                "--request-id",
                copy_request,
                "--json",
            )
        )
        session.command(
            "exec",
            "restart",
            "--",
            "sh",
            "-c",
            "echo 1 > /tmp/count; echo retained > /tmp/retained",
        )
        session.command("stop", "restart")
        session.wait(lambda: not process(initial_snapshot["supervisor"]))
        first_logs = session.command("logs", "restart")
        request = str(uuid.uuid4())
        lost = session.send(
            f"/v1/instances/{original['id']}/start", {"request_id": request}
        )
        session.wait(
            lambda: session.inspect("restart")["attempt"] != original["attempt"]
        )
        lost.close()
        second = running(2)
        operation = start(request)
        assert operation["attempt"] == second["attempt"]
        assert second["id"] == original["id"] and second["spec"] == original["spec"]
        assert second["previous_attempt"] == original["attempt"]
        assert (
            session.command("exec", "restart", "--", "cat", "/tmp/retained")
            == "retained\n"
        )
        assert not process(initial_snapshot["supervisor"]) and not process(
            initial_snapshot["vmm"]["process"]
        )
        checks.append(
            "lost_start_response_retries_one_new_attempt_with_the_same_instance_configuration_and_disk"
        )

        assert (
            json.loads(
                session.command(
                    "cp",
                    copied,
                    "restart:/tmp/retained",
                    "--request-id",
                    copy_request,
                    "--json",
                )
            )
            == copy_receipt
        )
        assert (
            session.command("exec", "restart", "--", "cat", "/tmp/retained")
            == "retained\n"
        )
        checks.append(
            "upload_receipts_survive_application_restart_without_overwriting_later_application_data"
        )

        session.crash_daemon()
        session.start()
        assert start(request) == operation
        assert session.inspect("restart")["attempt"] == second["attempt"]
        assert session.command("exec", "restart", "--", "cat", "/tmp/count") == "2\n"
        checks.append(
            "controller_restart_preserves_the_started_vm_and_start_request_identity"
        )

        attempts = history()
        assert [a["id"] for a in attempts] == [original["attempt"], second["attempt"]]
        assert attempts[0]["observed"]["kind"] == "stopped"
        assert (
            json.loads(
                session.command("inspect", "restart", "--attempt", original["attempt"])
            )
            == attempts[0]
        )
        assert (
            session.command("logs", "restart", "--attempt", original["attempt"])
            == first_logs
        )
        assert "boot-2" not in first_logs
        checks.append(
            "historical_outcomes_inspection_and_logs_are_separate_from_the_current_attempt"
        )

        follower = spawn("logs", "-f", "restart")
        assert select.select([follower.stdout], [], [], 5)[0]
        prefix = follower.stdout.readline()
        assert "boot-2" in prefix
        follower.send_signal(signal.SIGSTOP)
        session.command("stop", "restart")
        third_operation = start()
        third = running(3)
        follower.send_signal(signal.SIGCONT)
        followed = prefix + finish(follower)
        follower = None
        assert "boot-3" not in followed
        assert third_operation["attempt"] == third["attempt"]
        assert start(request) == operation
        assert session.inspect("restart")["attempt"] == third["attempt"]
        session.command("stop", "restart")
        old_attach = start(request, attach=True)
        assert "boot-2" in old_attach.stdout and "boot-3" not in old_attach.stdout
        assert session.inspect("restart")["observed"]["kind"] == "stopped"
        checks.append(
            "followers_and_late_attached_start_retries_stay_on_their_selected_attempt"
        )

        concurrent = [
            spawn("start", "restart", "--json", "--request-id", str(uuid.uuid4()))
            for _ in range(2)
        ]
        results = [(child, *child.communicate(timeout=60)) for child in concurrent]
        assert sorted(child.returncode for child, _, _ in results) == [0, 1], results
        running(4)
        session.command("stop", "restart")
        same = str(uuid.uuid4())
        concurrent = [
            spawn("start", "restart", "--json", "--request-id", same) for _ in range(2)
        ]
        replies = [json.loads(finish(child)) for child in concurrent]
        assert replies[0] == replies[1]
        fifth = running(5)
        assert replies[0]["attempt"] == fifth["attempt"]
        checks.append(
            "competing_starts_select_one_attempt_and_identical_concurrent_requests_share_it"
        )

        stale = session.send(
            f"/v1/instances/{original['id']}/stop",
            {"request_id": str(uuid.uuid4()), "expected_attempt": original["attempt"]},
        )
        response = stale.getresponse()
        assert response.status == 409, response.read()
        response.read()
        stale.close()
        assert session.inspect("restart")["observed"]["kind"] == "running"
        other = run("other")
        assert (
            "does not belong"
            in session.execute(
                "logs", "other", "--attempt", original["attempt"], expected=1
            ).stderr
        )
        assert (
            "does not belong"
            in session.execute(
                "inspect", "other", "--attempt", original["attempt"], expected=1
            ).stderr
        )
        session.command("stop", other["id"])
        session.command("rm", other["id"])
        checks.append(
            "attempt_scoped_stop_and_history_queries_cannot_target_another_execution"
        )

        session.command("stop", "restart")
        before = session.inspect("restart")
        connection = RawCopy(
            session,
            str(uuid.uuid4()),
            {"kind": "upload", "path": list(b"/tmp/held"), "identity": "0" * 64},
            target="restart",
        )
        assert connection.status == 101
        blocked = start(expected=1)
        assert "file-management operation" in blocked.stderr
        assert session.inspect("restart")["attempt"] == before["attempt"]
        connection.close()
        connection = None
        session.wait(empty_management, timeout=20)
        checks.append(
            "active_management_guest_blocks_start_without_changing_application_intent"
        )

        mode = root / "mode"
        mode.write_text("yes\n")
        session.command("cp", mode, "restart:/tmp/exit-next")
        attached = start(attach=True, expected=23)
        assert "boot-6" in attached.stdout
        assert session.inspect("restart")["observed"] == {
            "kind": "stopped",
            "outcome": {"kind": "code", "value": 23},
        }
        assert history()[-2]["observed"]["kind"] == "stopped"
        checks.append(
            "attached_start_streams_new_attempt_output_and_returns_its_application_exit_status"
        )

        disk = root / "instances" / original["id"] / "private.ext4"
        before = session.inspect("restart")
        session.wait(
            lambda: (
                not process(
                    json.loads(
                        (
                            root / "attempts" / before["attempt"] / "status.json"
                        ).read_bytes()
                    )["supervisor"]
                )
            )
        )
        disk_backup = disk.with_name("retained-backup.ext4")
        disk.rename(disk_backup)
        denied = start(expected=1)
        assert "refusing to create an empty replacement" in denied.stderr
        assert not disk.exists()
        assert session.inspect("restart")["attempt"] == before["attempt"]
        disk_backup.rename(disk)
        disk_backup = None
        checks.append(
            "missing_retained_disk_is_rejected_without_allocating_an_attempt_or_empty_replacement"
        )

        if args.faults:
            faults = root / "faults"
            faults.mkdir(mode=0o700, exist_ok=True)
            mode.write_text("no\n")
            session.command("cp", mode, "restart:/tmp/exit-next")
            for count, boundary in [
                (7, "worker_reserved"),
                (8, "worker_launch_intent"),
            ]:
                flag = faults / boundary
                flag.touch()
                requested = str(uuid.uuid4())
                child = spawn("start", "restart", "--json", "--request-id", requested)
                # This checkpoint blocks the actor, so observe its owned marker.
                marker = flag.with_suffix(".reached")
                deadline = time.monotonic() + 30
                while not marker.exists() and time.monotonic() < deadline:
                    assert session.daemon.poll() is None
                    time.sleep(0.05)
                assert marker.exists(), boundary
                attempt_id = json.loads(marker.read_bytes())["attempt"]
                session.crash_daemon()
                child.communicate(timeout=10)
                flag.unlink()
                session.start()
                retried = start(requested)
                assert retried["attempt"] == attempt_id
                assert running(count)["attempt"] == attempt_id
                session.command("stop", "restart")
                checks.append(
                    f"controller_loss_at_{boundary}_recovers_the_same_attempt_without_replaying_launch"
                )

            flag = faults / "worker_reserved"
            marker = flag.with_suffix(".reached")
            marker.unlink(missing_ok=True)
            flag.touch()
            child = spawn("start", "restart", "--json")
            deadline = time.monotonic() + 30
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            assert marker.exists()
            disk_backup = disk.with_name("retained-backup.ext4")
            disk.rename(disk_backup)
            flag.unlink()
            finish(child, expected=1)
            assert not disk.exists()
            session.wait(
                lambda: session.inspect("restart")["observed"]["kind"] == "failed"
            )
            failed = session.inspect("restart")
            session.wait(
                lambda: (
                    not process(
                        json.loads(
                            (
                                root / "attempts" / failed["attempt"] / "status.json"
                            ).read_bytes()
                        )["supervisor"]
                    )
                )
            )
            disk_backup.rename(disk)
            disk_backup = None
            start()
            running(9)
            session.command("stop", "restart")
            checks.append(
                "disk_loss_after_start_admission_fails_without_formatting_and_explicit_retry_preserves_data"
            )

        registry = RegistryFixture(
            REPO / "fixtures/oci/identity", REPO / "fixtures/oci/hello"
        )
        reference = f"{registry.authority}/test/app:latest"
        session.daemon_args += ("--registry-http-loopback", registry.authority)
        session.crash_daemon()
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "nonroot",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--env",
            "VALUE=retained",
            reference,
        )
        nonroot = session.inspect("nonroot")
        session.command(
            "exec", "nonroot", "--", "sh", "-c", "echo persisted > /workspace/retained"
        )
        session.command("stop", "nonroot")
        registry.selected = registry.other
        selected = json.loads(session.command("pull", reference, "--json"))
        assert selected["selection"]["manifest"] == registry.other
        session.command("image", "prune", "--all", "--json")
        requests_before_start = len(registry.records)
        registry.mode = "retry"
        session.command("start", "nonroot")
        assert len(registry.records) == requests_before_start
        assert session.inspect("nonroot")["spec"] == nonroot["spec"]
        assert (
            session.command(
                "exec",
                "nonroot",
                "--",
                "sh",
                "-c",
                'id -u; id -g; pwd; echo "$VALUE"; cat /workspace/retained',
            )
            == "1001\n1002\n/workspace\nretained\npersisted\n"
        )
        session.command("stop", "nonroot")
        session.command("rm", "nonroot")
        checks.append(
            "converted_nonroot_restart_keeps_identity_environment_workdir_data_and_pinned_image_after_tag_change_and_pruning_without_registry_access"
        )

        if args.older is not None:
            legacy_root, legacy_report = root / "old", args.report_dir / "old"
            legacy_root.mkdir(mode=0o700)
            legacy_report.mkdir(mode=0o700)
            legacy = CliSession(
                args.older, legacy_root, legacy_report, args.diagnostic_unjailed
            )
            sessions.append(legacy)
            older = legacy.cell
            report["older_cell_sha256"] = digest(older)
            legacy.start()
            legacy.command(
                "run",
                "-d",
                "--name",
                "legacy",
                "--prepared",
                args.prepared,
                "--memory-mib",
                128,
                "--writable-mib",
                64,
            )
            old_instance = legacy.inspect("legacy")
            legacy.command(
                "exec", "legacy", "--", "sh", "-c", "echo legacy > /tmp/retained"
            )
            legacy.crash_daemon()
            current = legacy_root / "test-bin/current-cell"
            shutil.copyfile(session.cell, current)
            current.chmod(0o700)
            legacy.cell = current
            legacy.start()
            assert legacy.inspect("legacy")["attempt"] == old_instance["attempt"]
            legacy.command("stop", "legacy")
            legacy.command("start", "legacy")
            restarted = legacy.inspect("legacy")
            assert (
                restarted["id"] == old_instance["id"]
                and restarted["attempt"] != old_instance["attempt"]
            )
            assert (
                legacy.command("exec", "legacy", "--", "cat", "/tmp/retained")
                == "legacy\n"
            )
            assert len(json.loads(legacy.command("attempts", "legacy", "--json"))) == 2
            legacy.command("stop", "legacy")
            legacy.command("rm", "legacy")
            legacy.stop_daemon()
            rejected = subprocess.run(
                [
                    str(older),
                    "--socket",
                    str(legacy.socket_path),
                    "daemon",
                    "--state-dir",
                    str(legacy_root),
                    "--diagnostic-unjailed",
                ],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            assert (
                rejected.returncode == 1
                and "unsupported database schema" in rejected.stderr
            )
            legacy.start()
            checks.append(
                "legacy_host_upgrade_migrates_attempts_reuses_data_and_rejects_downgrade"
            )

        retained = history()
        assert len({attempt["id"] for attempt in retained}) == len(retained)
        assert all(
            attempt["observed"]["kind"] in ("stopped", "failed") for attempt in retained
        )
        report["attempts"] = retained
        if args.faults:
            flag = root / "faults/worker_deleted_attempt"
            flag.touch()
            removal = spawn("rm", "restart")
            marker = flag.with_suffix(".reached")
            session.wait(marker.exists)
            assert not list((root / "attempts").iterdir())
            session.crash_daemon()
            removal.communicate(timeout=10)
            flag.unlink()
            session.start()
            session.wait(
                lambda: session.inspect(original["id"])["observed"]["kind"] == "removed"
            )
            checks.append(
                "interrupted_removal_collects_all_historical_attempts_without_restarting_an_application"
            )
        else:
            session.command("rm", "restart")
        assert not list((root / "attempts").iterdir())
        assert not list((root / "instances").iterdir())
        assert not any(process(identity) for identity in identities)
        denied = session.execute("attempts", original["id"], "--json", expected=1)
        assert "removed" in denied.stderr
        run()
        denied = start(request, expected=1)
        assert "another action or instance" in denied.stderr
        assert len(history()) == 1
        session.command("stop", "restart")
        session.command("rm", "restart")
        checks.append(
            "final_removal_collects_all_attempts_and_name_reuse_cannot_retarget_an_old_start"
        )
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        if follower is not None and follower.poll() is None:
            follower.send_signal(signal.SIGCONT)
        if connection is not None:
            connection.close()
        for child in children:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=10)
        for active in reversed(sessions):
            try:
                for flag in (active.root / "faults").glob("*"):
                    if flag.suffix != ".reached":
                        flag.unlink()
                if active.daemon is None or active.daemon.poll() is not None:
                    active.start()
                active.wait(
                    lambda active=active: (
                        not list((active.root / "management").iterdir())
                    ),
                    timeout=20,
                )
                if disk_backup is not None and disk_backup.exists():
                    disk_backup.rename(disk_backup.with_name("private.ext4"))
                for instance in json.loads(active.command("ps", "--json")):
                    active.command("stop", instance["id"])
                    active.command("rm", instance["id"])
            finally:
                active.stop_daemon()
        report["state_root"] = None if clean else str(root)
        if registry is not None:
            registry.close()
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm all VMMs stopped before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} retained-instance start checks through real KVM")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - retain failed acceptance evidence
        traceback.print_exc()
        sys.exit(1)
