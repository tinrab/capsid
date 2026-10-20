#!/usr/bin/env python3
"""Prove writable-disk fencing through real VMM and supervisor lifetimes."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from binary_metadata import describe
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--probe", type=Path, default=REPO / "target/debug/examples/disk_lease"
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--older", type=Path, help="optional executable built before disk leases"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-disks-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, args.diagnostic_unjailed)
    binary_metadata = describe(session.cell, env=session.environment)
    worker_schema_version = binary_metadata["capabilities"]["state_versions"]["worker"]
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.probe, probe)
    probe.chmod(0o700)
    sessions, identities, checks = [session], [], []
    clean = False
    report = {
        "binary_metadata": binary_metadata,
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "probe_sha256": digest(probe),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_text()),
        "host_kernel": os.uname().release,
        "worker_schema_version": worker_schema_version,
    }

    def run(target, name):
        target.command(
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
        instance = target.inspect(name)
        snapshot = json.loads(
            (
                target.root / "attempts" / instance["attempt"] / "status.json"
            ).read_bytes()
        )
        identities.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])
        return instance, snapshot

    def ledger(target, instance):
        return target.root / "disk-leases" / f"instance-{instance['id']}.json"

    def claim(target, instance, operation="claim", error=None):
        result = subprocess.run(
            [str(probe), operation, str(target.root), instance["id"]],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert result.returncode == (1 if error else 0), result
        if error:
            assert error in result.stderr, result.stderr

    try:
        session.start()
        instance, snapshot = run(session, "normal")
        record = json.loads(ledger(session, instance).read_bytes())
        assert record["disk"] == {"kind": "instance", "id": instance["id"]}, record
        assert record["state"]["kind"] == "grouped", record
        assert record["state"]["owner"]["attempt"] == instance["attempt"]
        assert record["state"]["owner"]["host_boot_id"] == snapshot["host_boot_id"]
        group = json.loads(
            (
                root
                / "disk-leases/owners"
                / f"{instance['attempt']}-{snapshot['supervisor']['pid']}-{snapshot['supervisor']['start_ticks']}.json"
            ).read_bytes()
        )
        assert group["phase"]["kind"] == "running", group
        assert group["phase"]["process"] == snapshot["vmm"]["process"]
        assert process(group["phase"]["process"])
        checks.append(
            "disk_ownership_is_bound_to_the_actual_vmm_boot_and_process_identity"
        )

        before = ledger(session, instance).read_bytes()
        claim(session, instance, error="writable disk")
        claim(session, instance, "remove", error="writable disk")
        assert ledger(session, instance).read_bytes() == before
        assert (
            session.command("exec", "normal", "--", "echo", "still-running")
            == "still-running\n"
        )
        checks.append(
            "competing_writers_and_removal_fail_without_changing_a_running_vm"
        )

        session.crash_daemon()
        session.start()
        assert session.inspect("normal")["attempt"] == instance["attempt"]
        assert process(snapshot["vmm"]["process"])
        assert ledger(session, instance).read_bytes() == before
        claim(session, instance, error="writable disk")
        checks.append("controller_restart_preserves_the_same_vmm_and_disk_owner")

        session.command("stop", "normal")
        # The supervisor retains the ownership lock while flushing the backing
        # file after VMM exit. Wait for that finalization before claiming it.
        session.wait(
            lambda: (
                not process(snapshot["vmm"]["process"])
                and not process(snapshot["supervisor"])
            )
        )
        claim(session, instance)
        assert session.inspect("normal")["observed"]["kind"] == "stopped"
        checks.append(
            "a_helper_can_claim_the_disk_after_confirmed_vm_exit_without_starting_the_app"
        )

        session.command("rm", "normal")
        assert (
            json.loads(ledger(session, instance).read_bytes())["state"]["kind"]
            == "removed"
        )
        claim(session, instance, error="removed")
        claim(session, instance, "remove")
        assert not (root / "instances" / instance["id"]).exists()
        checks.append(
            "removal_tombstone_rejects_delayed_launches_and_repeated_cleanup_is_safe"
        )

        orphan, lost = run(session, "orphan")
        report["orphan_vmm"] = lost["vmm"]["process"]
        assert process(lost["supervisor"])
        os.kill(lost["supervisor"]["pid"], signal.SIGKILL)
        session.wait(lambda: not process(lost["supervisor"]))
        assert process(lost["vmm"]["process"]), "VMM must survive to prove fencing"
        claim(session, orphan, error="writable disk")
        claim(session, orphan, "remove", error="writable disk")
        checks.append("supervisor_death_does_not_release_a_surviving_vmm_disk")

        session.crash_daemon()
        session.start()
        assert process(lost["vmm"]["process"])
        assert session.inspect("orphan")["attempt"] == orphan["attempt"]
        claim(session, orphan, error="writable disk")
        checks.append(
            "surviving_vmm_keeps_ownership_after_both_supervisor_and_controller_loss"
        )

        os.kill(lost["vmm"]["process"]["pid"], signal.SIGKILL)
        session.wait(lambda: not process(lost["vmm"]["process"]))
        claim(session, orphan)
        session.command("stop", "orphan")
        session.command("rm", "orphan")
        checks.append(
            "actual_vmm_death_allows_reclaim_and_collection_without_replaying_the_app"
        )

        if args.older is not None:
            legacy_root, legacy_report = root / "legacy", args.report_dir / "legacy"
            legacy_root.mkdir(mode=0o700)
            legacy_report.mkdir(mode=0o700)
            legacy = CliSession(
                args.older, legacy_root, legacy_report, args.diagnostic_unjailed
            )
            sessions.append(legacy)
            older = legacy.cell
            report["older_cell_sha256"] = digest(older)
            legacy.start()
            old_instance, old_snapshot = run(legacy, "legacy")
            assert not ledger(legacy, old_instance).exists()
            claim(legacy, old_instance, error="writable disk")
            claim(legacy, old_instance, "remove", error="writable disk")
            checks.append("untracked_legacy_vmm_cannot_lose_its_disk_to_a_new_helper")

            legacy.crash_daemon()
            current = legacy_root / "test-bin/current-cell"
            shutil.copyfile(session.cell, current)
            current.chmod(0o700)
            legacy.cell = current
            legacy.start()
            assert process(old_snapshot["vmm"]["process"])
            assert legacy.inspect("legacy")["attempt"] == old_instance["attempt"]
            claim(legacy, old_instance, error="writable disk")
            legacy.command("stop", "legacy")
            legacy.command("rm", "legacy")
            assert not process(old_snapshot["vmm"]["process"])
            assert (
                json.loads(ledger(legacy, old_instance).read_bytes())["state"]["kind"]
                == "removed"
            )
            checks.append(
                "upgrade_preserves_a_legacy_vm_and_collects_its_disk_only_after_exit"
            )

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
                check=False,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert (
                rejected.returncode == 1
                and f"unsupported database schema {worker_schema_version}"
                in rejected.stderr
            ), rejected
            report["downgrade_stderr"] = rejected.stderr
            legacy.start()
            assert legacy.health()
            checks.append(
                "older_worker_cannot_bypass_disk_ownership_after_state_upgrade"
            )

        assert json.loads(session.command("ps", "--json")) == []
        assert not list((root / "attempts").iterdir())
        assert not any(process(identity) for identity in identities)
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        for target in reversed(sessions):
            try:
                if target.daemon is not None and target.daemon.poll() is None:
                    for instance in json.loads(target.command("ps", "--json")):
                        target.command("stop", instance["id"])
                        target.command("rm", instance["id"])
            finally:
                target.stop_daemon()
        report["state_root"] = None if clean else str(root)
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
    print(f"PASS: {len(checks)} real-VM writable-disk ownership checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report any acceptance failure
        traceback.print_exc()
        sys.exit(1)
