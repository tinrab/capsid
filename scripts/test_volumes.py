#!/usr/bin/env python3
"""Exercise named disks through the actual CLI, independent workers, and KVM."""

import argparse
import json
import os
import shutil
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, default=REPO / "target/debug/capsid")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-vol-", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, identities = [], []
    clean = False
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "capsid_sha256": digest(session.capsid),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_bytes()),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "host_kernel": os.uname().release,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def create(name, *options, request=None):
        request = request or str(uuid.uuid4())
        return session.json(
            "volume",
            "create",
            name,
            "--size",
            "32MiB",
            "--request-id",
            request,
            *options,
        )

    def info(target):
        return session.json("volume", "inspect", target)

    def run(name, mounts, expected=0, memory=128):
        options = [option for mount in mounts for option in ("--mount", mount)]
        result = session.execute(
            "run",
            "-d",
            "--name",
            name,
            "--prepared",
            args.prepared,
            "--memory-mib",
            memory,
            "--writable-mib",
            64,
            *options,
            expected=expected,
        )
        instance = session.inspect(name)
        snapshot = json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )
        if expected == 0:
            identities.extend([snapshot["supervisor"], snapshot["runtime"]["process"]])
            private = root / "instances" / instance["id"] / "private.ext4"
            assert private.stat().st_blocks * 512 >= 64 * 1024 * 1024
        else:
            assert snapshot["runtime"] == {"kind": "exited", "code": None}, (
                result.stderr,
                snapshot,
            )
        return instance

    def stop_remove(name):
        session.command("stop", name)
        session.command("rm", name)

    try:
        session.start()
        request = str(uuid.uuid4())
        volume = create("data", request=request)
        report["first_volume"] = volume
        backing = root / "volumes" / volume["id"] / "data.ext4"
        metadata = backing.stat()
        assert metadata.st_size == 32 * 1024 * 1024
        assert metadata.st_blocks * 512 >= metadata.st_size
        assert volume["state"] == {"kind": "ready"}
        assert create("data", request=request) == volume
        assert info("data")["volume"]["id"] == volume["id"]
        assert info("data")["ownership"] == {"kind": "available"}
        assert info("data")["instances"] == []
        assert len(session.json("volume", "ls")) == 1
        report["allocated_bytes"] = metadata.st_blocks * 512
        checked(
            "creation_is_idempotent_and_ready_disks_retain_their_full_physical_allocation"
        )

        for value in [
            "volume=data,target=/data,mode=shared",
            "source=/home/user,target=/data",
            "volume=data,target=/proc/data",
            "volume=data,target=/data/../escape",
        ]:
            session.execute(
                "run",
                "-d",
                "--name",
                "invalid",
                "--prepared",
                args.prepared,
                "--mount",
                value,
                expected=2,
            )
        session.execute(
            "run",
            "-d",
            "--name",
            "duplicate",
            "--prepared",
            args.prepared,
            "--mount",
            "volume=data,target=/data",
            "--mount",
            "volume=data,target=/other",
            expected=1,
        )
        session.execute("volume", "create", "oversize", "--size", "1TiB", expected=1)
        assert session.json("ps") == []
        assert len(session.json("volume", "ls")) == 1
        checked(
            "unsupported_sharing_host_paths_escaping_targets_and_capacity_fail_before_workload_side_effects"
        )

        writer = run("writer", ["volume=data,target=/data"])
        assert (
            session.command("exec", "writer", "--", "/bin/busybox", "ls", "-A", "/data")
            == "lost+found\n"
        )
        session.command(
            "exec",
            "writer",
            "--",
            "sh",
            "-c",
            "echo persisted > /data/marker; /bin/busybox sync",
        )
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker")
            == "persisted\n"
        )
        parent = json.loads(
            (root / "attempts" / writer["attempt"] / "status.json").read_bytes()
        )["supervisor"]
        group_path = (
            root
            / "disk-leases/owners"
            / f"{writer['attempt']}-{parent['pid']}-{parent['start_ticks']}.json"
        )
        group = json.loads(group_path.read_bytes())
        assert {"kind": "volume", "id": volume["id"]} in group["disks"]
        assert {"kind": "instance", "id": writer["id"]} in group["disks"]
        before_group = group_path.read_bytes()
        assert info("data")["ownership"] == {
            "kind": "running",
            "attempt": writer["attempt"],
        }
        checked(
            "empty_volume_is_mounted_before_launch_and_shares_one_owner_receipt_with_the_private_disk"
        )

        for mode in ("rw", "ro"):
            name = f"competing-{mode}"
            failed = run(name, [f"volume=data,target=/data,mode={mode}"], expected=1)
            assert failed["observed"]["kind"] == "failed", failed["observed"]
            session.command("rm", name)
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker")
            == "persisted\n"
        )
        checked(
            "competing_writable_and_read_only_attachments_are_rejected_before_vmm_creation"
        )

        denied = session.execute("volume", "rm", "data", expected=1)
        assert "referenced" in denied.stderr
        assert info("data")["instances"] == [writer["id"]]
        session.crash_daemon()
        session.start()
        assert session.inspect("writer")["attempt"] == writer["attempt"]
        assert group_path.read_bytes() == before_group
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker")
            == "persisted\n"
        )
        checked("controller_restart_preserves_the_same_vm_volume_owner_and_data")

        session.command("stop", "writer")
        assert (
            "referenced" in session.execute("volume", "rm", "data", expected=1).stderr
        )
        output = root / "download"
        session.command("cp", "writer:/data/marker", output)
        assert output.read_bytes() == b"persisted\n"
        output.write_bytes(b"managed\n")
        session.command("cp", output, "writer:/data/marker")
        session.command("start", "writer")
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker")
            == "managed\n"
        )
        assert session.inspect("writer")["id"] == writer["id"]
        stop_remove("writer")
        assert info("data")["instances"] == []
        assert backing.stat().st_ino == metadata.st_ino
        checked(
            "stopped_references_block_deletion_and_management_copy_and_start_preserve_volume_data"
        )

        replacement = run("replacement", ["volume=data,target=/data"])
        assert replacement["id"] != writer["id"]
        assert (
            session.command("exec", "replacement", "--", "cat", "/data/marker")
            == "managed\n"
        )
        stop_remove("replacement")
        checked("instance_removal_preserves_the_volume_for_a_replacement_instance")

        run("reader", ["volume=data,target=/data,mode=ro"])
        assert (
            session.command("exec", "reader", "--", "cat", "/data/marker")
            == "managed\n"
        )
        denied = session.execute(
            "exec", "reader", "--", "sh", "-c", "echo denied > /data/marker", expected=1
        )
        assert "Read-only" in denied.stderr, denied.stderr
        assert (
            session.command("exec", "reader", "--", "cat", "/data/marker")
            == "managed\n"
        )
        stop_remove("reader")
        checked(
            "sole_read_only_attachment_reads_committed_data_and_rejects_writes_even_as_guest_root"
        )

        removal = str(uuid.uuid4())
        session.command("volume", "rm", "data", "--request-id", removal)
        assert not backing.parent.exists()
        assert info(volume["id"])["volume"]["state"] == {"kind": "removed"}
        assert info(volume["id"])["ownership"] == {"kind": "removed"}
        session.command("volume", "rm", "data", "--request-id", removal)
        newer = create("data")
        assert newer["id"] != volume["id"]
        session.command("volume", "rm", "data", "--request-id", removal)
        assert info("data")["volume"]["id"] == newer["id"]
        old = session.execute(
            "volume",
            "create",
            "data",
            "--size",
            "32MiB",
            "--request-id",
            request,
            expected=1,
        )
        assert "was removed" in old.stderr
        session.command("volume", "rm", "data")
        checked(
            "creation_and_removal_tombstones_prevent_name_reuse_from_retargeting_old_requests"
        )

        create("owned", "--uid", "1001", "--gid", "1002")
        session.command(
            "image", "import", REPO / "fixtures/oci/identity", "--name", "identity"
        )
        session.command(
            "run",
            "-d",
            "--name",
            "nonroot",
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "--mount",
            "volume=owned,target=/workspace/data",
            "identity",
        )
        assert (
            session.command(
                "exec",
                "nonroot",
                "--",
                "sh",
                "-c",
                "id -u; /bin/busybox stat -c %u:%g /workspace/data; echo owned > /workspace/data/marker",
            )
            == "1001\n1001:1002\n"
        )
        session.command("stop", "nonroot")
        session.command("start", "nonroot")
        assert (
            session.command("exec", "nonroot", "--", "cat", "/workspace/data/marker")
            == "owned\n"
        )
        stop_remove("nonroot")
        session.command("volume", "rm", "owned")
        checked(
            "explicit_numeric_volume_ownership_supports_converted_nonroot_images_across_restart"
        )

        mounts = []
        for index in range(8):
            create(f"disk-{index}")
            mounts.append(f"volume=disk-{index},target=/vol-{index}")
        maximum = run("maximum", mounts, memory=256)
        session.command(
            "exec",
            "maximum",
            "--",
            "sh",
            "-c",
            "for i in 0 1 2 3 4 5 6 7; do echo value-$i > /vol-$i/marker; done",
        )
        stop_remove("maximum")
        run("maximum-reader", [mount + ",mode=ro" for mount in mounts], memory=256)
        for index in range(8):
            assert (
                session.command(
                    "exec", "maximum-reader", "--", "cat", f"/vol-{index}/marker"
                )
                == f"value-{index}\n"
            )
        stop_remove("maximum-reader")
        report["maximum_attempt"] = maximum["attempt"]
        for index in range(8):
            session.command("volume", "rm", f"disk-{index}")
        checked(
            "eight_distinct_volumes_map_to_their_drives_and_cleanly_remount_read_only_after_shutdown"
        )

        create("kept")
        run("writer", ["volume=kept,target=/data"])
        session.command("exec", "writer", "--", "sh", "-c", "echo first > /data/marker")
        backup = session.json("volume", "backup", "create", "kept", "--name", "kept-1")
        assert backup["state"] == {"kind": "ready"}, backup
        assert [item["id"] for item in info("kept")["backups"]] == [backup["id"]]
        # The guest thawed the volume: it takes writes after the copy.
        session.command(
            "exec", "writer", "--", "sh", "-c", "echo second > /data/marker"
        )
        checked("a_backup_of_a_volume_a_running_guest_writes_freezes_it_briefly")

        copy = session.json(
            "volume", "create", "copy", "--from-backup", "kept-1", timeout=200
        )
        assert copy["spec"]["size_mib"] == 32
        assert info("copy")["restored_from"]["id"] == backup["id"]
        run("reader", ["volume=copy,target=/data"])
        assert (
            session.command("exec", "reader", "--", "cat", "/data/marker") == "first\n"
        )
        stop_remove("reader")
        session.command("volume", "rm", "copy")
        checked("a_new_volume_from_a_backup_holds_the_data_at_the_backup")

        old = info("kept")["volume"]["id"]
        session.execute("volume", "restore", "kept", "--backup", "kept-1", expected=1)
        session.command("stop", "writer")
        restored = session.json(
            "volume", "restore", "kept", "--backup", "kept-1", timeout=200
        )
        assert restored["id"] != old
        assert info("kept")["volume"]["id"] == restored["id"]
        session.command("start", "writer")
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker") == "first\n"
        )
        stop_remove("writer")
        checked("a_restore_replaces_a_stopped_sandbox_volume_and_remaps_its_mount")

        session.command(
            "volume",
            "backup",
            "schedule",
            "kept",
            "--schedule",
            "* * * * * *",
            "--keep",
            "2",
        )

        def scheduled():
            return [
                item
                for item in session.json("volume", "backup", "ls", "kept")
                if item["scheduled"]
            ]

        deadline = time.monotonic() + 60
        seen = set()
        while time.monotonic() < deadline:
            current = scheduled()
            seen.update(item["id"] for item in current)
            ready = [item for item in current if item["state"] == {"kind": "ready"}]
            assert len(ready) <= 2, current
            if len(seen) >= 4 and len(ready) == 2:
                break
            time.sleep(0.5)
        else:
            raise AssertionError(f"scheduled backups did not rotate: {seen}")
        session.command("volume", "backup", "schedule", "kept", "--off")
        assert any(
            item["id"] == backup["id"]
            for item in session.json("volume", "backup", "ls", "kept")
        )
        checked("scheduled_backups_rotate_and_keep_manual_ones")

        session.command("volume", "rm", "kept")
        for item in session.json("volume", "backup", "ls"):
            session.command("volume", "backup", "rm", item["id"])
        assert session.json("volume", "backup", "ls") == []

        assert session.json("ps") == []
        assert session.json("volume", "ls") == []
        assert not list((root / "attempts").iterdir())
        assert not list((root / "volumes").iterdir())
        assert not any(process(identity) for identity in identities)
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("ps"):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
                for volume in session.json("volume", "ls"):
                    session.command("volume", "rm", volume["id"])
        finally:
            session.stop_daemon()
            report["observed_processes"] = identities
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
    print(f"PASS: {len(checks)} named-volume checks through real KVM")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - retain any acceptance failure
        traceback.print_exc()
        sys.exit(1)
