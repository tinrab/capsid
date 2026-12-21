#!/usr/bin/env python3
"""Exercise named disks through the actual CLI, independent workers, and KVM."""

import json
import os
import uuid

from acceptance_arguments import suite_parser
from acceptance_process import process, wait_until
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession


def main():
    parser = suite_parser(__doc__, "capsid", "app", "assets")
    args = parser.parse_args()
    with suite(args, "capsid-vol-", host_kernel=os.uname().release) as report:
        root = report.root
        report["guest_assets"] = json.loads(args.assets.read_bytes())
        session = CliSession(args.capsid, root, report.directory, args.assets)
        report.defer(session.stop_daemon)

        @report.defer
        def remove_instances():
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("ps"):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
                for volume in session.json("volume", "ls"):
                    session.command("volume", "rm", volume["id"])

        identities = []
        report["observed_processes"] = identities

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
                "fixture",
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
                identities.extend(
                    [snapshot["supervisor"], snapshot["runtime"]["process"]]
                )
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

        session.start()
        session.import_image(args.app, "fixture")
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
        assert info("data")["instances"] == []
        assert len(session.json("volume", "ls")) == 1
        report["allocated_bytes"] = metadata.st_blocks * 512
        report.check(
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
                "fixture",
                "--mount",
                value,
                expected=2,
            )
        session.execute(
            "run",
            "-d",
            "--name",
            "duplicate",
            "fixture",
            "--mount",
            "volume=data,target=/data",
            "--mount",
            "volume=data,target=/other",
            expected=FAILURE,
        )
        session.execute(
            "volume", "create", "oversize", "--size", "1TiB", expected=FAILURE
        )
        assert session.json("ps") == []
        assert len(session.json("volume", "ls")) == 1
        report.check(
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
        assert info("data")["instances"] == [writer["id"]]
        report.check(
            "empty_volume_is_mounted_before_launch_and_shares_one_owner_receipt_with_the_private_disk"
        )

        # The guest formats the volume inside dm-crypt, so the host's file
        # holds neither the marker nor ext4's zeroed first kilobyte.
        probe = f"capsid-plaintext-probe-{uuid.uuid4()}"
        session.command(
            "exec",
            "writer",
            "--",
            "sh",
            "-c",
            f"echo {probe} > /data/probe; /bin/busybox sync",
        )
        assert probe.encode() not in backing.read_bytes()
        with backing.open("rb") as disk:
            assert any(disk.read(4096))
        report.check("the_host_holds_only_the_ciphertext_of_a_vm_volume")

        for mode in ("rw", "ro"):
            name = f"competing-{mode}"
            failed = run(
                name, [f"volume=data,target=/data,mode={mode}"], expected=FAILURE
            )
            assert failed["observed"]["kind"] == "failed", failed["observed"]
            session.command("rm", name)
        assert (
            session.command("exec", "writer", "--", "cat", "/data/marker")
            == "persisted\n"
        )
        report.check(
            "competing_writable_and_read_only_attachments_are_rejected_before_vmm_creation"
        )

        denied = session.execute("volume", "rm", "data", expected=FAILURE)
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
        report.check("controller_restart_preserves_the_same_vm_volume_owner_and_data")

        session.command("stop", "writer")
        assert (
            "referenced"
            in session.execute("volume", "rm", "data", expected=FAILURE).stderr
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
        report.check(
            "stopped_references_block_deletion_and_management_copy_and_start_preserve_volume_data"
        )

        replacement = run("replacement", ["volume=data,target=/data"])
        assert replacement["id"] != writer["id"]
        assert (
            session.command("exec", "replacement", "--", "cat", "/data/marker")
            == "managed\n"
        )
        stop_remove("replacement")
        report.check("instance_removal_preserves_the_volume_for_a_replacement_instance")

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
        report.check(
            "sole_read_only_attachment_reads_committed_data_and_rejects_writes_even_as_guest_root"
        )

        removal = str(uuid.uuid4())
        session.command("volume", "rm", "data", "--request-id", removal)
        assert not backing.parent.exists()
        assert info(volume["id"])["volume"]["state"] == {"kind": "removed"}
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
            expected=FAILURE,
        )
        assert "was removed" in old.stderr
        session.command("volume", "rm", "data")
        report.check(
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
        report.check(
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
        report.check(
            "eight_distinct_volumes_map_to_their_drives_and_cleanly_remount_read_only_after_shutdown"
        )

        create("kept")
        run("writer", ["volume=kept,target=/data"])
        session.command(
            "exec",
            "writer",
            "--",
            "sh",
            "-c",
            f"echo first > /data/marker; echo {probe} > /data/probe",
        )
        backup = session.json("volume", "backup", "create", "kept", "--name", "kept-1")
        assert backup["state"] == {"kind": "ready"}, backup
        assert [item["id"] for item in info("kept")["backups"]] == [backup["id"]]
        stored = [
            path
            for path in (root / "volume-backups" / backup["id"]).rglob("*")
            if path.is_file()
        ]
        assert stored and all(
            probe.encode() not in path.read_bytes() for path in stored
        )
        # The guest thawed the volume: it takes writes after the copy.
        session.command(
            "exec", "writer", "--", "sh", "-c", "echo second > /data/marker"
        )
        report.check(
            "a_backup_of_a_volume_a_running_guest_writes_freezes_it_briefly_and_holds_ciphertext"
        )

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
        report.check("a_new_volume_from_a_backup_holds_the_data_at_the_backup")

        old = info("kept")["volume"]["id"]
        session.execute(
            "volume", "restore", "kept", "--backup", "kept-1", expected=FAILURE
        )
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
        report.check("a_restore_replaces_a_stopped_sandbox_volume_and_remaps_its_mount")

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

        seen = set()

        def rotated():
            current = scheduled()
            seen.update(item["id"] for item in current)
            ready = [item for item in current if item["state"] == {"kind": "ready"}]
            assert len(ready) <= 2, current
            return len(seen) >= 4 and len(ready) == 2

        try:
            wait_until(rotated, 60, 0.5)
        except TimeoutError as error:
            raise AssertionError(f"scheduled backups did not rotate: {seen}") from error
        session.command("volume", "backup", "schedule", "kept", "--off")
        assert any(
            item["id"] == backup["id"]
            for item in session.json("volume", "backup", "ls", "kept")
        )
        report.check("scheduled_backups_rotate_and_keep_manual_ones")

        session.command("volume", "rm", "kept")
        for item in session.json("volume", "backup", "ls"):
            session.command("volume", "backup", "rm", item["id"])
        assert session.json("volume", "backup", "ls") == []

        assert session.json("ps") == []
        assert session.json("volume", "ls") == []
        assert not list((root / "attempts").iterdir())
        assert not list((root / "volumes").iterdir())
        assert not any(process(identity) for identity in identities)
        report.succeed()
        print(f"PASS: {len(report.checks)} named-volume checks through real KVM")


if __name__ == "__main__":
    main()
