#!/usr/bin/env python3
"""Interrupt named-volume ownership, provisioning, and removal at durable boundaries."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--older-prepared",
        type=Path,
        help="optional guest manifest without volume-mount capability",
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--lease-probe", type=Path, default=REPO / "target/debug/examples/disk_lease"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-vfault-", default_dir="/var/tmp"))
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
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
    checks, identities, workers = [], [], []
    clean, connection, backup = False, None, None
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(probe),
        "prepared": json.loads(args.prepared.read_bytes()),
        "host_kernel": os.uname().release,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def request(method, path, body=None, status=200):
        client = UnixHTTP(session.socket_path)
        try:
            client.request(
                method,
                path,
                None if body is None else json.dumps(body),
                {"Content-Type": "application/json"},
            )
            response = client.getresponse()
            data = response.read()
            assert response.status == status, (response.status, data)
            return json.loads(data)
        finally:
            client.close()

    def create(name):
        body = {
            "request_id": str(uuid.uuid4()),
            "spec": {"name": name, "size_mib": 32, "uid": 0, "gid": 0},
        }
        volume = request("POST", "/v1/volumes", body)
        assert volume["state"] == {"kind": "creating"}
        return volume, body

    def info(target):
        return request("GET", f"/v1/volumes/{target}")

    def ready(volume):
        def poll():
            value = info(volume["id"])["volume"]
            assert value["state"]["kind"] in ("creating", "ready"), value
            return value if value["state"]["kind"] == "ready" else None

        return session.wait(poll, timeout=30)

    def arm(name):
        (faults / f"{name}.reached").unlink(missing_ok=True)
        (faults / name).touch(mode=0o600)

    def release(name):
        (faults / name).unlink(missing_ok=True)

    def reached(name):
        value = session.wait(
            lambda: json.loads((faults / f"{name}.reached").read_bytes()), timeout=30
        )
        assert process(value["process"])
        return value

    def directory(volume):
        return root / "volumes" / volume["id"]

    def kill(identity):
        subprocess.run(
            [str(probe), "kill", str(identity["pid"]), str(identity["start_ticks"])],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        session.wait(lambda: not process(identity))

    def run(name, mounts=()):
        options = [argument for mount in mounts for argument in ("--mount", mount)]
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
            *options,
        )
        instance = session.inspect(name)
        status = json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )
        identities.extend([status["supervisor"], status["vmm"]["process"]])
        return instance, status

    def responsive():
        started = time.monotonic()
        assert session.health()
        session.command("ps", "--json")
        assert (
            session.command("exec", "sentinel", "--", "echo", "responsive")
            == "responsive\n"
        )
        elapsed = time.monotonic() - started
        report.setdefault("responsiveness_seconds", []).append(elapsed)
        assert elapsed < 2, elapsed

    def probe_denied(volume, operation):
        result = subprocess.run(
            [str(probe), operation, str(root), volume["id"]],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode != 0 and "writable disk" in result.stderr, result

    try:
        session.start()
        run("sentinel")

        arm("volume_allocated")
        cancelling = [create("cancel-first")[0], create("cancel-second")[0]]
        for volume in cancelling:
            status = session.wait(
                lambda volume=volume: json.loads(
                    (directory(volume) / "worker.json").read_bytes()
                )
            )
            workers.append(status["process"])
            assert process(status["process"])
            result = request(
                "POST",
                f"/v1/volumes/{volume['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            assert result["state"] == {"kind": "deleting"}
        rejected_body = {
            "request_id": str(uuid.uuid4()),
            "spec": {"name": "no-capacity", "size_mib": 32, "uid": 0, "gid": 0},
        }
        denied = request("POST", "/v1/volumes", rejected_body, status=503)
        assert "provisioning capacity" in denied["error"]
        assert len(request("GET", "/v1/volumes")) == 2
        responsive()
        session.crash_daemon()
        session.start()
        assert all(process(identity) for identity in workers)
        assert (
            "provisioning capacity"
            in request("POST", "/v1/volumes", rejected_body, status=503)["error"]
        )
        release("volume_allocated")
        for volume in cancelling:
            session.wait(
                lambda volume=volume: (
                    info(volume["id"])["volume"]["state"] == {"kind": "removed"}
                ),
                timeout=30,
            )
        assert all(not process(identity) for identity in workers)
        admitted, _ = create("no-capacity")
        ready(admitted)
        session.command("volume", "rm", admitted["id"])
        checked(
            "deleting_live_provisioning_workers_keep_memory_and_concurrency_reservations_through_controller_restart"
        )

        arm("volume_allocated")
        allocated, body = create("allocated")
        marker = reached("volume_allocated")
        workers.append(marker["process"])
        assert marker["attempt"] == allocated["attempt"]
        worker = (directory(allocated) / "worker.json").read_bytes()
        inode = (directory(allocated) / "staging.ext4").stat().st_ino
        responsive()
        session.crash_daemon()
        assert process(marker["process"])
        session.start()
        assert (directory(allocated) / "worker.json").read_bytes() == worker
        assert info(allocated["id"])["volume"]["state"] == {"kind": "creating"}
        responsive()
        release("volume_allocated")
        completed = ready(allocated)
        assert completed["attempt"] == allocated["attempt"]
        assert (directory(allocated) / "data.ext4").stat().st_ino == inode
        assert request("POST", "/v1/volumes", body) == completed
        assert not process(marker["process"])
        checked(
            "controller_loss_during_allocation_preserves_independent_worker_identity_and_original_creation"
        )

        arm("volume_prepared")
        prepared, _ = create("prepared")
        marker = reached("volume_prepared")
        workers.append(marker["process"])
        proof = (directory(prepared) / "prepared.json").read_bytes()
        inode = (directory(prepared) / "staging.ext4").stat().st_ino
        assert not (directory(prepared) / "data.ext4").exists()
        responsive()
        arm("disk_group_reserved")
        kill(marker["process"])
        replacement = reached("disk_group_reserved")
        workers.append(replacement["process"])
        assert replacement["process"] != marker["process"]
        # Crash the replacement before it has rebound any disk references.
        # The old receipt must remain readable by the next recovery worker.
        kill(replacement["process"])
        release("disk_group_reserved")
        # Keep the checkpoint armed. A recovery that reformats rather than
        # using the synced proof would block here for a second time.
        completed = ready(prepared)
        replacement_worker = json.loads(
            (directory(prepared) / "worker.json").read_bytes()
        )["process"]
        workers.append(replacement_worker)
        assert replacement_worker != marker["process"]
        assert completed["attempt"] == prepared["attempt"]
        assert (directory(prepared) / "prepared.json").read_bytes() == proof
        assert (directory(prepared) / "data.ext4").stat().st_ino == inode
        release("volume_prepared")
        checked(
            "dead_worker_after_formatting_recovers_same_inode_and_synced_proof_without_reformatting"
        )

        arm("volume_published")
        published, _ = create("published")
        marker = reached("volume_published")
        workers.append(marker["process"])
        assert (directory(published) / "ready.json").is_file()
        assert info(published["id"])["volume"]["state"] == {"kind": "creating"}
        session.execute(
            "run",
            "-d",
            "--name",
            "premature",
            "--prepared",
            args.prepared,
            "--mount",
            "volume=published,target=/data",
            expected=1,
        )
        assert [
            value["spec"]["name"]
            for value in json.loads(session.command("ps", "--json"))
        ] == ["sentinel"]
        session.crash_daemon()
        session.start()
        assert process(marker["process"])
        assert info(published["id"])["volume"]["state"] == {"kind": "creating"}
        responsive()
        release("volume_published")
        ready(published)
        assert not process(marker["process"])
        checked(
            "published_marker_cannot_authorize_attachment_until_worker_termination_even_after_controller_restart"
        )

        for volume, partial in ((allocated, False), (prepared, True)):
            arm("volume_removing")
            removal = {"request_id": str(uuid.uuid4())}
            connection = session.send(
                f"/v1/volumes/{volume['spec']['name']}/remove", removal
            )
            marker = reached("volume_removing")
            assert marker["process"]["pid"] == session.daemon.pid
            receipt = json.loads(
                (root / "disk-leases" / f"volume-{volume['id']}.json").read_bytes()
            )
            assert receipt["state"] == {"kind": "removed"}
            session.crash_daemon()
            connection.close()
            connection = None
            if partial:
                (directory(volume) / "worker.json").unlink()
                (directory(volume) / "config.json").unlink()
            release("volume_removing")
            session.start()
            session.wait(
                lambda volume=volume: (
                    info(volume["id"])["volume"]["state"] == {"kind": "removed"}
                )
            )
            assert not directory(volume).exists()
            assert (
                request(
                    "POST", f"/v1/volumes/{volume['spec']['name']}/remove", removal
                )["id"]
                == volume["id"]
            )
            newer, _ = create(volume["spec"]["name"])
            ready(newer)
            assert (
                request(
                    "POST", f"/v1/volumes/{volume['spec']['name']}/remove", removal
                )["id"]
                == volume["id"]
            )
            assert info(volume["spec"]["name"])["volume"]["id"] == newer["id"]
            checked(
                "interrupted_partial_collection_and_name_reuse_do_not_retarget_removal"
                if partial
                else "controller_loss_after_removal_tombstone_recovers_deletion_and_original_response"
            )

        orphan, status = run("orphan", ["volume=published,target=/data"])
        session.command(
            "exec",
            "orphan",
            "--",
            "sh",
            "-c",
            "echo retained > /data/marker; /bin/busybox sync",
        )
        receipt = root / "disk-leases" / f"volume-{published['id']}.json"
        before = receipt.read_bytes()
        kill(status["supervisor"])
        assert process(status["vmm"]["process"]), (
            "VMM must survive to prove volume fencing"
        )
        probe_denied(published, "claim-volume")
        probe_denied(published, "remove-volume")
        assert info(published["id"])["ownership"] == {
            "kind": "running",
            "attempt": orphan["attempt"],
        }
        assert receipt.read_bytes() == before
        session.crash_daemon()
        session.start()
        assert process(status["vmm"]["process"])
        probe_denied(published, "claim-volume")
        probe_denied(published, "remove-volume")
        assert receipt.read_bytes() == before
        session.command("stop", "orphan")
        session.wait(lambda: not process(status["vmm"]["process"]))
        session.command("rm", "orphan")
        replacement, _ = run("replacement", ["volume=published,target=/data"])
        assert replacement["id"] != orphan["id"]
        assert (
            session.command("exec", "replacement", "--", "cat", "/data/marker")
            == "retained\n"
        )
        session.command("stop", "replacement")
        session.command("rm", "replacement")
        checked(
            "supervisor_loss_and_controller_restart_fence_all_volume_writers_until_actual_vmm_termination"
        )

        path = directory(published) / "data.ext4"
        backup = (path, directory(published) / "retained.ext4")
        path.rename(backup[1])
        session.execute(
            "run",
            "-d",
            "--name",
            "missing",
            "--prepared",
            args.prepared,
            "--mount",
            "volume=published,target=/data",
            expected=1,
        )
        assert not path.exists(), (
            "a missing volume must never become a newly formatted empty disk"
        )
        backup[1].rename(path)
        backup = None
        checked(
            "missing_retained_volume_fails_before_instance_creation_and_is_never_reformatted"
        )

        if args.older_prepared:
            rejected = session.execute(
                "run",
                "-d",
                "--name",
                "old-guest",
                "--prepared",
                args.older_prepared,
                "--mount",
                "volume=published,target=/data",
                expected=1,
            )
            assert "image runtime does not support local volumes" in rejected.stderr, (
                rejected.stderr
            )
            assert [
                value["spec"]["name"]
                for value in json.loads(session.command("ps", "--json"))
            ] == ["sentinel"]
            report["older_prepared"] = json.loads(args.older_prepared.read_bytes())
            checked(
                "guest_without_volume_capability_is_rejected_before_instance_creation"
            )

        # The cold registry path pins IDs before conversion. Cancelling releases
        # the reference without permitting the old request to select a new disk.
        pending_volume, _ = create("pending-data")
        ready(pending_volume)
        identity = str(uuid.uuid4())
        checkpoint = f"run_prepared-{identity}"
        arm(checkpoint)
        body = {
            "request_id": identity,
            "run": {
                "name": "pending",
                "image": f"{registry.authority}/test/app:latest",
                "argv": [],
                "environment": {},
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 64},
                "mounts": [
                    {"volume": "pending-data", "target": "/data", "read_only": False}
                ],
                "egress": "none",
            },
        }
        pending = request("POST", "/v1/runs", body)
        assert pending["mounts"][0]["volume"] == pending_volume["id"]
        reached(checkpoint)
        assert info("pending-data")["runs"] == [identity]
        assert (
            "referenced"
            in session.execute("volume", "rm", "pending-data", expected=1).stderr
        )
        session.crash_daemon()
        session.start()
        assert info("pending-data")["runs"] == [identity]
        session.command("cancel", identity)
        assert info("pending-data")["runs"] == []
        session.command("volume", "rm", "pending-data")
        newer, _ = create("pending-data")
        ready(newer)
        retry = request("POST", "/v1/runs", body)
        assert retry["state"]["kind"] == "cancelled"
        assert retry["mounts"][0]["volume"] == pending_volume["id"]
        release(checkpoint)
        assert info("pending-data")["volume"]["id"] == newer["id"]
        assert [
            value["spec"]["name"]
            for value in json.loads(session.command("ps", "--json"))
        ] == ["sentinel"]
        checked(
            "pending_run_pins_volume_across_restart_and_cancelled_request_cannot_retarget_reused_name"
        )

        session.command("stop", "sentinel")
        session.command("rm", "sentinel")
        for volume in request("GET", "/v1/volumes"):
            session.command("volume", "rm", volume["id"])
        assert all(not process(identity) for identity in identities + workers)
        assert list((root / "volumes").iterdir()) == []
        assert list((root / "attempts").iterdir()) == []
        clean = True
    finally:
        if connection is not None:
            connection.close()
        for flag in faults.iterdir():
            if flag.suffix != ".reached":
                flag.unlink()
        if backup is not None:
            backup[1].rename(backup[0])
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
                for volume in request("GET", "/v1/volumes"):
                    session.command("volume", "rm", volume["id"])
        except Exception:  # noqa: BLE001 - preserve state after any cleanup failure.
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
            registry.close()
        if any(process(identity) for identity in identities + workers):
            clean = False
        report["state_root"] = None if clean else str(root)
        report["processes"] = identities + workers
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm VM termination before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} volume fault checks through real KVM")
    return 0 if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - retain failure evidence.
        traceback.print_exc()
        sys.exit(1)
