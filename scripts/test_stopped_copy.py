#!/usr/bin/env python3
"""Exercise management VM isolation, copy ordering, disconnects, and recovery."""

import argparse
import json
import os
import shutil
import signal
import socket
import struct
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
from smoke import prerequisites
from test_copy import RawCopy, file_tree, send_tree

REPO = Path(__file__).resolve().parent.parent


def terminate_process(probe, identity):
    subprocess.run(
        [str(probe), "kill", str(identity["pid"]), str(identity["start_ticks"])],
        check=True,
        capture_output=True,
        text=True,
        timeout=5,
    )


def control(path, attempt, action):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as wire:
        wire.settimeout(5)
        wire.connect(str(path))
        wire.sendall(b"CONNECT 1024\n")
        acknowledgement = bytearray()
        while not acknowledgement.endswith(b"\n"):
            byte = wire.recv(1)
            if not byte or len(acknowledgement) > 64:
                raise EOFError("invalid vsock acknowledgement")
            acknowledgement.extend(byte)
        packet = json.dumps(
            {
                "version": 2,
                "attempt_id": attempt,
                "request_id": str(uuid.uuid4()),
                "action": action,
            }
        ).encode()
        wire.sendall(struct.pack(">I", len(packet)) + packet)

        def exact(size):
            output = bytearray()
            while len(output) < size:
                chunk = wire.recv(size - len(output))
                if not chunk:
                    raise EOFError("guest control response truncated")
                output.extend(chunk)
            return output

        count = struct.unpack(">I", exact(4))[0]
        assert 0 < count <= 65536
        return json.loads(exact(count))["result"]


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
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--faults",
        action="store_true",
        help="also inject controller loss at bootstrap and collection boundaries",
    )
    parser.add_argument(
        "--expire",
        action="store_true",
        help="also wait for the unchanged five-minute helper deadline",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-stopped-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.probe, probe)
    probe.chmod(0o700)
    connections, identities, checks, evidence = [], [], [], {}
    frozen, clean = False, False
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "probe_sha256": digest(probe),
        "driver_sha256": digest(Path(__file__)),
        "copy_driver_sha256": digest(REPO / "scripts/test_copy.py"),
        "prepared": json.loads(args.prepared.read_text()),
        "guest_assets": json.loads(args.assets.read_text()),
        "host_kernel": os.uname().release,
        "faults_injected": args.faults,
        "default_deadline_tested": args.expire,
    }

    def cp(source, target, request=None, expected=0):
        arguments = ["cp", source, target, "--json"]
        if request:
            arguments += ["--request-id", request]
        result = session.execute(*arguments, expected=expected)
        return json.loads(result.stdout) if expected == 0 else result

    def empty():
        return not list((root / "management").iterdir()) and not list(
            (root / "management-gc").iterdir()
        )

    def helper(request):
        for path in (root / "management").glob("*/job.json"):
            job = json.loads(path.read_bytes())
            if job["request"] != request:
                continue
            attempt = job["config"]["attempt"]
            snapshot = json.loads(
                (root / "attempts" / attempt / "status.json").read_bytes()
            )
            if snapshot["observed"]["kind"] == "running":
                identities.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])
                return job, snapshot
        return None

    def begin(path, data):
        request = str(uuid.uuid4())
        source.write_bytes(data)
        tree, identity = file_tree(source, data)
        connection = RawCopy(
            session,
            request,
            {"kind": "upload", "path": list(path.encode()), "identity": identity},
        )
        connections.append(connection)
        assert connection.status == 101
        job, snapshot = session.wait(lambda: helper(request), timeout=40)
        return connection, request, tree, identity, job, snapshot

    def drop(connection):
        connection.close()
        connections.remove(connection)

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "hello",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        session.command(
            "exec", "hello", "--", "sh", "-c", "echo protected > /tmp/protected"
        )
        session.command("stop", "hello")
        original = session.inspect("hello")
        original_status = root / "attempts" / original["attempt"] / "status.json"

        def application_terminated():
            snapshot = json.loads(original_status.read_bytes())
            return snapshot["vmm"]["kind"] == "exited" and not process(
                snapshot["supervisor"]
            )

        # Stop can report the application result before its supervisor finishes
        # flushing the disk and publishing the final VMM status.
        session.wait(application_terminated)
        status_bytes = original_status.read_bytes()
        source, output = root / "payload", root / "output"

        connection, request, tree, identity, job, snapshot = begin(
            "/tmp/held", b"managed payload\n"
        )
        attempt = job["config"]["attempt"]
        vm_root = (
            root / "attempts" / attempt / "vm"
            if args.diagnostic_unjailed
            else root / "jails/firecracker" / attempt / "root"
        )
        boot = json.loads((vm_root / "config.json").read_bytes())
        assert "cell.management=files" in boot["boot-source"]["boot_args"]
        assert "network-interfaces" not in boot and not job["config"]["spec"].get(
            "published_ports", []
        )
        assert job["config"]["spec"].get("egress", "none") == "none"
        assert boot["machine-config"] == {"vcpu_count": 1, "mem_size_mib": 256}
        assert (
            next(drive for drive in boot["drives"] if drive["drive_id"] == "private")[
                "cache_type"
            ]
            == "Writeback"
        )
        for name, filename in [("kernel", "vmlinux"), ("runtime", "runtime.ext4")]:
            asset = job["config"]["purpose"]["runtime"][name]
            assert digest(vm_root / filename) == asset["sha256"]
        evidence["helper_config"] = job["config"]
        evidence["helper_vmm"] = snapshot["vmm"]["process"]
        assert session.inspect("hello")["attempt"] == original["attempt"]
        assert len(json.loads(session.command("ps", "--json"))) == 1
        checks.append(
            "helper_uses_pinned_runtime_bounded_resources_and_no_app_network_or_fake_instance"
        )

        sock = vm_root / "vsock.sock"
        assert (
            control(sock, attempt, {"kind": "status"})["state"]["kind"] == "files_ready"
        )
        denied = control(
            sock,
            attempt,
            {
                "kind": "launch",
                "argv": ["/bin/echo", "forbidden"],
                "env": {},
                "settings": original["spec"]["process"],
            },
        )
        assert denied["kind"] == "error" and "forbidden" in denied["message"], denied
        denied = control(
            sock,
            attempt,
            {"kind": "exec", "argv": ["/bin/echo", "forbidden"], "overrides": {}},
        )
        assert denied["kind"] == "error", denied
        checks.append(
            "management_guest_rejects_main_launch_and_exec_even_through_direct_control_rpc"
        )

        denied = cp(source, "hello:/tmp/competing", expected=1)
        assert "capacity is busy" in denied.stderr, denied.stderr
        denied = session.execute("rm", "hello", expected=1)
        assert "file-management operation" in denied.stderr, denied.stderr
        assert session.inspect("hello")["desired"] == original["desired"]
        checks.append(
            "active_helper_blocks_competing_stopped_copy_and_removal_without_changing_app_intent"
        )

        send_tree(connection, tree, identity, source.read_bytes())
        receipt = connection.response()
        assert (
            receipt["kind"] == "complete"
            and receipt["receipt"]["request_id"] == request
        ), receipt
        assert not process(snapshot["vmm"]["process"])
        assert not (root / "attempts" / attempt).exists()
        connection.send({"request_id": request})
        drop(connection)
        session.wait(empty)
        cp("hello:/tmp/held", output)
        assert output.read_bytes() == source.read_bytes()
        checks.append("success_receipt_follows_actual_vmm_exit_and_attempt_collection")

        connection, request, tree, identity, _, snapshot = begin(
            "/tmp/protected", b"unfinished\n"
        )
        drop(connection)
        session.wait(empty, timeout=20)
        assert not process(snapshot["vmm"]["process"])
        cp("hello:/tmp/protected", output)
        assert output.read_bytes() == b"protected\n"
        checks.append(
            "disconnect_before_complete_input_collects_helper_and_preserves_destination"
        )

        connection, request, tree, identity, _, snapshot = begin(
            "/tmp/protected", b"retry after controller loss\n"
        )
        session.crash_daemon()
        drop(connection)
        assert process(snapshot["vmm"]["process"])
        session.start()
        session.wait(empty, timeout=20)
        assert not process(snapshot["vmm"]["process"])
        cp(source, "hello:/tmp/protected", request=request)
        cp("hello:/tmp/protected", output)
        assert output.read_bytes() == source.read_bytes()
        checks.append(
            "controller_loss_stops_orphan_helper_and_same_request_retries_after_recovery"
        )

        connection, request, tree, identity, _, snapshot = begin(
            "/tmp/after-supervisor", b"supervisor loss\n"
        )
        session.daemon.send_signal(signal.SIGSTOP)
        frozen = True
        terminate_process(probe, snapshot["supervisor"])
        session.wait(lambda: not process(snapshot["supervisor"]))
        assert process(snapshot["vmm"]["process"])
        rejected = subprocess.run(
            [str(probe), "claim", str(root), original["id"]],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert rejected.returncode == 1 and "writable disk" in rejected.stderr, (
            rejected.stderr
        )
        session.daemon.send_signal(signal.SIGCONT)
        frozen = False
        drop(connection)
        session.wait(empty, timeout=20)
        assert not process(snapshot["vmm"]["process"])
        cp(source, "hello:/tmp/after-supervisor", request=request)
        checks.append(
            "durable_lease_fences_surviving_helper_after_supervisor_loss_and_recovers_after_death"
        )

        connection, request, tree, identity, job, snapshot = begin(
            "/tmp/lost-receipt", b"first committed value\n"
        )
        send_tree(connection, tree, identity, source.read_bytes())
        path = root / "management" / job["config"]["attempt"] / "job.json"
        session.wait(lambda: json.loads(path.read_bytes())["collected"], timeout=20)
        assert not process(snapshot["vmm"]["process"])
        drop(connection)
        session.wait(empty)
        session.crash_daemon()
        session.start()
        newer = root / "newer"
        newer.write_bytes(b"later value must survive retry\n")
        cp(newer, "hello:/tmp/lost-receipt")
        receipt = cp(source, "hello:/tmp/lost-receipt", request=request)
        assert receipt["identity"] == identity
        cp("hello:/tmp/lost-receipt", output)
        assert output.read_bytes() == newer.read_bytes()
        checks.append(
            "lost_stopped_upload_receipt_survives_cold_helpers_and_restart_without_replaying_over_newer_data"
        )

        if args.faults:
            faults = root / "faults"
            faults.mkdir(mode=0o700, exist_ok=True)
            flag = faults / "management_bootstrap"
            flag.touch()
            request = str(uuid.uuid4())
            source.write_bytes(b"bootstrap retry\n")
            tree, identity = file_tree(source, source.read_bytes())
            connection = RawCopy(
                session,
                request,
                {
                    "kind": "upload",
                    "path": list(b"/tmp/bootstrap"),
                    "identity": identity,
                },
            )
            connections.append(connection)
            assert connection.status == 101
            session.wait(lambda: flag.with_suffix(".reached").exists())
            assert all(
                not (path / "status.json").exists()
                for path in (root / "attempts").iterdir()
                if path.name != original["attempt"]
            )
            session.crash_daemon()
            drop(connection)
            flag.unlink()
            session.start()
            session.wait(empty, timeout=20)
            cp(source, "hello:/tmp/bootstrap", request=request)
            checks.append(
                "controller_loss_before_bootstrap_claim_recovers_without_an_unowned_or_replayed_vm"
            )

            flag = faults / "management_gc_renamed"
            flag.touch()
            cp(source, "hello:/tmp/gc")
            session.wait(lambda: flag.with_suffix(".reached").exists())
            garbage = list((root / "management-gc").iterdir())
            assert len(garbage) == 1
            job = json.loads((garbage[0] / "job.json").read_bytes())
            assert job["terminated"] and job["collected"]
            session.crash_daemon()
            # Reproduce a recursive collector interrupted after removing its
            # metadata file. The directory's GC identity retains the proof.
            (garbage[0] / "job.json").unlink()
            flag.unlink()
            session.start()
            session.wait(empty)
            cp("hello:/tmp/gc", output)
            assert output.read_bytes() == source.read_bytes()
            checks.append(
                "partial_management_collection_recovers_after_rename_even_without_its_metadata_file"
            )

        if args.expire:
            connection, request, tree, identity, job, snapshot = begin(
                "/tmp/deadline", b"incomplete input\n"
            )
            started = time.monotonic()
            remaining = job["config"]["purpose"]["expires_ms"] / 1000 - time.time()
            assert 280 < remaining <= 300, remaining
            session.wait(empty, timeout=320)
            elapsed = time.monotonic() - started
            assert elapsed >= remaining - 3 and elapsed <= remaining + 15, (
                elapsed,
                remaining,
            )
            assert not process(snapshot["vmm"]["process"])
            drop(connection)
            evidence["default_deadline_seconds"] = {
                "remaining_at_ready": remaining,
                "observed": elapsed,
            }
            cp("hello:/tmp/deadline", output, expected=1)
            checks.append(
                "unchanged_five_minute_deadline_ends_idle_copy_helper_and_collects_staging"
            )

        assert session.inspect("hello")["observed"] == original["observed"]
        assert original_status.read_bytes() == status_bytes
        session.wait(empty)
        assert {p.name for p in (root / "attempts").iterdir()} == {original["attempt"]}
        assert not any(process(identity) for identity in identities)
        session.command("rm", "hello")
        assert json.loads(session.command("ps", "--json")) == []
        assert not list((root / "attempts").iterdir())
        checks.append(
            "application_attempt_state_and_logs_remain_stopped_and_final_removal_collects_owned_resources"
        )
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        if frozen and session.daemon is not None and session.daemon.poll() is None:
            session.daemon.send_signal(signal.SIGCONT)
        for connection in connections:
            connection.close()
        try:
            if session.daemon is None or session.daemon.poll() is not None:
                session.start()
            session.wait(empty, timeout=20)
            for instance in json.loads(session.command("ps", "--json")):
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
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
    print(f"PASS: {len(checks)} stopped-instance copy checks through real KVM")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report any acceptance failure
        traceback.print_exc()
        sys.exit(1)
