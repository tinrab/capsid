#!/usr/bin/env python3
"""Verify file copy through the CLI, daemon, vsock, and real guest filesystems."""

import argparse
import hashlib
import json
import os
import shutil
import socket
import struct
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


class RawCopy:
    def __init__(self, session, request, action, target="hello", expected_attempt=None):
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.settimeout(10)
        self.socket.connect(str(session.socket_path))
        body = {"request_id": request, "action": action}
        if expected_attempt is not None:
            body["expected_attempt"] = expected_attempt
        body = json.dumps(body).encode()
        headers = f"POST /v1/instances/{target}/files HTTP/1.1\r\nHost: cell\r\nConnection: upgrade\r\nUpgrade: cell-files-v1\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n".encode()
        self.socket.sendall(headers + body)
        reply = bytearray()
        while not reply.endswith(b"\r\n\r\n"):
            byte = self.socket.recv(1)
            if not byte or len(reply) > 65536:
                raise RuntimeError("invalid copy upgrade reply")
            reply.extend(byte)
        self.status = int(reply.split()[1])

    def send(self, packet):
        data = json.dumps(packet, separators=(",", ":")).encode()
        self.socket.sendall(struct.pack(">I", len(data)) + data)

    def exact(self, count):
        data = bytearray()
        while len(data) < count:
            chunk = self.socket.recv(count - len(data))
            if not chunk:
                raise EOFError("copy connection closed before its reply")
            data.extend(chunk)
        return data

    def response(self):
        count = struct.unpack(">I", self.exact(4))[0]
        assert 0 < count <= 65536
        return json.loads(self.exact(count))

    def close(self):
        self.socket.close()


def file_tree(path, data):
    tree = {
        "name": list(path.name.encode()),
        "contents": False,
        "entries": [
            {
                "path": [],
                "node": {
                    "kind": "file",
                    "mode": path.stat().st_mode & 0o777,
                    "bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                },
            }
        ],
    }
    identity = hashlib.sha256(
        json.dumps(tree, separators=(",", ":")).encode()
    ).hexdigest()
    return tree, identity


def send_tree(connection, tree, identity, data, corrupt=False):
    connection.send(
        {
            "kind": "header",
            "version": 1,
            "name": tree["name"],
            "contents": tree["contents"],
            "count": len(tree["entries"]),
            "identity": identity,
        }
    )
    for entry in tree["entries"]:
        connection.send({"kind": "entry", "entry": entry})
    if data:
        connection.send(
            {
                "kind": "data",
                "index": 0,
                "bytes": list(b"x" * len(data) if corrupt else data),
            }
        )
    connection.send({"kind": "end_file", "index": 0})
    connection.send({"kind": "complete", "identity": identity})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--older-runtime", type=Path)
    parser.add_argument("--disk-pressure", action="store_true")
    parser.add_argument(
        "--assets",
        type=Path,
        help="also exercise copy in a converted non-root OCI image",
    )
    parser.add_argument(
        "--identity", type=Path, default=REPO / "fixtures/oci/identity.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-copy-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, evidence, connections = [], {}, []
    manifest = json.loads(args.prepared.read_text())
    driver_sha256 = digest(Path(__file__))
    assets = json.loads(args.assets.read_text()) if args.assets is not None else None
    clean = False

    def cp(source, destination, request=None, expected=0):
        arguments = ["cp", source, destination, "--json"]
        if request:
            arguments += ["--request-id", request]
        result = session.execute(*arguments, expected=expected)
        return json.loads(result.stdout) if expected == 0 else result

    def guest(*argv, expected=0, target="hello"):
        return session.command("exec", target, "--", *argv, expected=expected)

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "hello",
            "--writable-mib",
            "64",
            "--prepared",
            args.prepared,
        )
        source = root / "source"
        source.mkdir()
        (source / "nested").mkdir()
        (source / "empty").mkdir()
        data = bytes(range(256)) * 2048
        (source / "nested/binary").write_bytes(data)
        (source / "script").write_bytes(b"#!/bin/sh\necho copied\n")
        (source / "script").chmod(0o751)
        (source / "link").symlink_to("nested/binary")
        (source / "absolute").symlink_to("/outside-of-transfer")
        raw_name = os.fsdecode(b"opaque-\xff")
        (source / raw_name).write_bytes(b"non-UTF8 filename")
        receipt = cp(source, "hello:/tmp/project")
        assert receipt["entries"] == 8, receipt
        assert (
            guest("/bin/busybox", "sha256sum", "/tmp/project/nested/binary").split()[0]
            == hashlib.sha256(data).hexdigest()
        )
        output = root / "output"
        output.mkdir()
        cp("hello:/tmp/project", output)
        assert (output / "project/nested/binary").read_bytes() == data
        assert (output / "project" / raw_name).read_bytes() == b"non-UTF8 filename"
        assert os.readlink(output / "project/link") == "nested/binary"
        assert os.readlink(output / "project/absolute") == "/outside-of-transfer"
        assert (output / "project/script").stat().st_mode & 0o777 == 0o751
        assert (output / "project/empty").is_dir()
        evidence["binary_round_trip_bytes"] = len(data)
        checks.append(
            "directory_round_trip_preserves_bytes_names_modes_empty_directories_and_links"
        )

        deep = root / "deep"
        leaf = deep
        for _ in range(64):
            leaf.mkdir()
            leaf /= "d"
        leaf.write_bytes(b"maximum supported depth")
        cp(deep, "hello:/tmp/deep")
        cp("hello:/tmp/deep", output)
        assert (output / leaf.relative_to(root)).read_bytes() == leaf.read_bytes()
        leaf.unlink()
        leaf.mkdir()
        (leaf / "too-deep").write_bytes(b"over the depth limit")
        rejected = cp(deep, "hello:/tmp/not-published", expected=1)
        assert "depth limit" in rejected.stderr, rejected.stderr
        assert (
            guest("sh", "-c", "test ! -e /tmp/not-published; echo absent") == "absent\n"
        )
        checks.append(
            "maximum_directory_depth_round_trips_and_excess_depth_is_rejected_before_publication"
        )

        cp(source / "script", "hello:/tmp/renamed")
        assert guest("sh", "/tmp/renamed") == "copied\n"
        cp("hello:/tmp/renamed", output / "renamed-local")
        assert (output / "renamed-local").read_bytes() == (
            source / "script"
        ).read_bytes()
        cp(str(source) + "/.", "hello:/tmp/merge")
        contents = root / "contents"
        contents.mkdir()
        cp("hello:/tmp/merge/.", contents)
        assert (contents / "nested/binary").read_bytes() == data and not (
            contents / "merge"
        ).exists()
        checks.append(
            "explicit_file_names_and_directory_contents_have_correct_copy_semantics"
        )

        guest("sh", "-c", "echo unrelated > /tmp/project/keep")
        cp(source, "hello:/tmp/project/..", expected=1)
        cp(str(source) + "/.", "hello:/tmp/project")
        assert guest("cat", "/tmp/project/keep") == "unrelated\n"
        checks.append(
            "guest_traversal_rejected_and_unrelated_destination_entries_preserved"
        )

        original = root / "payload"
        original.write_bytes(b"original upload\n")
        original.chmod(0o644)
        tree, identity = file_tree(original, original.read_bytes())
        request = str(uuid.uuid4())
        lost = RawCopy(
            session,
            request,
            {"kind": "upload", "path": list(b"/tmp/lost"), "identity": identity},
        )
        connections.append(lost)
        assert lost.status == 101
        send_tree(lost, tree, identity, original.read_bytes())
        session.wait(
            lambda: (
                guest("sh", "-c", "test ! -f /tmp/lost || cat /tmp/lost")
                == "original upload\n"
            )
        )
        lost.close()
        connections.remove(lost)
        guest("sh", "-c", "echo application-update > /tmp/lost")
        receipt = cp(original, "hello:/tmp/lost", request=request)
        assert (
            receipt["identity"] == identity
            and guest("cat", "/tmp/lost") == "application-update\n"
        )
        journal = json.loads(
            guest("cat", f"/proc/1/root/run/data/.cell-copy/journal/{request}.json")
        )
        assert (
            journal["state"]["kind"] == "complete"
            and journal["state"]["receipt"]["request_id"] == request
        )
        session.crash_daemon()
        session.start()
        cp(original, "hello:/tmp/lost", request=request)
        assert guest("cat", "/tmp/lost") == "application-update\n"
        checks.append(
            "lost_receipt_and_controller_restart_return_durable_result_without_replaying_write"
        )

        original.write_bytes(b"different input\n")
        rejected = cp(original, "hello:/tmp/lost", request=request, expected=1)
        assert "different contents or destination" in rejected.stderr
        assert guest("cat", "/tmp/lost") == "application-update\n"
        checks.append("same_upload_id_rejects_changed_contents_before_publication")

        bad = RawCopy(
            session,
            str(uuid.uuid4()),
            {"kind": "upload", "path": list(b"/tmp/lost"), "identity": identity},
        )
        connections.append(bad)
        assert bad.status == 101
        send_tree(bad, tree, identity, b"original upload\n", corrupt=True)
        rejected = bad.response()
        assert rejected["kind"] == "rejected" and "checksum" in rejected["message"], (
            rejected
        )
        bad.close()
        connections.remove(bad)
        assert guest("cat", "/tmp/lost") == "application-update\n"
        checks.append(
            "corrupt_payload_is_rejected_without_changing_existing_destination"
        )

        for _ in range(2):
            pending = RawCopy(
                session,
                str(uuid.uuid4()),
                {"kind": "upload", "path": list(b"/tmp/pending"), "identity": identity},
            )
            connections.append(pending)
            assert pending.status == 101
        rejected = cp(original, "hello:/tmp/capacity", expected=1)
        assert "concurrency limit" in rejected.stderr, rejected.stderr
        assert guest("echo", "responsive") == "responsive\n"
        for connection in connections:
            connection.close()
        connections.clear()
        probe_id = str(uuid.uuid4())

        def capacity_recovered():
            probe = RawCopy(
                session,
                probe_id,
                {"kind": "upload", "path": list(b"/tmp/probe"), "identity": identity},
            )
            try:
                assert probe.status in (101, 422, 503), probe.status
                return probe.status == 101
            finally:
                probe.close()

        session.wait(capacity_recovered)
        cp(original, "hello:/tmp/recovered")
        checks.append(
            "two_copy_limit_keeps_management_responsive_and_recovers_after_disconnect"
        )

        guest(
            "sh",
            "-c",
            "mkdir -p /tmp/escape/source; echo sentinel > /state/sentinel; /bin/busybox ln -s /state /tmp/escape/source/nested",
        )
        rejected = cp(source, "hello:/tmp/escape", expected=1)
        assert "conflicts" in rejected.stderr, rejected.stderr
        assert guest("cat", "/state/sentinel") == "sentinel\n"
        checks.append(
            "destination_parent_symlink_is_rejected_without_modifying_its_target"
        )

        missing = cp("hello:/does-not-exist", output / "missing", expected=1)
        assert (
            "source failed" in missing.stderr and not (output / "missing").exists()
        ), missing.stderr
        large = root / "too-large"
        with large.open("wb") as stream:
            stream.truncate(256 * 1024 * 1024 + 1)
        assert "byte limit" in cp(large, "hello:/tmp/oversize", expected=1).stderr
        checks.append(
            "missing_source_and_oversize_local_payload_fail_before_destination_changes"
        )

        sentinel_entrypoint = root / "must-not-run"
        sentinel_entrypoint.write_bytes(
            b"#!/bin/sh\necho unexpected-launch > /tmp/management-launched\nexit 77\n"
        )
        sentinel_entrypoint.chmod(0o755)
        cp(sentinel_entrypoint, "hello:/app/hello")
        session.command("stop", "hello")
        stopped = session.inspect("hello")
        status_path = root / "attempts" / stopped["attempt"] / "status.json"

        def application_terminated():
            snapshot = json.loads(status_path.read_bytes())
            return snapshot["vmm"]["kind"] == "exited" and not process(
                snapshot["supervisor"]
            )

        session.wait(application_terminated)
        old_status = status_path.read_bytes()
        request = str(uuid.uuid4())
        receipt = cp(original, "hello:/tmp/stopped", request=request)
        assert cp(original, "hello:/tmp/stopped", request=request) == receipt
        cp("hello:/tmp/stopped", output / "stopped-result")
        assert (output / "stopped-result").read_bytes() == original.read_bytes()
        missing = cp(
            "hello:/tmp/management-launched", output / "must-not-exist", expected=1
        )
        assert (
            "No such file" in missing.stderr
            and not (output / "must-not-exist").exists()
        ), missing.stderr
        assert session.inspect("hello")["observed"] == stopped["observed"]
        assert status_path.read_bytes() == old_status
        session.wait(lambda: not list((root / "management").iterdir()))
        assert {path.name for path in (root / "attempts").iterdir()} == {
            stopped["attempt"]
        }
        session.command("rm", "hello")
        checks.append(
            "stopped_copy_round_trips_and_retrieves_receipts_without_launching_the_app_or_changing_its_state"
        )

        if args.disk_pressure:
            session.command(
                "run",
                "-d",
                "--name",
                "small",
                "--writable-mib",
                "32",
                "--prepared",
                args.prepared,
            )
            guest(
                "sh",
                "-c",
                "echo unchanged > /tmp/protected; /bin/busybox dd if=/dev/zero of=/state/filler bs=1048576 count=22",
                target="small",
            )
            large = root / "fits-after-cleanup"
            with large.open("wb") as stream:
                stream.truncate(8 * 1024 * 1024)
            request = str(uuid.uuid4())
            rejected = cp(large, "small:/tmp/protected", request=request, expected=1)
            evidence["disk_pressure_diagnostic"] = rejected.stderr
            assert guest("cat", "/tmp/protected", target="small") == "unchanged\n"
            record = json.loads(
                guest(
                    "cat",
                    f"/proc/1/root/run/data/.cell-copy/journal/{request}.json",
                    target="small",
                )
            )
            assert record["state"]["kind"] == "receiving", record
            guest("/bin/busybox", "rm", "/state/filler", target="small")
            cp(large, "small:/tmp/protected", request=request)
            assert (
                guest(
                    "/bin/busybox", "sha256sum", "/tmp/protected", target="small"
                ).split()[0]
                == hashlib.sha256(bytes(8 * 1024 * 1024)).hexdigest()
            )
            session.command("stop", "small")
            session.command("rm", "small")
            checks.append(
                "guest_disk_exhaustion_preserves_destination_and_same_request_can_retry_before_publication"
            )

        if args.assets is not None:
            session.command("image", "import", args.identity, "--name", "identity")
            session.command(
                "run", "-d", "--name", "nonroot", "--writable-mib", "64", "identity"
            )
            cp(source, "nonroot:/workspace/project")
            assert (
                guest(
                    "sh",
                    "-c",
                    "id -u; /workspace/project/script; echo writable >> /workspace/project/script; test -r /workspace/project/nested/binary",
                    target="nonroot",
                )
                == "1001\ncopied\n"
            )
            restored = root / "nonroot-result"
            restored.mkdir()
            cp("nonroot:/workspace/project", restored)
            assert (restored / "project/script").stat().st_uid == os.geteuid()
            assert (restored / "project/script").read_bytes().endswith(b"writable\n")
            session.command("stop", "nonroot")
            cp(source / "script", "nonroot:/workspace/stopped-script")
            cp("nonroot:/workspace/stopped-script", restored / "stopped-script")
            assert (restored / "stopped-script").read_bytes() == (
                source / "script"
            ).read_bytes()
            session.command("rm", "nonroot")
            checks.append(
                "converted_nonroot_image_can_use_copied_files_and_host_receives_under_client_identity"
            )

        if args.older_runtime is not None:
            older = root / "older"
            older.mkdir()
            old = json.loads(args.prepared.read_text())
            for name in ("kernel", "runtime", "application"):
                path = (
                    args.older_runtime
                    if name == "runtime"
                    else args.prepared.parent / old[name]["path"]
                )
                shutil.copyfile(path, older / name)
                old[name] = {
                    "path": name,
                    "sha256": digest(path),
                    "size_bytes": path.stat().st_size,
                }
            (older / "prepared.json").write_text(json.dumps(old))
            session.command(
                "run", "-d", "--name", "older", "--prepared", older / "prepared.json"
            )
            rejected = cp(original, "older:/tmp/not-copied", expected=1)
            assert "does not support file copy" in rejected.stderr, rejected.stderr
            assert (
                session.execute(
                    "exec", "older", "--", "cat", "/tmp/not-copied", expected=1
                ).stdout
                == ""
            )
            session.command("stop", "older")
            if args.assets is not None:
                stopped = session.inspect("older")
                cp(original, "older:/tmp/managed-with-current-runtime")
                cp("older:/tmp/managed-with-current-runtime", output / "older-result")
                assert (output / "older-result").read_bytes() == original.read_bytes()
                assert session.inspect("older")["attempt"] == stopped["attempt"]
                assert session.inspect("older")["observed"] == stopped["observed"]
                checks.append(
                    "current_management_bundle_copies_an_older_stopped_guest_without_upgrading_its_application_attempt"
                )
            session.command("rm", "older")
            evidence["older_runtime_sha256"] = old["runtime"]["sha256"]
            checks.append(
                "older_guest_capability_rejected_before_any_transfer_or_mutation"
            )
        assert json.loads(session.command("ps", "--json")) == []
        assert not list((root / "attempts").iterdir())
        clean = True
    finally:
        for connection in connections:
            connection.close()
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    for name in ("serial-log.json", "status.json", "supervisor.json"):
                        path = root / "attempts" / instance["attempt"] / name
                        if path.exists():
                            shutil.copyfile(
                                path, args.report_dir / f"{instance['attempt']}-{name}"
                            )
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "evidence": evidence,
            "cell_sha256": digest(session.cell),
            "driver_sha256": driver_sha256,
            "prepared": manifest,
            "guest_assets": assets,
            "host_kernel": os.uname().release,
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm all VMMs and helpers stopped before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} real-VM file-copy checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report any acceptance failure
        traceback.print_exc()
        sys.exit(1)
