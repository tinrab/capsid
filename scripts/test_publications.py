#!/usr/bin/env python3
"""Drive declared TCP publications through real microVMs and the public CLI."""

import argparse
import hashlib
import json
import os
import shutil
import signal
import socket
import struct
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import available, fetch, unused_port
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def exact(stream, count):
    data = bytearray()
    while len(data) < count:
        chunk = stream.recv(count - len(data))
        if not chunk:
            raise EOFError("forwarding connection closed")
        data.extend(chunk)
    return bytes(data)


def guest_stream(path, attempt, port):
    stream = socket.socket(socket.AF_UNIX)
    stream.settimeout(3)
    try:
        stream.connect(str(path))
        stream.sendall(b"CONNECT 1026\n")
        ack = bytearray()
        while not ack.endswith(b"\n"):
            ack.extend(exact(stream, 1))
            assert len(ack) <= 64
        assert ack.startswith(b"OK "), ack
        request = json.dumps({"version": 1, "attempt": attempt, "port": port}).encode()
        stream.sendall(struct.pack("!I", len(request)) + request)
        size = struct.unpack("!I", exact(stream, 4))[0]
        assert size <= 64 * 1024
        response = json.loads(exact(stream, size))
        assert response["version"] == 1 and response["attempt"] == attempt
        return stream, response["accepted"]
    except BaseException:
        stream.close()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument(
        "--legacy", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--external-address",
        help="test explicit wildcard binding, only inside an isolated network namespace",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.external_address:
        socket.inet_pton(socket.AF_INET, args.external_address)
        parent_namespace = os.environ.get("CELL_TEST_HOST_NETNS")
        if not parent_namespace or os.readlink("/proc/self/ns/net") == parent_namespace:
            parser.error("--external-address requires an isolated network namespace")
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-pb-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "host_kernel": os.uname().release,
    }
    checks, holders, clean = report["checks"], [], False

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def start(name, port, request=None, extra=(), address=None):
        return session.command(
            "run",
            "-d",
            "--name",
            name,
            "--request-id",
            request or str(uuid.uuid4()),
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            256,
            "--writable-mib",
            64,
            "-p",
            f"{address + ':' if address else ''}{port}:8080",
            *extra,
            "http",
            "--",
            "httpd",
            "-f",
            "-p",
            "8080",
            "-h",
            "/state",
        )

    def content(name, label):
        session.command(
            "exec",
            name,
            "--",
            "/bin/sh",
            "-c",
            f"printf '{label}\\n' > /state/index.html",
        )

    try:
        session.start()
        session.execute("run", "--name", "invalid", "-p", "0:80", "http", expected=2)
        session.execute(
            "run",
            "--name",
            "duplicate",
            "-p",
            "8080:80",
            "-p",
            "0.0.0.0:8080:81",
            "http",
            expected=1,
        )
        assert session.command("ps", "--json").strip() == "[]"
        assert session.command("image", "ls", "--json").strip() == "[]"
        checked("invalid_or_overlapping_publications_fail_before_acquisition")
        session.command("image", "import", args.layout, "--name", "http")
        image = json.loads(session.command("image", "inspect", "http"))["preparation"][
            "state"
        ]["image"]
        prepared = json.loads(
            (root / "images" / image["id"] / "prepared.json").read_bytes()
        )
        assert prepared["tcp_forwarding_version"] == 1
        port = unused_port()
        request = str(uuid.uuid4())
        start("web", port, request)
        content("web", "HTTP_WORKS")
        session.wait(lambda: fetch(port) == b"HTTP_WORKS\n")
        web = session.inspect("web")
        assert web["spec"]["published_ports"] == [
            {"bind_address": "127.0.0.1", "host_port": port, "guest_port": 8080}
        ]
        assert web["observed"] == {"kind": "running", "application_ready": False}
        assert f"127.0.0.1:{port}->8080/tcp" in session.command("ps")
        vm = root / "attempts" / web["attempt"] / "vm"
        config = json.loads((vm / "config.json").read_bytes())
        assert "network-interfaces" not in config
        assert "cell.tcp=8080" in config["boot-source"]["boot_args"]
        checked("real_http_through_default_loopback_publication_without_guest_nic")
        if args.external_address:
            try:
                stream = socket.create_connection(
                    (args.external_address, port), timeout=1
                )
            except OSError:
                pass
            else:
                stream.close()
                raise AssertionError(
                    "loopback publication accepted a non-loopback destination"
                )
            checked("loopback_binding_is_inaccessible_at_non_loopback_address")
        with socket.create_connection(("127.0.0.1", port), timeout=3) as stream:
            stream.sendall(b"GET / HTTP/1.0\r\n\r\n")
            stream.shutdown(socket.SHUT_WR)
            data = bytearray()
            while chunk := stream.recv(4096):
                data.extend(chunk)
            assert bytes(data).endswith(b"HTTP_WORKS\n"), data
        checked("request_half_close_preserves_application_response")
        session.command(
            "exec",
            "web",
            "--",
            "/bin/sh",
            "-c",
            "/bin/busybox head -c 2097152 /dev/zero > /state/large",
        )
        assert (
            hashlib.sha256(fetch(port, "/large")).digest()
            == hashlib.sha256(bytes(2097152)).digest()
        )
        checked("multi_megabyte_response_crosses_bounded_stream_buffers")
        before = json.loads((vm.parent / "status.json").read_bytes())
        session.crash_daemon()
        assert fetch(port) == b"HTTP_WORKS\n"
        session.start()
        after = json.loads((vm.parent / "status.json").read_bytes())
        assert (
            before["supervisor"] == after["supervisor"]
            and before["vmm"] == after["vmm"]
        )
        assert session.inspect("web")["attempt"] == web["attempt"]
        assert fetch(port) == b"HTTP_WORKS\n"
        start("web", port, request)
        assert session.inspect("web")["id"] == web["id"]
        checked("publication_survives_daemon_loss_and_creation_retry_with_same_vm")
        session.command(
            "exec", "web", "--", "/bin/busybox", "httpd", "-p", "8081", "-h", "/state"
        )
        assert (
            session.command(
                "exec",
                "web",
                "--",
                "/bin/busybox",
                "wget",
                "-qO-",
                "http://127.0.0.1:8081/",
            )
            == "HTTP_WORKS\n"
        )
        denied, accepted = guest_stream(vm / "vsock.sock", web["attempt"], 8081)
        denied.close()
        assert not accepted
        checked("listening_but_undeclared_guest_port_cannot_be_forwarded")
        for _ in range(16):
            stream, accepted = guest_stream(vm / "vsock.sock", web["attempt"], 8080)
            holders.append(stream)
            assert accepted
        try:
            excess, accepted = guest_stream(vm / "vsock.sock", web["attempt"], 8080)
            excess.close()
            assert not accepted
        except (EOFError, ConnectionResetError, BrokenPipeError):
            pass
        assert (
            session.command("exec", "web", "--", "/bin/echo", "responsive")
            == "responsive\n"
        )
        for stream in holders:
            stream.close()
        holders.clear()
        session.wait(lambda: fetch(port) == b"HTTP_WORKS\n")
        checked("connection_limit_keeps_management_responsive_and_recovers_capacity")
        with socket.socket() as conflict:
            conflict.bind(("127.0.0.1", 0))
            conflict.listen()
            occupied = conflict.getsockname()[1]
            first = unused_port()
            session.execute(
                "run",
                "-d",
                "--name",
                "conflict",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "-p",
                f"{first}:8080",
                "-p",
                f"{occupied}:8081",
                "http",
                expected=1,
            )
            failed = session.inspect("conflict")
            snapshot = json.loads(
                (root / "attempts" / failed["attempt"] / "status.json").read_bytes()
            )
            assert snapshot["vmm"] == {"kind": "exited", "code": None}
            assert "cannot publish TCP" in failed["observed"]["reason"]
            available(first)
            session.command("rm", "conflict")
        assert fetch(port) == b"HTTP_WORKS\n"
        checked("port_conflict_prevents_vmm_spawn_and_rolls_back_prior_bindings")
        second_port = unused_port()
        start(
            "second", second_port, address="0.0.0.0" if args.external_address else None
        )
        content("second", "SECOND_WORKS")
        assert (
            fetch(second_port) == b"SECOND_WORKS\n" and fetch(port) == b"HTTP_WORKS\n"
        )
        if args.external_address:
            assert (
                fetch(second_port, address=args.external_address) == b"SECOND_WORKS\n"
            )
            checked("explicit_wildcard_binding_serves_non_loopback_address")
        checked("two_vms_can_publish_the_same_guest_port_with_private_state")
        active = socket.create_connection(("127.0.0.1", port), timeout=3)
        session.command("stop", "web")
        assert f"127.0.0.1:{port}->8080/tcp" not in session.command("ps")
        try:
            assert active.recv(1) == b""
        except ConnectionResetError:
            pass
        active.close()
        available(port)
        session.command("start", "web")
        restarted = session.inspect("web")
        assert restarted["id"] == web["id"] and restarted["attempt"] != web["attempt"]
        assert restarted["spec"] == web["spec"]
        session.wait(lambda: fetch(port) == b"HTTP_WORKS\n")
        assert fetch(second_port) == b"SECOND_WORKS\n"
        session.command("stop", "web")
        available(port)
        checked(
            "explicit_start_restores_publications_and_private_data_on_a_new_attempt"
        )
        session.command("rm", "web")
        assert fetch(second_port) == b"SECOND_WORKS\n"
        session.command("stop", "second")
        session.command("rm", "second")
        available(second_port)
        checked("stop_closes_live_connections_and_releases_ports_before_removal")
        crash_port = unused_port()
        crash_request = str(uuid.uuid4())
        start("crashed", crash_port, crash_request)
        content("crashed", "BEFORE_CRASH")
        assert fetch(crash_port) == b"BEFORE_CRASH\n"
        crashed = session.inspect("crashed")
        snapshot = json.loads(
            (root / "attempts" / crashed["attempt"] / "status.json").read_bytes()
        )
        os.kill(snapshot["vmm"]["process"]["pid"], signal.SIGKILL)
        session.wait(
            lambda: session.inspect("crashed")["observed"]["kind"] == "unknown"
        )
        available(crash_port)
        retry = json.loads(session.command("inspect", "--request", crash_request))
        assert (
            retry["instance"]["attempt"] == crashed["attempt"]
            and retry["instance"]["observed"]["kind"] == "unknown"
        )
        session.command("stop", "crashed")
        session.command("rm", "crashed")
        checked(
            "vmm_loss_releases_publication_and_preserves_unknown_outcome_without_replay"
        )
        auto_port = unused_port()
        auto_request = str(uuid.uuid4())
        auto_args = [
            "run",
            "--rm",
            "-d",
            "--name",
            "automatic",
            "--request-id",
            auto_request,
            "--memory-mib",
            "256",
            "--writable-mib",
            "64",
            "-p",
            f"{auto_port}:8080",
            "--entrypoint",
            "/bin/sh",
            "http",
            "--",
            "-c",
            "echo automatic > /state/index.html; /bin/busybox httpd -f -p 8080 -h /state & while [ ! -e /state/finish ]; do sleep 1; done; echo natural-exit; exit 11",
        ]
        session.command(*auto_args)
        automatic = session.inspect("automatic")
        session.wait(lambda: fetch(auto_port) == b"automatic\n")
        with socket.create_connection(("127.0.0.1", auto_port), timeout=2) as held:
            held.sendall(b"GET / HTTP/1.1\r\nHost: cell\r\n")
            session.command(
                "exec", "automatic", "--", "/bin/busybox", "touch", "/state/finish"
            )
            session.wait(
                lambda: (
                    session.inspect(automatic["id"])["observed"]["kind"] == "removed"
                )
            )
            try:
                assert held.recv(1) == b""
            except ConnectionResetError:
                pass
        available(auto_port)
        assert not (root / "attempts" / automatic["attempt"]).exists()
        retry = [value for value in auto_args if value != "-d"]
        assert "natural-exit\n" in session.execute(*retry, expected=11).stdout
        checked(
            "automatic_removal_after_natural_exit_releases_published_listener_and_live_streams_and_preserves_result"
        )
        legacy = json.loads(args.legacy.read_bytes())
        legacy.pop("tcp_forwarding_version", None)
        legacy_dir = root / "legacy"
        legacy_dir.mkdir(mode=0o700)
        for key in ("kernel", "runtime", "application"):
            source = args.legacy.parent / legacy[key]["path"]
            destination = legacy_dir / source.name
            shutil.copyfile(source, destination)
            legacy[key]["path"] = destination.name
        legacy_path = legacy_dir / "prepared.json"
        legacy_path.write_text(json.dumps(legacy))
        legacy_port = unused_port()
        result = session.execute(
            "run",
            "--name",
            "legacy",
            "--prepared",
            legacy_path,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            "-p",
            f"{legacy_port}:8080",
            expected=1,
        )
        assert "does not support TCP publication" in result.stderr
        failed = session.inspect("legacy")
        snapshot = json.loads(
            (root / "attempts" / failed["attempt"] / "status.json").read_bytes()
        )
        assert snapshot["vmm"] == {"kind": "exited", "code": None}
        available(legacy_port)
        session.command("rm", "legacy")
        checked("legacy_guest_capability_fails_before_vmm_spawn")
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert (
            usage["used_bytes"] == 0
            and usage["reserved_bytes"] == 0
            and usage["leases"] == 0
        ), usage
        report["instance"] = web
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        for stream in holders:
            stream.close()
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["state_root"] = str(root) if not clean else None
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
    print(f"PASS: {len(checks)} real-VM TCP publication checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - retain any acceptance failure
        traceback.print_exc()
        sys.exit(1)
