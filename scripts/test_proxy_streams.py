#!/usr/bin/env python3
"""Qualify encrypted proxy exec and file copy with real enrolled worker VMs."""

import argparse
import hashlib
import json
import os
import shutil
import signal
import socket
import sqlite3
import ssl
import struct
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from node_observer import NodeObserver
from release_bundle import digest, unpack
from test_exec_sessions import Terminal

REPO = Path(__file__).resolve().parent.parent
HEADER = "x-cell-attachment-route"
APP = "echo once >> /tmp/boots; echo application-live; while :; do /bin/busybox sleep 0.2; done"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path, help="override the packaged executable")
    parser.add_argument("--old-cell", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-pst-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    old, cell = root / "old-cell", root / "cell"
    for source, target in [
        (args.old_cell, old),
        (args.cell or package / "bin/cell", cell),
    ]:
        shutil.copyfile(source.resolve(), target)
        target.chmod(0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        old, state, output, True, package / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "worker", daemon=None)
    proxy = SimpleNamespace(root=root / "proxy", daemon=None)
    observers = [NodeObserver(owner) for owner in [session, worker, proxy]]
    children, terminals = [], []
    ingress_port, relay_port = unused_port(), unused_port()
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "old_cell_sha256": digest(old),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "actual_separate_machine": False,
        "scope": "one Linux kernel; genuine registry-6 upgrade, client-to-worker TLS through an enrolled relay, live terminal, file copy, and actual Firecracker; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.1)
        raise TimeoutError("expected proxy attachment state did not arrive")

    def command(*argv, binary=None, expected=0):
        result = subprocess.run(
            [str(binary or cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=50,
            check=False,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def spawn(owner, binary, *argv):
        with (output / f"child-{len(children)}.log").open("wb") as log:
            child = subprocess.Popen(
                [str(binary), *map(str, argv)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        children.append(child)
        owner.daemon = child
        return child

    def online():
        return any(
            n["id"] == worker_id and n["availability"] == "online"
            for n in json.loads(session.command("cluster", "nodes", "--json"))
        )

    def inspect():
        return json.loads(session.command("inspect", "remote"))

    def snapshot(attempt):
        return json.loads(
            (worker.root / "attempts" / attempt / "status.json").read_bytes()
        )

    def api(method, path, body=None):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json", HEADER: "1"},
            )
            response = connection.getresponse()
            return (
                response.status,
                dict(response.getheaders()),
                json.loads(response.read()),
            )
        finally:
            connection.close()

    def pstatus():
        return json.loads(
            command("proxy", "relay-status", "--state-dir", proxy.root).stdout
        )

    def ready():
        if not (proxy.root / "relay-status.json").exists():
            return False
        return (
            pstatus()["connected"]
            and pstatus()["workers"] == 1
            and any(
                r["node"] == proxy_id and r["online"] and r["acknowledged_workers"] == 1
                for r in json.loads(session.command("cluster", "relays"))
            )
        )

    def start_proxy():
        child = spawn(
            proxy,
            cell,
            "proxy",
            "relay",
            "--state-dir",
            proxy.root,
            "--listen",
            f"127.0.0.1:{relay_port}",
            "--advertise",
            f"127.0.0.1:{relay_port}",
        )
        wait(ready)
        assert child.poll() is None
        return child

    def unchanged():
        value = inspect()
        assert (value["id"], value["attempt"]) == (original["id"], original["attempt"])
        assert process(vmm) and snapshot(original["attempt"])["vmm"]["process"] == vmm
        assert disk.stat().st_ino == disk_inode
        assert (
            session.command("exec", "remote", "--", "/bin/cat", "/tmp/boots")
            == "once\n"
        )

    def frame_read(wire):
        def exact(count):
            result = bytearray()
            while len(result) < count:
                data = wire.recv(count - len(result))
                if not data:
                    raise EOFError("attachment closed before its complete frame")
                result.extend(data)
            return bytes(result)

        length = struct.unpack("!I", exact(4))[0]
        assert 0 < length <= 2 * 1024 * 1024
        return json.loads(exact(length))

    def cap_wire(cap, ticket=None, member=None):
        cert, key = root / "probe.pem", root / "probe.key"
        cert.write_text(
            member["certificate"]["certificate"] if member else cap["certificate"]
        )
        key.write_text(member["key"] if member else cap["key"])
        cert.chmod(0o600)
        key.chmod(0o600)
        context = ssl.create_default_context(cadata=cap["cluster"]["ca_certificate"])
        context.load_cert_chain(cert, key)
        context.set_alpn_protocols(["cell-attachment-v3"])
        wire = context.wrap_socket(
            socket.create_connection(("127.0.0.1", relay_port), timeout=5),
            server_hostname=f"worker-{worker_id}.cell.invalid",
        )
        wire.settimeout(8)
        body = json.dumps(ticket or cap["ticket"]).encode()
        wire.sendall(struct.pack("!I", len(body)) + body)
        return wire

    def rejected(cap, ticket=None, member=None):
        try:
            with cap_wire(cap, ticket, member) as wire:
                frame_read(wire)
        except (OSError, EOFError):
            return
        raise AssertionError("invalid or reused attachment capability was accepted")

    def terminal(*argv):
        result = Terminal(session, "remote", *argv)
        terminals.append(result)
        return result

    try:
        session.start()
        session.initialize_cluster(f"127.0.0.1:{unused_port()}")
        grant = root / "worker.json"
        session.command("cluster", "token", "--output", grant)
        worker_id = json.loads(
            command(
                "node",
                "join",
                "--state-dir",
                worker.root,
                "--enrollment-file",
                grant,
                binary=old,
            ).stdout
        )["node"]
        agent = spawn(
            worker,
            old,
            "worker",
            "--state-dir",
            worker.root,
            "--diagnostic-unjailed",
            "--ingress-endpoint",
            f"127.0.0.1:{ingress_port}",
        )
        wait(online)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command(
            "run",
            "-d",
            "--node",
            worker_id,
            "--name",
            "remote",
            "--entrypoint",
            "/bin/sh",
            "--user",
            "0:0",
            "--egress",
            "none",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "base",
            "--",
            "-c",
            APP,
        )
        original = wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )
        vmm = snapshot(original["attempt"])["vmm"]["process"]
        disk = worker.root / "instances" / original["id"] / "private.ext4"
        disk_inode = disk.stat().st_ino
        unchanged()
        session.stop_daemon()
        replacement = session.cell.with_name("next")
        shutil.copyfile(cell, replacement)
        replacement.chmod(0o700)
        replacement.replace(session.cell)
        session.start()
        wait(online)
        agent.terminate()
        assert agent.wait(timeout=20) == 0
        assert process(vmm)
        agent = spawn(
            worker,
            cell,
            "worker",
            "--state-dir",
            worker.root,
            "--diagnostic-unjailed",
            "--ingress-endpoint",
            f"127.0.0.1:{ingress_port}",
        )
        wait(
            lambda: (
                online()
                and any(
                    n["id"] == worker_id
                    and "direct_attachments" in n["report"].get("capabilities", [])
                    for n in json.loads(session.command("cluster", "nodes", "--json"))
                )
            )
        )
        unchanged()
        checked(
            "registry_six_and_worker_upgrade_preserve_the_original_vm_attempt_disk_and_single_application_launch"
        )

        grant = root / "proxy.json"
        session.command("cluster", "token", "--role", "proxy", "--output", grant)
        proxy_id = json.loads(
            command(
                "proxy", "join", "--state-dir", proxy.root, "--enrollment-file", grant
            ).stdout
        )["node"]
        producer = start_proxy()
        assert not list((proxy.root / "attempts").glob("*/status.json"))
        assert "application-live" in session.command("logs", "remote")
        unchanged()
        checked(
            "an_enrolled_relay_without_guest_execution_routes_live_exec_and_logs_using_client_to_worker_tls"
        )

        status, headers, cap = api(
            "GET",
            f"/v1/instances/{original['id']}/logs?attempt={original['attempt']}&offset=0",
        )
        assert (
            status == 202
            and headers.get(HEADER) == "1"
            and headers.get("cache-control") == "no-store"
        )
        bad = json.loads(json.dumps(cap["ticket"]))
        bad["operation"]["offset"] = 1
        rejected(cap, bad)
        member = json.loads((worker.root / "membership.json").read_bytes())
        rejected(cap, member=member)
        with cap_wire(cap) as wire:
            assert frame_read(wire)["failure"] is None
            assert b"application-live" in bytes(frame_read(wire)["bytes"])
        rejected(cap)
        unchanged()
        checked(
            "operation_bound_tls_capabilities_reject_mutated_actions_ordinary_worker_credentials_and_replay_without_rerunning_execution"
        )

        shell = terminal("--", "/bin/sh")
        shell.write(b"/bin/busybox stty size\n")
        shell.until(b"25 91\r\n")
        status, _, health = api("GET", "/v1/health")
        usage = health["remote_attachment_channels"]
        assert (
            status == 200
            and usage["delegated_streams"] > 0
            and usage["controller_streams"] == 0
        )
        wait(lambda: pstatus()["connections"] > 0)
        shell.resize(41, 117)
        shell.process.send_signal(signal.SIGWINCH)
        shell.write(b"/bin/busybox sleep 0.2; /bin/busybox stty size\n")
        shell.until(b"41 117\r\n")
        shell.write(b"exit 23\n")
        shell.finish(23)
        checked(
            "remote_pty_input_resize_exit_and_terminal_restoration_use_delegated_channels_with_zero_controller_payload_streams"
        )

        payload = root / "payload.bin"
        payload.write_bytes(
            hashlib.sha256(b"proxy stream fixture").digest() * (2 * 1024 * 1024 // 32)
        )
        upload_id = str(uuid.uuid4())
        session.command(
            "cp",
            "--request-id",
            upload_id,
            "--attempt",
            original["attempt"],
            payload,
            "remote:/tmp/payload.bin",
        )
        destination = root / "download.bin"
        session.command(
            "cp",
            "--attempt",
            original["attempt"],
            "remote:/tmp/payload.bin",
            destination,
        )
        assert digest(destination) == digest(payload)
        session.command(
            "cp",
            "--request-id",
            upload_id,
            "--attempt",
            original["attempt"],
            payload,
            "remote:/tmp/payload.bin",
        )
        wait(
            lambda: (
                pstatus()["bytes_from_clients"] > payload.stat().st_size
                and pstatus()["bytes_from_workers"] > payload.stat().st_size
            )
        )
        unchanged()
        checked(
            "large_live_upload_download_and_exact_upload_receipt_replay_preserve_content_and_use_encrypted_proxy_bytes"
        )

        request = str(uuid.uuid4())
        script = "echo once >> /tmp/session-count; echo DETACH_READY; while [ ! -e /tmp/release ]; do /bin/busybox sleep 0.1; done; echo RECOVERED; exit 19"
        detached = terminal(
            "--request-id",
            request,
            "--attempt",
            original["attempt"],
            "--",
            "/bin/sh",
            "-c",
            script,
        )
        detached.until(b"DETACH_READY\r\n")
        session.crash_daemon()
        detached.finish(1)
        assert process(vmm)
        session.start()
        wait(online)
        wait(ready)
        attached = terminal(
            "--request-id",
            request,
            "--attempt",
            original["attempt"],
            "--",
            "/bin/sh",
            "-c",
            script,
        )
        attached.until(b"DETACH_READY\r\n")
        session.command("exec", "remote", "--", "/bin/touch", "/tmp/release")
        attached.until(b"RECOVERED\r\n")
        attached.finish(19)
        assert (
            session.command("exec", "remote", "--", "/bin/cat", "/tmp/session-count")
            == "once\n"
        )
        unchanged()
        checked(
            "controller_sigkill_cancels_the_attachment_and_reattachment_reuses_the_existing_guest_process_and_its_request_identity"
        )

        session.command("stop", "remote")
        wait(lambda: not process(vmm))
        offline = root / "offline.txt"
        offline.write_text("stopped-copy-through-proxy\n")
        stopped_id = str(uuid.uuid4())
        session.command(
            "cp",
            "--request-id",
            stopped_id,
            "--attempt",
            original["attempt"],
            offline,
            "remote:/tmp/offline.txt",
        )
        offline_out = root / "offline-out.txt"
        session.command(
            "cp",
            "--attempt",
            original["attempt"],
            "remote:/tmp/offline.txt",
            offline_out,
        )
        assert offline_out.read_bytes() == offline.read_bytes()
        session.command(
            "cp",
            "--request-id",
            stopped_id,
            "--attempt",
            original["attempt"],
            offline,
            "remote:/tmp/offline.txt",
        )
        assert (
            inspect()["observed"]["kind"] == "stopped"
            and disk.stat().st_ino == disk_inode
        )
        wait(
            lambda: (
                api("GET", "/v1/health")[2]["remote_attachment_channels"][
                    "delegated_streams"
                ]
                == 0
            )
        )
        checked(
            "stopped_copy_preserves_management_acceptance_termination_receipts_and_scratch_release_over_the_proxy"
        )

        # The preceding client uses the original reverse-channel protocol.
        command(
            "--socket",
            session.socket_path,
            "cp",
            "--attempt",
            original["attempt"],
            offline,
            "remote:/tmp/legacy-offline.txt",
            binary=old,
        )
        legacy_out = root / "legacy-out.txt"
        command(
            "--socket",
            session.socket_path,
            "cp",
            "--attempt",
            original["attempt"],
            "remote:/tmp/legacy-offline.txt",
            legacy_out,
            binary=old,
        )
        assert legacy_out.read_bytes() == offline.read_bytes()
        checked(
            "preceding_clients_retain_stopped_copy_compatibility_with_the_shared_management_runtime"
        )

        session.command("cluster", "revoke", proxy_id)
        assert producer.wait(timeout=20) == 1
        assert "application-live" in session.command("logs", "remote")
        failed_id = str(uuid.uuid4())
        session.execute(
            "cp",
            "--request-id",
            failed_id,
            "--attempt",
            original["attempt"],
            offline,
            "remote:/tmp/unavailable.txt",
            expected=1,
        )

        def failed_grant_released():
            with sqlite3.connect(
                f"file:{state / 'controller.db'}?mode=ro", uri=True
            ) as db:
                grants = [
                    json.loads(row[0])
                    for row in db.execute("SELECT record FROM remote_management")
                ]
            return any(
                g["intent"]["request"] == failed_id
                and g["intent"]["desired"] == "closed"
                and g["state"]["kind"] == "released"
                for g in grants
            )

        wait(failed_grant_released)
        checked(
            "failed_proxy_delegation_closes_its_accepted_management_grant_and_releases_scratch_before_restart"
        )
        session.command("start", "remote")
        current = wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )
        current_vmm = snapshot(current["attempt"])["vmm"]["process"]
        error = session.execute(
            "exec", "remote", "--", "/bin/echo", "must-not-run", expected=1
        )
        assert "relay" in error.stderr
        assert process(current_vmm) and disk.stat().st_ino == disk_inode
        # Explicit older-client compatibility remains available; current clients
        # cannot silently replace the configured proxy with controller streaming.
        command(
            "--socket",
            session.socket_path,
            "exec",
            "remote",
            "--",
            "/bin/cat",
            "/tmp/offline.txt",
            binary=old,
        )
        session.command("stop", "remote")
        session.command("rm", "remote")
        wait(lambda: not process(current_vmm))
        checked(
            "proxy_revocation_denies_new_direct_authorization_without_controller_fallback_and_does_not_stop_the_application"
        )

        session.stop_daemon()
        refused = command(
            "--socket",
            session.socket_path,
            "daemon",
            "--state-dir",
            state,
            "--diagnostic-unjailed",
            "--guest-assets",
            package / "share/cell/guests/builder.json",
            binary=old,
            expected=1,
        )
        assert "unsupported cluster registry schema" in refused.stderr
        checked(
            "the_genuine_registry_six_controller_refuses_registry_seven_relay_actor_history"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain original failure before owned cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for term in terminals:
                term.close()
            for child in reversed(children):
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
            session.stop_daemon()
            for owner in [session, worker]:
                for path in (owner.root / "attempts").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if value.get("vmm", {}).get("kind") == "running" and process(
                        value["vmm"]["process"]
                    ):
                        os.kill(value["vmm"]["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(lambda: all(not process(i) for i in report["processes"]), timeout=30)
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain owned state
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
