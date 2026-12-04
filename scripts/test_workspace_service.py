#!/usr/bin/env python3
"""Qualify the guest storage service with three real VMs and fixed fixture routes."""

import argparse
import json
import os
import re
import select
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import scratch
from acceptance_process import process, resources
from guest_images import digest, make_disk
from smoke import prerequisites
from test_guest import Guest, exact, finish, launch
from test_workspace_backend import execute

REPO = Path(__file__).resolve().parent.parent


def constant(source, name):
    contract = (REPO / "capsid-protocol/src" / source).read_text()
    return int(re.search(rf"pub const {name}: u32 = (\d+);", contract)[1])


VERSION = constant("lib.rs", "VERSION")
CONTROL_PORT = constant("ports.rs", "WORKSPACE_CONTROL")
DATA_PORT = constant("ports.rs", "WORKSPACE_DATA")


def identity():
    return str(uuid.uuid4())


class Observer:
    """Sample every owned VMM, including the storage replacement during recovery."""

    def __init__(self, guests, work):
        self.guests, self.work = guests, work
        self.stop = threading.Event()
        self.errors = []
        self.peak_vms = self.peak_rss_kib = 0
        self.minimum_free_bytes = shutil.disk_usage(work).free
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def run(self):
        try:
            while not self.stop.is_set():
                live = [
                    g
                    for g in self.guests
                    if g.process is not None and g.process.poll() is None
                ]
                rss = resources(os.getpid())["rss_kib"]
                for guest in live:
                    try:
                        rss += resources(guest.process.pid)["rss_kib"]
                    except (FileNotFoundError, ProcessLookupError, KeyError):
                        if guest.process.poll() is None:
                            raise
                self.peak_vms = max(self.peak_vms, len(live))
                self.peak_rss_kib = max(self.peak_rss_kib, rss)
                self.minimum_free_bytes = min(
                    self.minimum_free_bytes, shutil.disk_usage(self.work).free
                )
                assert len(live) <= 3, "three-VMM service fixture ceiling exceeded"
                assert rss <= 8 * 1024**2, "eight-GiB runtime memory budget exceeded"
                assert self.minimum_free_bytes >= 20 * 1024**3, (
                    "disk headroom exhausted"
                )
                self.stop.wait(0.05)
        except BaseException as error:
            self.errors.append(repr(error))

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        assert not self.thread.is_alive(), "resource observer did not stop"
        return {
            "peak_live_vms": self.peak_vms,
            "peak_runtime_rss_kib": self.peak_rss_kib,
            "minimum_free_bytes": self.minimum_free_bytes,
            "errors": self.errors,
        }


def connect(guest, port):
    stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        stream.settimeout(3)
        stream.connect(str(guest.root / "vsock.sock"))
        stream.sendall(f"CONNECT {port}\n".encode())
        reply = bytearray()
        while not reply.endswith(b"\n") and len(reply) < 64:
            reply.extend(exact(stream, 1))
        assert reply.startswith(b"OK "), reply
        return stream
    except BaseException:
        stream.close()
        raise


def send(stream, value):
    payload = json.dumps(value).encode()
    assert len(payload) <= 65536
    stream.sendall(struct.pack(">I", len(payload)) + payload)


def receive(stream):
    length = struct.unpack(">I", exact(stream, 4))[0]
    assert 0 < length <= 65536
    return json.loads(exact(stream, length))


def rpc(storage, action, *, lose_response=False, error=False):
    with connect(storage, CONTROL_PORT) as stream:
        send(
            stream,
            {"version": VERSION, "storage_attempt": storage.id, "action": action},
        )
        if lose_response:
            return None
        response = receive(stream)
        assert (
            response["version"] == VERSION and response["storage_attempt"] == storage.id
        ), response
        result = response["result"]
        assert (result["kind"] == "error") == error, result
        return result


class Route:
    """Fixture host chooses the grant and destination; client bytes cannot alter them."""

    def __init__(self, client, storage, port, grant):
        self.storage, self.client, self.port, self.grant = storage, client, port, grant
        self.stop = threading.Event()
        self.error = None
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(client.root / f"vsock.sock_{port}"))
        self.listener.listen(1)
        self.listener.settimeout(0.1)
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def run(self):
        try:
            while not self.stop.is_set():
                try:
                    client, _ = self.listener.accept()
                    break
                except TimeoutError:
                    pass
            else:
                return
            with client, connect(self.storage, DATA_PORT) as server:
                send(
                    server,
                    {
                        "version": VERSION,
                        "storage_attempt": self.storage.id,
                        "grant": self.grant["id"],
                        "attempt": self.client.id,
                    },
                )
                response = receive(server)
                assert response == {"kind": "connected", "grant": self.grant["id"]}, (
                    response
                )
                client.settimeout(2)
                while not self.stop.is_set():
                    ready, _, _ = select.select([client, server], [], [], 0.1)
                    for source in ready:
                        data = source.recv(65536)
                        if not data:
                            return
                        (server if source is client else client).sendall(data)
        except BaseException as error:
            self.error = repr(error)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        self.listener.close()
        assert not self.thread.is_alive(), "route termination unconfirmed"
        assert self.error is None, self.error


def mount(client, storage, port, grant, routes, target="/workspaces/alpha"):
    execute(
        client,
        f"mkdir -p {target}; /bin/busybox mount -t tmpfs -o ro,nodev,nosuid,size=4k unavailable {target}",
    )
    routes.append(Route(client, storage, port, grant))
    result = client.request(
        {
            "kind": "exec",
            "argv": ["/bin/workspace-probe", "mount", str(port), target, "/data", ""],
        },
        f"mount-{port}",
    )
    assert result["kind"] == "exec", result
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if f" {target} fuse.sshfs " in execute(client, "cat /proc/mounts"):
            return
        status = client.request({"kind": "exec_status", "exec_id": f"mount-{port}"})
        assert status["state"]["kind"] != "exited", status
        time.sleep(0.05)
    raise TimeoutError("workspace service mount did not appear")


def grant(storage, workspace, client, access="read_write"):
    return {
        "id": identity(),
        "workspace": workspace,
        "attachment": identity(),
        "generation": 1,
        "instance": identity(),
        "attempt": client.id,
        "storage_attempt": storage.id,
        "access": access,
    }


def start_service(storage, number):
    request_id = f"service-{number}"
    result = storage.request(
        {
            "kind": "exec",
            "argv": [
                "/bin/capsid-workspace",
                "serve",
                "/storage",
                "/dev/vdd",
                "/bin/sftp-server",
            ],
        },
        request_id,
    )
    assert result["kind"] == "exec", result
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        status = storage.request({"kind": "exec_status", "exec_id": request_id})
        assert status["state"]["kind"] != "exited", status
        try:
            return rpc(storage, {"kind": "hello"})
        except (OSError, ConnectionError):
            time.sleep(0.05)
    raise TimeoutError("storage service did not answer hello")


def storage_guest(work, prepared, disk, guests):
    assert sum(g.process.poll() is None for g in guests) < 3
    storage = Guest(
        work,
        prepared,
        True,
        guests,
        memory_mib=512,
        attempt_id=identity(),
        extra_drives=[
            {
                "drive_id": "workspaces",
                "path_on_host": str(disk),
                "is_root_device": False,
                "is_read_only": False,
            }
        ],
    )
    storage.wait({"kind": "hello"}, lambda r: r.get("state", {}).get("kind") == "ready")
    mounted = storage.request(
        {
            "kind": "mount_volumes",
            "mounts": [{"device": 0, "target": "/storage", "read_only": False}],
        }
    )
    assert mounted == {"kind": "state", "state": {"kind": "ready"}}, mounted
    launch(storage, "storage")
    start_service(storage, 1)
    return storage


def stop_guest(guest):
    guest.request({"kind": "stop", "grace_ms": 2000})
    terminal = guest.wait(
        {"kind": "status"},
        lambda r: r.get("state", {}).get("kind") == "exited",
        timeout=10,
    )
    finish(guest, terminal["state"]["outcome"])


def checks(storage, parent, child, routes, report):
    workspace, foreign = identity(), identity()
    create = {
        "kind": "create",
        "workspace": workspace,
        "uid": 1_000_000,
        "quota": {"bytes": 65536, "inodes": 16},
    }
    rpc(storage, create, lose_response=True)
    ready = rpc(storage, create)
    assert ready["state"] == "ready" and ready["uid"] == 1_000_000, ready
    execute(
        storage,
        "/bin/capsid-workspace serve /storage /dev/vdd /bin/sftp-server",
        success=False,
    )
    rpc(storage, {**create, "uid": 1_000_001}, error=True)
    rpc(storage, {**create, "workspace": foreign, "uid": 1_000_001})
    cancelled = {**create, "workspace": identity(), "uid": 1_000_002}
    assert rpc(storage, {**cancelled, "kind": "delete"})["state"] == "removed"
    assert rpc(storage, cancelled)["state"] == "removed"
    report["checks"].append(
        "delete-before-create retains a tombstone that rejects delayed materialization"
    )
    report["checks"].append(
        "durable materialization, distinct quota identities, and lost-create replay"
    )
    writer = grant(storage, workspace, child)
    reader = grant(storage, workspace, parent, "read_only")
    rpc(storage, {"kind": "grant", "grant": writer}, lose_response=True)
    assert (
        rpc(storage, {"kind": "grant", "grant": writer})["grant"]["state"] == "active"
    )
    rpc(storage, {"kind": "grant", "grant": reader})
    with connect(storage, DATA_PORT) as stream:
        send(
            stream,
            {
                "version": VERSION,
                "storage_attempt": storage.id,
                "grant": writer["id"],
                "attempt": parent.id,
            },
        )
        assert receive(stream)["kind"] == "error"
    rpc(
        storage,
        {"kind": "grant", "grant": grant(storage, workspace, parent)},
        error=True,
    )
    mount(child, storage, 2400, writer, routes)
    mount(parent, storage, 2401, reader, routes)
    started = time.monotonic()
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result first")
    assert execute(parent, "cat /workspaces/alpha/result") == "first"
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result second")
    assert execute(parent, "cat /workspaces/alpha/result") == "second"
    report["publish_reopen_ms"] = (time.monotonic() - started) * 1000
    report["checks"].append(
        "live reader publication and atomic replacement through service-owned sessions"
    )
    execute(parent, "echo forbidden > /workspaces/alpha/forbidden", success=False)
    execute(
        child,
        f"/bin/busybox ln -s /storage/workspaces/{foreign}/data /workspaces/alpha/foreign",
    )
    execute(parent, "cat /workspaces/alpha/foreign/result", success=False)
    execute(child, "/bin/busybox ln -s /state/private /workspaces/alpha/private")
    execute(parent, "cat /workspaces/alpha/private", success=False)
    report["checks"].append(
        "reader root cannot write or follow foreign and private paths"
    )
    execute(
        child,
        "/bin/busybox dd if=/dev/zero of=/workspaces/alpha/large bs=4096 count=256",
        success=False,
    )
    execute(
        child,
        "for n in $(/bin/busybox seq 1 32); do touch /workspaces/alpha/i-$n || exit 1; done",
        success=False,
    )
    usage = rpc(storage, {"kind": "inspect", "workspace": workspace})
    report["quota_usage"] = usage
    assert usage["bytes"] <= 65536 and usage["inodes"] <= 16, usage
    delayed = grant(storage, foreign, child)
    rpc(storage, {"kind": "revoke", "grant": delayed})
    assert (
        rpc(storage, {"kind": "grant", "grant": delayed})["grant"]["state"] == "revoked"
    )
    rpc(storage, {**create, "kind": "delete"}, error=True)
    report["checks"].append(
        "byte and inode exhaustion preserve control metadata and unknown revocation tombstones"
    )
    rpc(storage, {"kind": "revoke", "grant": writer}, lose_response=True)
    assert (
        rpc(storage, {"kind": "revoke", "grant": writer})["grant"]["state"] == "revoked"
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        status = child.request({"kind": "exec_status", "exec_id": "mount-2400"})
        if status["state"]["kind"] == "exited":
            break
        time.sleep(0.05)
    else:
        raise TimeoutError("revoked client transport remained open")
    execute(child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result")
    replacement = grant(storage, workspace, child)
    rpc(storage, {"kind": "grant", "grant": replacement})
    mount(child, storage, 2402, replacement, routes, target="/workspaces/replacement")
    execute(
        child,
        "/bin/busybox rm /workspaces/replacement/large /workspaces/replacement/i-* /workspaces/replacement/foreign /workspaces/replacement/private",
    )
    execute(
        child, "/bin/workspace-probe publish /workspaces/replacement/result retained"
    )
    assert execute(parent, "cat /workspaces/alpha/result") == "retained"
    execute(child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result")
    report["checks"].append(
        "confirmed writer revocation precedes replacement while old client stays mounted and fenced"
    )
    service_pid = execute(storage, "/bin/busybox pidof capsid-workspace").strip()
    assert service_pid.isdecimal(), service_pid
    execute(storage, f"/bin/busybox kill -KILL {service_pid}")
    storage.wait(
        {"kind": "exec_status", "exec_id": "service-1"},
        lambda r: r.get("state", {}).get("kind") == "exited",
    )
    start_service(storage, 2)
    for old in (reader, replacement):
        assert (
            rpc(storage, {"kind": "grant_status", "grant": old["id"]})["grant"]["state"]
            == "revoked"
        )
        assert (
            rpc(storage, {"kind": "grant", "grant": old})["grant"]["state"] == "revoked"
        )
    for client, port, target in (
        (parent, 2401, "/workspaces/alpha"),
        (child, 2402, "/workspaces/replacement"),
    ):
        client.wait(
            {"kind": "exec_status", "exec_id": f"mount-{port}"},
            lambda r: r.get("state", {}).get("kind") == "exited",
        )
        execute(client, f"/bin/workspace-probe assert-disconnected {target}/result")
    report["checks"].append(
        "service crash recovers files and permanently revokes previous serving grants"
    )
    return workspace, create


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--size-mib", type=int, choices=(128, 1024), default=1024)
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error("requires explicit --diagnostic-unjailed")
    if reason := prerequisites(True):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    args.report_dir.mkdir(parents=True, exist_ok=False)
    work = Path(
        scratch.mkdtemp(prefix="capsid-workspace-service-", default_dir="/var/tmp")
    )
    guests, routes = [], []
    storage = None
    observer = Observer(guests, work)
    sources = [
        Path("Cargo.lock"),
        Path("capsid-workspace/Cargo.toml"),
        Path("capsid-protocol/src/lib.rs"),
        Path("capsid-protocol/src/ports.rs"),
        Path("capsid-protocol/src/workspace.rs"),
        Path("scripts/test_guest.py"),
        Path("scripts/test_workspace_backend.py"),
        Path("scripts/build_workspace_fixture.py"),
        *Path("capsid-workspace/src").rglob("*.rs"),
    ]
    report = {
        "result": "failed",
        "scope": "guest storage service; three local diagnostic VMs; fixture routes, no worker integration",
        "driver_sha256": digest(Path(__file__)),
        "prepared_sha256": digest(args.prepared),
        "inputs": json.loads((args.prepared.parent / "inputs.json").read_text()),
        "source_sha256": {str(path): digest(path) for path in sorted(sources)},
        "vm_limit": 3,
        "storage_size_mib": args.size_mib,
        "configured_guest_memory_mib": 1280,
        "checks": [],
        "cleanup": [],
    }
    try:
        disk = work / "workspaces.ext4"
        make_disk(disk, size_mib=args.size_mib)
        # Trusted empty disk only. No host filesystem tools may touch it after boot.
        subprocess.run(
            ["tune2fs", "-O", "quota", "-Q", "usrquota", "-m", "10", str(disk)],
            check=True,
            capture_output=True,
            timeout=30,
        )
        storage = storage_guest(work, args.prepared, disk, guests)
        parent = Guest(
            work, args.prepared, True, guests, memory_mib=512, attempt_id=identity()
        )
        child = Guest(work, args.prepared, True, guests, attempt_id=identity())
        launch(parent, "parent")
        launch(child, "child")
        workspace, create = checks(storage, parent, child, routes, report)
        stop_guest(storage)
        storage = storage_guest(work, args.prepared, disk, guests)
        assert rpc(storage, create)["state"] == "ready"
        recovered = grant(storage, workspace, parent, "read_only")
        rpc(storage, {"kind": "grant", "grant": recovered})
        mount(parent, storage, 2403, recovered, routes, target="/workspaces/recovered")
        assert execute(parent, "cat /workspaces/recovered/result") == "retained"
        rpc(storage, {"kind": "revoke", "grant": recovered})
        rpc(storage, {**create, "kind": "delete"}, lose_response=True)
        assert rpc(storage, {**create, "kind": "delete"})["state"] == "removed"
        assert rpc(storage, create)["state"] == "removed"
        report["checks"].append(
            "storage VM restart retains files; explicit deletion and create replay never resurrect removed identity"
        )
        report["resources"] = [
            resources(g.process.pid) for g in guests if g.process.poll() is None
        ]
        report["disk_free_bytes"] = shutil.disk_usage(work).free
        assert report["disk_free_bytes"] >= 20 * 1024**3
        for guest in guests:
            if guest.process.poll() is None:
                stop_guest(guest)
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = repr(error)
        if storage is not None and storage.process.poll() is None:
            try:
                execute(storage, "/bin/busybox killall -TERM capsid-workspace")
                diagnostics = []
                for number in (1, 2):
                    result = storage.request(
                        {"kind": "exec_status", "exec_id": f"service-{number}"}
                    )
                    if result.get("state", {}).get("kind") != "running":
                        diagnostics.append(result)
                report["service_diagnostics"] = diagnostics
            except Exception as diagnostic_error:
                report["diagnostic_error"] = repr(diagnostic_error)
        raise
    finally:
        for route in routes:
            try:
                route.close()
            except Exception as error:
                report["cleanup"].append({"route_error": repr(error)})
                report["result"] = "failed"
        for guest in guests:
            forced = guest.process is not None and guest.process.poll() is None
            try:
                if forced:
                    stop_guest(guest)
                    forced = False
                guest.close()
                shutil.copyfile(guest.log_path, args.report_dir / guest.log_path.name)
                report["cleanup"].append(
                    {"identity": guest.identity, "forced": forced, "stopped": True}
                )
            except Exception as error:
                report["cleanup"].append(
                    {"identity": guest.identity, "forced": forced, "error": repr(error)}
                )
                report["result"] = "failed"
                try:
                    guest.close()
                except Exception as close_error:
                    report["cleanup"].append({"close_error": repr(close_error)})
        if any(item.get("forced") for item in report["cleanup"]):
            report["result"] = "failed"
        report["observer"] = observer.close()
        report["live_processes"] = [
            g.identity for g in guests if g.identity and process(g.identity)
        ]
        if report["observer"]["errors"] or report["live_processes"]:
            report["result"] = "failed"
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if all(g.confirmed_stopped for g in guests):
            shutil.rmtree(work)
    print(json.dumps(report, indent=2))
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
