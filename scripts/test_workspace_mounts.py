#!/usr/bin/env python3
"""Check init-owned dynamic mounts in three VMs; data routes are fixed fixtures."""

import argparse
import base64
import json
import select
import shutil
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import scratch
from acceptance_process import process
from guest_images import digest, make_disk
from smoke import prerequisites
from test_guest import Guest, launch
from test_workspace_backend import execute
from test_workspace_service import (
    DATA_PORT,
    VERSION,
    Observer,
    connect,
    constant,
    grant,
    identity,
    receive,
    rpc,
    send,
    stop_guest,
    storage_guest,
)

REPO = Path(__file__).resolve().parent.parent


class ClientRoute:
    """One fixture destination per owned client, with explicit grant admission."""

    def __init__(self, client, storage):
        self.client, self.storage = client, storage
        self.allowed = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.errors = []
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(
            str(client.root / f"vsock.sock_{constant('ports.rs', 'WORKSPACE_CLIENT')}")
        )
        self.listener.listen(4)
        self.listener.settimeout(0.1)
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def admit(self, value):
        with self.lock:
            self.allowed[value["id"]] = value

    def run(self):
        try:
            while not self.stop.is_set():
                try:
                    client, _ = self.listener.accept()
                except TimeoutError:
                    continue
                with client:
                    client.settimeout(2)
                    request = receive(client)
                    with self.lock:
                        value = self.allowed.get(request.get("grant"))
                    assert value is not None, request
                    assert request == {
                        "version": VERSION,
                        "grant": value["id"],
                        "attachment": value["attachment"],
                    }, request
                    assert value["attempt"] == self.client.id
                    with connect(self.storage, DATA_PORT) as server:
                        send(
                            server,
                            {
                                "version": VERSION,
                                "storage_attempt": self.storage.id,
                                "grant": value["id"],
                                "attempt": self.client.id,
                            },
                        )
                        response = receive(server)
                        send(client, response)
                        if response["kind"] != "connected":
                            continue
                        while not self.stop.is_set():
                            ready, _, _ = select.select([client, server], [], [], 0.1)
                            closed = False
                            for source in ready:
                                data = source.recv(65536)
                                if not data:
                                    closed = True
                                    break
                                (server if source is client else client).sendall(data)
                            if closed:
                                break
        except BaseException as error:
            self.errors.append(repr(error))

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        self.listener.close()
        assert not self.thread.is_alive(), "fixture data route did not stop"
        assert not self.errors, self.errors


def mount_binding(value, target="/workspaces/alpha"):
    return {
        "attachment": value["attachment"],
        "grant": value["id"],
        "generation": value["generation"],
        "access": value["access"],
        "target": target,
        "user": "1000:1000",
    }


def mounted(guest, binding):
    action = {"kind": "workspace_mount", "binding": binding}
    guest.request(action, lose_response=True)
    result = guest.request(action)
    assert result["kind"] == "workspace_mount", result
    return wait_mount(guest, binding["grant"], "mounted")


def wait_mount(guest, grant_id, state):
    return guest.wait(
        {"kind": "workspace_mount_status", "grant": grant_id},
        lambda result: result.get("status", {}).get("state") == state,
    )


def unmount(guest, binding, *, force=False):
    result = guest.request(
        {"kind": "workspace_unmount", "grant": binding["grant"], "force": force}
    )
    assert result["kind"] == "workspace_mount", result
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error("requires explicit --diagnostic-unjailed")
    if reason := prerequisites(True):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False)
    work = Path(
        scratch.mkdtemp(prefix="capsid-workspace-mounts-", default_dir="/var/tmp")
    )
    guests, routes = [], []
    observer = Observer(guests, work)
    report = {
        "result": "failed",
        "scope": "init-owned mount lifecycle; three real diagnostic VMs; fixture data routing, no controller mount integration",
        "prepared_sha256": digest(args.prepared),
        "driver_sha256": digest(Path(__file__)),
        "inputs": json.loads((args.prepared.parent / "inputs.json").read_text()),
        "source_sha256": {
            str(path.relative_to(REPO)): digest(path)
            for path in sorted(
                [
                    *(REPO / "capsid-agent/src").rglob("*.rs"),
                    REPO / "capsid-agent/Cargo.toml",
                    REPO / "capsid-protocol/src/lib.rs",
                    REPO / "capsid-protocol/src/workspace.rs",
                    REPO / "Cargo.lock",
                    REPO / "scripts/build_workspace_fixture.py",
                ]
            )
        },
        "vm_limit": 3,
        "configured_guest_memory_mib": 1024,
        "checks": [],
        "cleanup_errors": [],
    }

    def checked(message):
        report["checks"].append(message)
        print(f"PASS: {message}", flush=True)

    try:
        disk = work / "workspaces.ext4"
        make_disk(disk, size_mib=128)
        subprocess.run(
            ["tune2fs", "-O", "quota", "-Q", "usrquota", "-m", "10", str(disk)],
            check=True,
            capture_output=True,
            timeout=30,
        )
        storage = storage_guest(work, args.prepared, disk, guests)
        parent = Guest(work, args.prepared, True, guests, attempt_id=identity())
        child = Guest(work, args.prepared, True, guests, attempt_id=identity())
        for client, name in [(parent, "parent"), (child, "child")]:
            launch(client, name)
            capability = client.request({"kind": "capabilities"})
            assert capability == {"kind": "capabilities", "workspace_mounts": True}, (
                capability
            )
            execute(client, "test ! -e /bin/sshfs && test ! -e /nix/store")
            execute(client, "mkdir /workspaces/local", success=False)
            routes.append(ClientRoute(client, storage))
        workspace = identity()
        create = {
            "kind": "create",
            "workspace": workspace,
            "uid": 1_000_000,
            "quota": {"bytes": 4 * 1024**2, "inodes": 1024},
        }
        assert rpc(storage, create)["state"] == "ready"
        writer, reader = (
            grant(storage, workspace, child),
            grant(storage, workspace, parent, "read_only"),
        )
        for route, value in zip(routes, [reader, writer], strict=True):
            rpc(storage, {"kind": "grant", "grant": value})
            route.admit(value)
        writer_mount, reader_mount = mount_binding(writer), mount_binding(reader)
        initial_fds = int(
            execute(child, "/bin/busybox ls /proc/1/fd | /bin/busybox wc -l").strip()
        )
        mounted(child, writer_mount)
        mounted(parent, reader_mount)
        execute(child, "/bin/workspace-probe publish /workspaces/alpha/result first")
        assert execute(parent, "cat /workspaces/alpha/result") == "first"
        result = parent.request(
            {
                "kind": "exec",
                "argv": ["/bin/busybox", "cat", "/workspaces/alpha/result"],
                "overrides": {"user": "1000:1000"},
            },
            "read-as-app-user",
        )
        assert result["kind"] == "exec", result
        result = parent.wait(
            {"kind": "exec_status", "exec_id": "read-as-app-user"},
            lambda value: value.get("state", {}).get("kind") == "exited",
        )
        assert result["state"]["outcome"] == {"kind": "code", "value": 0}, result
        assert base64.b64decode(result["state"]["stdout"]) == b"first", result
        execute(parent, "echo forbidden > /workspaces/alpha/denied", success=False)
        checked(
            "init-owned dynamic mounts publish live data without application client tooling"
        )
        assert (
            child.request(
                {
                    "kind": "workspace_mount",
                    "binding": {**writer_mount, "target": "/workspaces/other"},
                }
            )["kind"]
            == "error"
        )
        for target in [
            "/workspaces/alpha/hidden",
            "/workspaces/a/../b",
            "/workspaces/.capsid/hidden",
        ]:
            bad = {
                **writer_mount,
                "grant": identity(),
                "attachment": identity(),
                "target": target,
            }
            assert (
                child.request({"kind": "workspace_mount", "binding": bad})["kind"]
                == "error"
            )
        checked(
            "conflicting replay, overlapping targets, traversal, and reserved paths are rejected"
        )
        hold = parent.request(
            {
                "kind": "exec",
                "argv": [
                    "/bin/sh",
                    "-c",
                    "cd /workspaces/alpha; echo $$ > /state/workspace-hold; exec /bin/busybox sleep 1000",
                ],
            },
            "hold-workspace",
        )
        assert hold["kind"] == "exec"
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if execute(parent, "test -s /state/workspace-hold; echo $?").strip() == "0":
                break
            time.sleep(0.05)
        else:
            raise TimeoutError("workspace hold process did not start")
        unmount(parent, reader_mount)
        wait_mount(parent, reader["id"], "busy")
        execute(parent, '/bin/busybox kill -KILL "$(cat /state/workspace-hold)"')
        unmount(parent, reader_mount)
        wait_mount(parent, reader["id"], "detached")
        replay = parent.request({"kind": "workspace_mount", "binding": reader_mount})
        assert replay["status"]["state"] == "detached", replay
        execute(parent, "echo forbidden > /workspaces/alpha/local", success=False)
        checked(
            "busy detach preserves ownership; completed cleanup is terminal and exposes a read-only directory"
        )
        rpc(storage, {"kind": "revoke", "grant": writer})
        wait_mount(child, writer["id"], "failed")
        execute(
            child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result"
        )
        unmount(child, writer_mount, force=True)
        wait_mount(child, writer["id"], "detached")
        execute(child, "echo forbidden > /workspaces/alpha/local", success=False)
        checked(
            "revocation leaves failed FUSE I/O until explicit cleanup and reaps owned clients"
        )
        rpc(storage, {"kind": "revoke", "grant": reader})
        replacement = {**writer, "id": identity(), "generation": 2}
        rpc(storage, {"kind": "grant", "grant": replacement})
        routes[1].admit(replacement)
        mounted(child, mount_binding(replacement))
        assert execute(child, "cat /workspaces/alpha/result") == "first"
        unmount(child, mount_binding(replacement))
        wait_mount(child, replacement["id"], "detached")
        checked("fresh grants reuse cleaned targets and preserve stored files")
        for generation in range(3, 8):
            rpc(storage, {"kind": "revoke", "grant": replacement})
            replacement = {**writer, "id": identity(), "generation": generation}
            rpc(storage, {"kind": "grant", "grant": replacement})
            routes[1].admit(replacement)
            mounted(child, mount_binding(replacement))
            assert execute(child, "cat /workspaces/alpha/result") == "first"
            unmount(child, mount_binding(replacement))
            wait_mount(child, replacement["id"], "detached")
        final_fds = int(
            execute(child, "/bin/busybox ls /proc/1/fd | /bin/busybox wc -l").strip()
        )
        report["agent_descriptors"] = {
            "before_mounts": initial_fds,
            "after_cleanup": final_fds,
        }
        assert final_fds <= initial_fds + 2, report["agent_descriptors"]
        stale = {**mount_binding(writer), "grant": identity()}
        assert (
            child.request({"kind": "workspace_mount", "binding": stale})["kind"]
            == "error"
        )
        checked(
            "repeated target reuse releases pinned descriptors and rejects stale generations"
        )
        for guest in guests:
            stop_guest(guest)
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = repr(error)
    finally:
        for route in routes:
            try:
                route.close()
            except BaseException as error:
                report["cleanup_errors"].append(repr(error))
        for guest in guests:
            try:
                if guest.process is not None and guest.process.poll() is None:
                    stop_guest(guest)
                guest.close()
            except BaseException as error:
                report["cleanup_errors"].append(repr(error))
                try:
                    guest.close()
                except BaseException as close_error:
                    report["cleanup_errors"].append(repr(close_error))
            if guest.log_path.exists():
                shutil.copyfile(guest.log_path, args.report_dir / guest.log_path.name)
        report["observer"] = observer.close()
        report["process_identities"] = [g.identity for g in guests]
        report["live_processes"] = [
            g.identity for g in guests if g.identity and process(g.identity)
        ]
        if (
            report["cleanup_errors"]
            or report["observer"]["errors"]
            or report["live_processes"]
        ):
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
