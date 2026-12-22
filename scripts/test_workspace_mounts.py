#!/usr/bin/env python3
"""Check init-owned dynamic mounts in three VMs; data routes are fixed fixtures."""

import base64
import contextlib
import select
import threading

from acceptance_arguments import WORKSPACE, suite_parser
from acceptance_process import wait_until
from acceptance_suite import suite
from guest_channel import connect, receive, send
from guest_images import digest
from guest_vm import Guest, launch, stop_guest
from workspace_guest import (
    DATA_PORT,
    VERSION,
    GuestStream,
    constant,
    execute,
    grant,
    identity,
    quota_disk,
    rpc,
    storage_guest,
)


class ClientRoute:
    """One fixture destination per owned client, with explicit grant admission."""

    def __init__(self, client, storage):
        self.client, self.storage = client, storage
        self.allowed = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.errors = []
        self.listener = client.listener(constant("ports.rs", "WORKSPACE_CLIENT"))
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
                with client as wire:
                    wire.settimeout(2)
                    client = GuestStream.accept(wire)
                    if client is None:
                        continue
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
                    with connect(self.storage.root, DATA_PORT) as server:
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
                        # A guest kills the client of a mount it cleans up.
                        with contextlib.suppress(ConnectionError):
                            self.carry(client, server)
        except BaseException as error:
            self.errors.append(repr(error))

    def carry(self, client, server):
        while not client.ended and not self.stop.is_set():
            ready, _, _ = select.select([client, server], [], [], 0.1)
            if client in ready:
                # It may only say what it has taken.
                client.frame()
            if client.buffer:
                server.sendall(client.recv(len(client.buffer)))
            if server in ready:
                data = server.recv(65536)
                if not data:
                    break
                client.sendall(data)
        client.end()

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
    args = suite_parser(__doc__, prepared=WORKSPACE).parse_args()
    with suite(args, free_disk_gib=23, prepared_sha256=digest(args.prepared)) as report:
        disk = quota_disk(report.root / "workspaces.ext4", size_mib=128)
        storage = storage_guest(report, args.prepared, disk)
        parent = Guest(report, args.prepared)
        child = Guest(report, args.prepared)
        routes = []
        for client, name in [(parent, "parent"), (child, "child")]:
            launch(client, name)
            capability = client.request({"kind": "capabilities"})
            assert capability == {"kind": "capabilities", "workspace_mounts": True}, (
                capability
            )
            execute(client, "test ! -e /bin/sshfs && test ! -e /nix/store")
            execute(client, "mkdir /workspaces/local", success=False)
            routes.append(ClientRoute(client, storage))
            report.defer(routes[-1].close)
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
        report.check(
            "a client sees another's files through mounts that need no tool in its image"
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
        report.check(
            "a changed replay and overlapping, climbing, and reserved targets are refused"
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
        wait_until(
            lambda: (
                execute(parent, "test -s /state/workspace-hold; echo $?").strip() == "0"
            ),
            5,
            description="workspace hold process start",
        )
        unmount(parent, reader_mount)
        wait_mount(parent, reader["id"], "busy")
        execute(parent, '/bin/busybox kill -KILL "$(cat /state/workspace-hold)"')
        unmount(parent, reader_mount)
        wait_mount(parent, reader["id"], "detached")
        replay = parent.request({"kind": "workspace_mount", "binding": reader_mount})
        assert replay["status"]["state"] == "detached", replay
        execute(parent, "echo forbidden > /workspaces/alpha/local", success=False)
        report.check(
            "a busy mount stays until its files are closed, and leaves a read-only directory"
        )
        rpc(storage, {"kind": "revoke", "grant": writer})
        wait_mount(child, writer["id"], "failed")
        execute(
            child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result"
        )
        unmount(child, writer_mount, force=True)
        wait_mount(child, writer["id"], "detached")
        execute(child, "echo forbidden > /workspaces/alpha/local", success=False)
        report.check("files of a revoked mount fail until it is detached by force")
        rpc(storage, {"kind": "revoke", "grant": reader})
        replacement = {**writer, "id": identity(), "generation": 2}
        rpc(storage, {"kind": "grant", "grant": replacement})
        routes[1].admit(replacement)
        mounted(child, mount_binding(replacement))
        assert execute(child, "cat /workspaces/alpha/result") == "first"
        unmount(child, mount_binding(replacement))
        wait_mount(child, replacement["id"], "detached")
        report.check("a new grant mounts the same files at the same target")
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
        report.check(
            "mounting again and again leaks no descriptor, and an old generation is refused"
        )
        for guest in (storage, parent, child):
            stop_guest(guest)
        report.succeed()


if __name__ == "__main__":
    main()
