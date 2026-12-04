#!/usr/bin/env python3
"""Probe live SSHFS sharing and server-side grants with three real microVMs."""

import argparse
import base64
import json
import select
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import scratch
from acceptance_process import resources
from guest_images import digest, make_disk
from smoke import prerequisites
from test_guest import Guest, exact, finish, launch


class Bridge:
    """One fixed guest-to-storage route, with no client-selected destination."""

    def __init__(self, client, storage, port):
        self.stop = threading.Event()
        self.error = None
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(client.root / f"vsock.sock_{port}"))
        self.listener.listen(1)
        self.listener.settimeout(0.1)
        self.storage = storage
        self.port = port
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
            with client, socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                client.settimeout(3)
                server.settimeout(3)
                server.connect(str(self.storage.root / "vsock.sock"))
                server.sendall(f"CONNECT {self.port}\n".encode())
                reply = bytearray()
                while not reply.endswith(b"\n") and len(reply) < 64:
                    reply.extend(exact(server, 1))
                assert reply.startswith(b"OK "), reply
                while not self.stop.is_set():
                    ready, _, _ = select.select([client, server], [], [], 0.1)
                    for source in ready:
                        data = source.recv(65536)
                        if not data:
                            return
                        (server if source is client else client).sendall(data)
        except BaseException as error:
            self.error = str(error)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        self.listener.close()
        assert not self.thread.is_alive(), "workspace route did not stop"
        assert self.error is None, self.error


def execute(guest, command, *, success=True):
    result = guest.execute(["/bin/sh", "-c", command])
    assert not result["truncated"], "probe output exceeded its observation bound"
    passed = result["outcome"] == {"kind": "code", "value": 0}
    assert passed == success, {
        "command": command,
        "outcome": result["outcome"],
        "stdout": base64.b64decode(result["stdout"]).decode(errors="replace"),
        "stderr": base64.b64decode(result["stderr"]).decode(errors="replace"),
    }
    return base64.b64decode(result["stdout"]).decode()


def serve(storage, port, mode):
    result = storage.request(
        {
            "kind": "exec",
            "argv": [
                "/bin/workspace-probe",
                "/state/storage/alpha",
                str(port),
                mode,
            ],
        },
        f"server-{port}",
    )
    assert result["kind"] == "exec", result
    assert result["state"]["kind"] == "running", result
    return int(
        execute(
            storage,
            f"while ! test -f /state/workspace-server-{port}.pid; do sleep 0.01; done; "
            f"cat /state/workspace-server-{port}.pid",
        )
    )


def attach(client, port, *, target="/workspaces/alpha", remote="/data", options=""):
    quoted = shlex.quote(target)
    execute(
        client,
        f"mkdir -p {quoted}; /bin/busybox mount -t tmpfs "
        f"-o ro,nodev,nosuid,size=4k workspace-unavailable {quoted}",
    )
    result = client.request(
        {
            "kind": "exec",
            "argv": [
                "/bin/workspace-probe",
                "mount",
                str(port),
                target,
                remote,
                options,
            ],
        },
        f"mount-{port}",
    )
    assert result["kind"] == "exec", result
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        mounted = execute(client, "cat /proc/mounts")
        if f" {target} fuse.sshfs " in mounted:
            marker = "/data/.workspace" if remote == "/" else "/.workspace"
            if execute(client, f"cat {shlex.quote(target + marker)}") == "alpha\n":
                return
        status = client.request({"kind": "exec_status", "exec_id": f"mount-{port}"})
        assert status["state"]["kind"] != "exited", status
        time.sleep(0.1)
    raise TimeoutError("SSHFS mount did not appear")


def sshfs_probe(storage, parent, child, bridges, report):
    writer_pid = serve(storage, 2300, "writer")
    serve(storage, 2301, "reader")
    for guest, port in ((child, 2300), (parent, 2301)):
        bridges.append(Bridge(guest, storage, port))
        attach(guest, port)
    report["checks"].append("dynamic mounts after application launch")
    started = time.monotonic()
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result first")
    report["sessions"] = {
        "writer": child.request({"kind": "exec_status", "exec_id": "mount-2300"}),
        "reader": parent.request({"kind": "exec_status", "exec_id": "mount-2301"}),
        "writer_server": storage.request(
            {"kind": "exec_status", "exec_id": "server-2300"}
        ),
        "reader_server": storage.request(
            {"kind": "exec_status", "exec_id": "server-2301"}
        ),
    }
    report["publication_probe"] = {
        "storage": execute(storage, "/bin/busybox find /state/storage/alpha -type f"),
        "writer": execute(child, "/bin/busybox ls -la /workspaces/alpha"),
        "reader": execute(parent, "/bin/busybox ls -la /workspaces/alpha"),
    }
    assert execute(parent, "cat /workspaces/alpha/result") == "first"
    report["visibility_ms"] = (time.monotonic() - started) * 1000
    report["checks"].append(
        "writer fsync and atomic publication visible after reader reopen"
    )
    execute(parent, "echo forbidden > /workspaces/alpha/forbidden", success=False)
    assert execute(child, "test ! -e /workspaces/alpha/forbidden") == ""
    report["checks"].append(
        "server read-only grant rejects guest root on a writable client mount"
    )
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result second")
    assert execute(parent, "cat /workspaces/alpha/result") == "second"
    report["checks"].append("atomic replacement visible to live reader")
    if report["workspace_quotas"]:
        execute(storage, "/bin/workspace-probe quota /dev/vdd 65536 16")
        execute(
            child,
            "/bin/busybox dd if=/dev/zero of=/workspaces/alpha/quota-large bs=4096 count=256",
            success=False,
        )
        byte_usage, inode_usage = map(
            int, execute(storage, "/bin/workspace-probe quota-status /dev/vdd").split()
        )
        assert 0 < byte_usage <= 65536, (byte_usage, inode_usage)
        execute(storage, "echo receipt > /state/storage/control-receipt")
        assert execute(parent, "cat /workspaces/alpha/result") == "second"
        execute(child, "/bin/busybox rm /workspaces/alpha/quota-large")
        execute(
            child,
            "set -e; for i in $(/bin/busybox seq 1 40); do touch /workspaces/alpha/quota-$i; done",
            success=False,
        )
        byte_usage, inode_usage = map(
            int, execute(storage, "/bin/workspace-probe quota-status /dev/vdd").split()
        )
        assert inode_usage == 16, (byte_usage, inode_usage)
        execute(child, "/bin/busybox rm /workspaces/alpha/quota-*")
        report["quota_usage_after_inode_limit"] = {
            "bytes": byte_usage,
            "inodes": inode_usage,
        }
        report["checks"].append(
            "storage kernel enforces byte and inode quotas while control metadata stays writable"
        )
    report["service_memory"] = execute(
        storage,
        "for pid in $(/bin/busybox pidof sftp-server); do "
        "/bin/busybox awk '/^(Name|VmRSS|VmHWM|Threads):/ {print}' /proc/$pid/status; done",
    )
    serve(storage, 2302, "reader")
    bridges.append(Bridge(parent, storage, 2302))
    attach(
        parent,
        2302,
        target="/workspaces/scope",
        remote="/",
        options=",follow_symlinks,no_contain_symlinks",
    )
    execute(child, "/bin/busybox ln -s /state/private /workspaces/alpha/escape")
    for path in ("state/private", "beta/secret", "data/escape"):
        execute(parent, f"cat /workspaces/scope/{path}", success=False)
    execute(
        parent,
        "mkdir -p /workspaces/claim; /bin/sshfs unused:/data /workspaces/claim "
        "-f -o vsock=2:2300",
        success=False,
    )
    report["checks"].append(
        "guest root cannot escape server scope, follow a private-file symlink, or reach the writer route"
    )
    execute(storage, f"/bin/busybox kill -TERM {writer_pid}")
    storage.wait(
        {"kind": "exec_status", "exec_id": "server-2300"},
        lambda r: r.get("state", {}).get("kind") == "exited",
    )
    execute(child, "echo stale > /workspaces/alpha/stale", success=False)
    report["disconnected_io"] = execute(
        child, "/bin/workspace-probe assert-disconnected /workspaces/alpha/result"
    )
    assert execute(parent, "test ! -e /workspaces/alpha/stale") == ""
    bridges.pop(0).close()
    report["checks"].append("confirmed server termination fences mounted writer")
    serve(storage, 2303, "writer")
    bridges.append(Bridge(parent, storage, 2303))
    attach(parent, 2303, target="/workspaces/replacement")
    execute(parent, "/bin/workspace-probe publish /workspaces/replacement/result third")
    assert execute(parent, "cat /workspaces/alpha/result") == "third"
    execute(child, "echo stale > /workspaces/alpha/stale", success=False)
    execute(
        child,
        "mkdir -p /workspaces/claim; /bin/sshfs unused:/data /workspaces/claim "
        "-f -o vsock=2:2303",
        success=False,
    )
    report["checks"].append("replacement writer succeeds while old guest stays fenced")
    report["vmm_resources"] = [
        resources(g.process.pid) for g in (storage, parent, child)
    ]
    for guest, targets in (
        (child, ("alpha",)),
        (parent, ("alpha", "scope", "replacement")),
    ):
        for target in targets:
            execute(
                guest,
                f"while /bin/busybox umount /workspaces/{target}; do :; done",
            )
    for bridge in bridges:
        bridge.close()
    bridges.clear()
    report["checks"].append("detach after writer revocation")


def background(guest, argv, name):
    result = guest.request({"kind": "exec", "argv": argv}, name)
    assert result["kind"] == "exec", result
    assert result["state"]["kind"] == "running", result


def nfs_probe(storage, parent, child, bridges, report):
    config = """
NFS_CORE_PARAM {
    Protocols = 4;
    NFS_Port = 2049;
    Enable_NLM = false;
    Enable_RQUOTA = false;
}
NFSv4 { Minor_Versions = 1; Graceless = true; }
EXPORT {
    Export_Id = 1;
    Path = /state/storage/alpha/data;
    Pseudo = /alpha;
    Access_Type = None;
    Squash = All_Squash;
    Anonymous_uid = 65534;
    Anonymous_gid = 65534;
    Protocols = 4;
    Transports = TCP;
    SecType = sys;
    FSAL { Name = VFS; }
    CLIENT { Clients = 127.0.0.2/32; Access_Type = RW; }
    CLIENT { Clients = 127.0.0.3/32; Access_Type = RO; }
}
"""
    execute(
        storage,
        "mkdir -p /var/run/ganesha /var/lib/nfs/ganesha /var/log; "
        "/bin/busybox ln -s /proc/mounts /etc/mtab; "
        f"printf %s {shlex.quote(config)} > /state/ganesha.conf",
    )
    background(
        storage,
        [
            "/bin/ganesha.nfsd",
            "-F",
            "-f",
            "/state/ganesha.conf",
            "-L",
            "/state/ganesha.log",
            "-p",
            "/state/ganesha.pid",
        ],
        "nfs-server",
    )
    for guest, port, source in (
        (child, 2300, "127.0.0.2"),
        (parent, 2301, "127.0.0.3"),
    ):
        background(
            storage,
            [
                "/bin/socat",
                f"VSOCK-LISTEN:{port},fork",
                f"TCP:127.0.0.1:2049,bind={source}",
            ],
            f"nfs-route-{port}",
        )
        bridges.append(Bridge(guest, storage, port))
        background(
            guest,
            [
                "/bin/socat",
                "TCP-LISTEN:2049,bind=127.0.0.1,reuseaddr,fork",
                f"VSOCK-CONNECT:2:{port}",
            ],
            "nfs-local-route",
        )
    time.sleep(1)
    report["nfs_startup_log"] = execute(
        storage, "/bin/busybox tail -c 3000 /state/ganesha.log"
    )
    for guest in (child, parent):
        execute(
            guest,
            "mkdir -p /workspaces/alpha; /bin/busybox mount -t nfs4 "
            "-o vers=4.1,proto=tcp,addr=127.0.0.1,clientaddr=127.0.0.1,port=2049,"
            "soft,timeo=10,retrans=1 127.0.0.1:/alpha /workspaces/alpha",
        )
        assert execute(guest, "cat /workspaces/alpha/.workspace") == "alpha\n"
        mounts = execute(guest, "cat /proc/mounts")
        entry = next(
            line for line in mounts.splitlines() if " /workspaces/alpha nfs4 " in line
        )
        assert "vers=4.1," in entry, entry
        report.setdefault("nfs_mounts", []).append(entry)
    report["checks"].append("NFSv4.1 dynamic mounts through fixed vsock routes")
    execute(child, "/bin/workspace-probe publish /workspaces/alpha/result nfs")
    assert execute(parent, "cat /workspaces/alpha/result") == "nfs"
    execute(parent, "echo forbidden > /workspaces/alpha/forbidden", success=False)
    report["checks"].append("NFS publication and server read-only enforcement")
    report["service_memory"] = execute(
        storage,
        "for pid in $(/bin/busybox pidof ganesha.nfsd socat); do "
        "/bin/busybox awk '/^(Name|VmRSS|VmHWM|Threads):/ {print}' /proc/$pid/status; done",
    )
    for guest in (child, parent):
        execute(guest, "/bin/busybox umount /workspaces/alpha")
    for bridge in bridges:
        bridge.close()
    bridges.clear()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--backend", choices=("sshfs", "nfs"), default="sshfs")
    parser.add_argument("--workspace-quotas", action="store_true")
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error("this prototype requires explicit --diagnostic-unjailed")
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3, (
        "reserve three GiB of scratch space while keeping twenty GiB free"
    )
    args.report_dir.mkdir(parents=True, exist_ok=False)
    guests, bridges = [], []
    work = Path(
        scratch.mkdtemp(prefix="capsid-workspace-backend-", default_dir="/var/tmp")
    )
    report = {
        "result": "failed",
        "scope": "three real VMs on one kernel; diagnostic unjailed; fixed local vsock routes",
        "driver_sha256": digest(Path(__file__)),
        "prepared_sha256": digest(args.prepared),
        "backend": args.backend,
        "workspace_quotas": args.workspace_quotas,
        "configured_guest_memory_mib": 1280,
        "vm_count": 3,
        "checks": [],
        "cleanup": [],
    }
    try:
        disk = work / "workspaces.ext4"
        make_disk(disk, size_mib=1024)
        if args.workspace_quotas:
            # This disk is still a trusted, empty fixture. Never run host
            # filesystem tools on it after any guest has opened it.
            subprocess.run(
                ["tune2fs", "-O", "quota", "-Q", "usrquota", "-m", "10", str(disk)],
                check=True,
                capture_output=True,
                timeout=30,
            )
        storage = Guest(
            work,
            args.prepared,
            True,
            guests,
            extra_drives=[
                {
                    "drive_id": "workspaces",
                    "path_on_host": str(disk),
                    "is_root_device": False,
                    "is_read_only": False,
                }
            ],
            memory_mib=512,
        )
        parent = Guest(work, args.prepared, True, guests, memory_mib=512)
        child = Guest(work, args.prepared, True, guests)
        for index, guest in enumerate(guests):
            launch(guest, f"workspace-{index}")
        execute(
            storage,
            "set -e; B=/bin/busybox; mkdir -p /state/storage; "
            f"$B mount -t ext4 {'-o usrquota ' if args.workspace_quotas else ''}/dev/vdd /state/storage; "
            "mkdir -p /state/storage/alpha/bin /state/storage/alpha/etc "
            "/state/storage/alpha/data /state/storage/alpha/dev; "
            "$B mknod -m 666 /state/storage/alpha/dev/null c 1 3; "
            "$B cp /bin/sftp-server /state/storage/alpha/bin/; "
            "$B cp /etc/passwd /etc/group /state/storage/alpha/etc/; "
            "$B chown 65534:65534 /state/storage/alpha/data; "
            "echo alpha > /state/storage/alpha/data/.workspace; "
            "echo private-storage-file > /state/private; "
            "mkdir -p /state/storage/beta; echo foreign > /state/storage/beta/secret",
        )
        {"sshfs": sshfs_probe, "nfs": nfs_probe}[args.backend](
            storage, parent, child, bridges, report
        )
        report["final_vmm_resources"] = [resources(g.process.pid) for g in guests]
        report["disk_free_bytes"] = shutil.disk_usage(work).free
        assert report["disk_free_bytes"] >= 20 * 1024**3
        for guest in guests:
            guest.request({"kind": "stop", "grace_ms": 2000})
            finish(guest, {"kind": "code", "value": 0})
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = str(error)
        if args.backend == "nfs" and guests:
            report["nfs_failure_log"] = execute(
                guests[0], "/bin/busybox tail -c 4000 /state/ganesha.log"
            )
        if guests:
            report["kernel_diagnostics"] = execute(
                guests[0], "/bin/busybox dmesg | /bin/busybox tail -c 3000"
            )
            report["server_diagnostics"] = {
                str(port): guests[0].request(
                    {"kind": "exec_status", "exec_id": f"server-{port}"}
                )
                for port in (2300, 2301)
            }
        raise
    finally:
        for bridge in bridges:
            try:
                bridge.close()
            except Exception as error:
                report["cleanup"].append({"route_error": str(error)})
                report["result"] = "failed"
        for guest in guests:
            try:
                forced = guest.process is not None and guest.process.poll() is None
                if forced:
                    try:
                        guest.request({"kind": "stop", "grace_ms": 2000})
                        terminal = guest.wait(
                            {"kind": "status"},
                            lambda r: r.get("state", {}).get("kind") == "exited",
                            timeout=5,
                        )
                        finish(guest, terminal["state"]["outcome"])
                        forced = False
                    except Exception as error:
                        report["cleanup"].append({"graceful_stop_error": str(error)})
                guest.close()
                shutil.copyfile(guest.log_path, args.report_dir / guest.log_path.name)
                report["cleanup"].append(
                    {"identity": guest.identity, "forced": forced, "stopped": True}
                )
                if forced:
                    report["result"] = "failed"
            except Exception as error:
                report["cleanup"].append({"stopped": False, "error": str(error)})
                report["result"] = "failed"
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if all(guest.confirmed_stopped for guest in guests):
            shutil.rmtree(work)
    print(json.dumps(report, indent=2))
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
