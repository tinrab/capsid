"""One Firecracker guest driven over its vsock protocol, without the daemon."""

import json
import os
import shutil
import socket
import struct
import subprocess
import time
import uuid
from pathlib import Path

from acceptance_process import identity
from guest_images import (
    FIXTURE_PROCESS,
    PROTOCOL_VERSION,
    boot_argument,
    digest,
    make_disk,
)
from host_prerequisites import UnconfirmedTermination, jailed, stop_unit


class Guest:
    def __init__(
        self,
        work,
        manifest_path,
        registry,
        *,
        extra_drives=(),
        memory_mib=256,
        attempt_id=None,
    ):
        self.id = attempt_id or str(uuid.uuid4())
        self.unit = "capsid-guest-test-" + self.id + ".service"
        self.jailed = jailed()
        self.confirmed_stopped = False
        self.process = None
        self.identity = None
        self.work = work
        firecracker = Path(shutil.which("firecracker")).resolve()
        self.root = (
            work / "jails" / firecracker.name / self.id / "root"
            if self.jailed
            else work / self.id
        )
        self.root.mkdir(parents=True)
        manifest = json.loads(manifest_path.read_text())
        for key, name in (
            ("kernel", "vmlinux"),
            ("runtime", "runtime.ext4"),
            ("application", "application.ext4"),
        ):
            source = manifest_path.parent / manifest[key]["path"]
            assert f"sha256:{digest(source)}" == manifest[key]["digest"], (
                f"{key} checksum mismatch"
            )
            shutil.copyfile(source, self.root / name)
            (self.root / name).chmod(0o444)
        make_disk(self.root / "private.ext4", size_mib=64)
        if self.jailed:
            os.chown(self.root / "private.ext4", 65534, 65534)
        path = (
            (lambda name: "/" + name)
            if self.jailed
            else (lambda name: str(self.root / name))
        )
        config = {
            "boot-source": {
                "kernel_image_path": path("vmlinux"),
                "boot_args": "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init "
                + boot_argument(self.id),
            },
            "machine-config": {"vcpu_count": 1, "mem_size_mib": memory_mib},
            "drives": [
                {
                    "drive_id": "runtime",
                    "path_on_host": path("runtime.ext4"),
                    "is_root_device": True,
                    "is_read_only": True,
                },
                {
                    "drive_id": "application",
                    "path_on_host": path("application.ext4"),
                    "is_root_device": False,
                    "is_read_only": True,
                },
                {
                    "drive_id": "private",
                    "path_on_host": path("private.ext4"),
                    "is_root_device": False,
                    "is_read_only": False,
                    "cache_type": "Writeback",
                },
            ],
            "vsock": {"guest_cid": 3, "uds_path": path("vsock.sock")},
        }
        for drive in extra_drives:
            source = Path(drive["path_on_host"])
            if self.jailed:
                # The same file, so that what one guest writes outlives it.
                os.link(source, self.root / source.name)
                os.chown(source, 65534, 65534)
                drive = {**drive, "path_on_host": path(source.name)}
            config["drives"].append(drive)
        (self.root / "config.json").write_text(json.dumps(config))
        self.before = {
            name: digest(self.root / name)
            for name in ("runtime.ext4", "application.ext4")
        }
        if self.jailed:
            command = [
                "systemd-run",
                "--quiet",
                "--wait",
                "--pipe",
                "--collect",
                "--service-type=exec",
                f"--unit={self.unit}",
                "--property=MemoryMax=768M",
                "--property=CPUQuota=100%",
                "--property=TasksMax=64",
                "--property=RuntimeMaxSec=120",
                str(Path(shutil.which("jailer")).resolve()),
                "--id",
                self.id,
                "--exec-file",
                str(firecracker),
                "--uid",
                "65534",
                "--gid",
                "65534",
                "--cgroup-version",
                "2",
                "--parent-cgroup",
                f"system.slice/{self.unit}",
                "--chroot-base-dir",
                str(work / "jails"),
                "--",
                "--api-sock",
                "/api.sock",
                "--config-file",
                "/config.json",
            ]
        else:
            command = [
                str(firecracker),
                "--api-sock",
                str(self.root / "api.sock"),
                "--config-file",
                str(self.root / "config.json"),
            ]
        self.log_path = work / f"{self.id}.log"
        registry.append(self)
        with self.log_path.open("wb") as log:
            self.process = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
            )
        self.identity = identity(self.process.pid)

    def listener(self, port):
        """A socket that takes what the guest connects to on the host's `port`."""
        path = self.root / f"vsock.sock_{port}"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(path))
        if self.jailed:
            # The jailer gives the VMM this user.
            os.chown(path, 65534, 65534)
        listener.listen(8)
        return listener

    def request(self, action, request_id=None, lose_response=False):
        request = {
            "version": PROTOCOL_VERSION,
            "attempt_id": self.id,
            "request_id": request_id or uuid.uuid4().hex,
            "action": action,
        }
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            stream.settimeout(3)
            stream.connect(str(self.root / "vsock.sock"))
            stream.sendall(b"CONNECT 1024\n")
            reply = b""
            while not reply.endswith(b"\n"):
                byte = stream.recv(1)
                if not byte or len(reply) > 64:
                    raise ConnectionError("invalid Firecracker vsock acknowledgement")
                reply += byte
            assert reply.startswith(b"OK "), reply
            payload = json.dumps(request).encode()
            stream.sendall(struct.pack(">I", len(payload)) + payload)
            if lose_response:
                return None
            length = struct.unpack(">I", exact(stream, 4))[0]
            assert 0 < length <= 65536
            response = json.loads(exact(stream, length))
            assert (
                response["version"] == PROTOCOL_VERSION
                and response["attempt_id"] == self.id
            )
            return response["result"]

    def wait(self, action, predicate, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(
                    f"VM exited before expected response: {self.log_path.read_text()[-8192:]}"
                )
            try:
                last = self.request(action)
                if predicate(last):
                    return last
            except (OSError, ConnectionError):
                pass
            time.sleep(0.02)
        raise TimeoutError(
            f"guest timed out; last response {last}; log {self.log_path}"
        )

    def execute(self, argv, request_id=None):
        request_id = request_id or uuid.uuid4().hex
        response = self.request({"kind": "exec", "argv": argv}, request_id)
        assert response["kind"] == "exec", response
        result = self.wait(
            {"kind": "exec_status", "exec_id": request_id},
            lambda r: r.get("state", {}).get("kind") == "exited",
        )
        return result["state"]

    def close(self):
        try:
            if self.jailed:
                try:
                    stop_unit(self.unit)
                except Exception as error:
                    raise UnconfirmedTermination(str(error)) from error
        finally:
            if self.process is not None and self.process.poll() is None:
                self.process.kill()
                self.process.wait(timeout=10)
        self.confirmed_stopped = True
        for name, checksum in self.before.items():
            assert digest(self.root / name) == checksum, f"{name} was modified"


def exact(stream, length):
    chunks = bytearray()
    while len(chunks) < length:
        chunk = stream.recv(length - len(chunks))
        if not chunk:
            raise ConnectionError("truncated guest response")
        chunks.extend(chunk)
    return chunks


def launch(guest, marker, argv=None):
    ready = guest.wait(
        {"kind": "hello"}, lambda r: r.get("state", {}).get("kind") == "ready"
    )
    assert ready["state"]["kind"] == "ready"
    action = {
        "kind": "launch",
        "argv": argv or ["/app/hello", "long"],
        "env": {"CAPSID_INSTANCE_MARKER": marker},
        "settings": FIXTURE_PROCESS,
    }
    response = guest.request(action, "main")
    assert response["kind"] == "state", response
    return action


def finish(guest, expected):
    result = guest.wait(
        {"kind": "status"}, lambda r: r.get("state", {}).get("kind") == "exited"
    )
    assert result["state"]["outcome"] == expected, result
    assert guest.request({"kind": "ack_exit"})["kind"] == "accepted"
    assert guest.process.wait(timeout=10) == 0
