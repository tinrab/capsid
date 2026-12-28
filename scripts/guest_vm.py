"""One Firecracker guest driven over its vsock protocol, without the daemon."""

import base64
import json
import os
import shutil
import socket
import subprocess
import uuid
from pathlib import Path

from acceptance_process import wait_until
from guest_channel import connect, receive, send
from guest_images import (
    FIXTURE_PROCESS,
    PROTOCOL_VERSION,
    boot_argument,
    digest,
    make_disk,
)
from host_prerequisites import jailed, stop_unit


class Guest:
    """A VM that ends, at the latest, with the suite whose `report` it is given."""

    def __init__(
        self,
        report,
        manifest_path,
        *,
        extra_drives=(),
        memory_mib=256,
    ):
        self.id = str(uuid.uuid4())
        self.unit = "capsid-guest-test-" + self.id + ".service"
        self.jailed = jailed()
        work = report.root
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
        self.log_path = report.directory / f"{self.id}.log"
        with self.log_path.open("wb") as log:
            self.process = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
            )
        report.defer(self.close)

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
        with connect(self.root, 1024) as stream:
            send(stream, request)
            if lose_response:
                return None
            response = receive(stream)
            assert (
                response["version"] == PROTOCOL_VERSION
                and response["attempt_id"] == self.id
            )
            return response["result"]

    def alive(self):
        if self.process.poll() is not None:
            raise RuntimeError(f"the VM exited; its log is {self.log_path}")

    def wait(self, action, predicate, timeout=10):
        def answer():
            response = self.request(action)
            return response if predicate(response) else None

        return wait_until(
            answer,
            timeout,
            0.02,
            description=f"the awaited answer to {action['kind']}",
            ignored=(OSError,),
            alive=self.alive,
        )

    def command(self, exec_id, offset=0):
        """What a command wrote from `offset`, with its `exit` once it has one."""
        response = self.request(
            {"kind": "exec_read", "exec_id": exec_id, "offset": offset}
        )
        assert response["kind"] == "exec", response
        return response["output"]

    def exited(self, exec_id, timeout=10):
        """Wait for a command; return its `exit` and what it wrote."""
        written = {"stdout": b"", "stderr": b""}
        offset = 0

        def read():
            nonlocal offset
            output = self.command(exec_id, offset)
            offset = output["next"]
            for stream in written:
                written[stream] += base64.b64decode(output.get(stream, ""))
            return output.get("exit")

        outcome = wait_until(
            read,
            timeout,
            0.02,
            description=f"the exit of {exec_id}",
            ignored=(OSError,),
            alive=self.alive,
        )
        return {"exit": outcome, **written}

    def execute(self, argv, request_id=None):
        request_id = request_id or uuid.uuid4().hex
        response = self.request({"kind": "exec", "argv": argv}, request_id)
        assert response["kind"] == "exec", response
        return self.exited(request_id)

    def close(self):
        try:
            if self.jailed:
                stop_unit(self.unit)
        finally:
            if self.process.poll() is None:
                self.process.kill()
                self.process.wait(timeout=10)
        for name, checksum in self.before.items():
            assert digest(self.root / name) == checksum, f"{name} was modified"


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


def stop_guest(guest):
    """Stop a guest whose application ends with code 0 on SIGTERM."""
    accepted = guest.request({"kind": "stop", "grace_ms": 2000})
    assert accepted["kind"] == "accepted", accepted
    finish(guest, {"kind": "code", "value": 0})
