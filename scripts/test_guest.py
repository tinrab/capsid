#!/usr/bin/env python3
"""Verify application and guest-protocol behavior with real microVMs."""

import argparse
import base64
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import time
import uuid
from pathlib import Path

import scratch
from guest_images import (
    FIXTURE_PROCESS,
    PROTOCOL_VERSION,
    boot_argument,
    digest,
    make_disk,
)
from smoke import UnconfirmedTermination, prerequisites, stop_unit

REPO = Path(__file__).resolve().parent.parent


class Guest:
    def __init__(
        self,
        work,
        manifest_path,
        unjailed,
        registry,
        *,
        extra_drives=(),
        memory_mib=256,
        attempt_id=None,
    ):
        self.id = attempt_id or str(uuid.uuid4())
        self.unit = "capsid-guest-test-" + self.id + ".service"
        self.unjailed = unjailed
        self.confirmed_stopped = False
        self.process = None
        self.identity = None
        self.work = work
        firecracker = Path(shutil.which("firecracker")).resolve()
        self.root = (
            work / self.id
            if unjailed
            else work / "jails" / firecracker.name / self.id / "root"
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
        if not unjailed:
            os.chown(self.root / "private.ext4", 65534, 65534)
        path = (
            (lambda name: str(self.root / name))
            if unjailed
            else (lambda name: "/" + name)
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
        config["drives"].extend(extra_drives)
        (self.root / "config.json").write_text(json.dumps(config))
        self.before = {
            name: digest(self.root / name)
            for name in ("runtime.ext4", "application.ext4")
        }
        if unjailed:
            command = [
                str(firecracker),
                "--api-sock",
                str(self.root / "api.sock"),
                "--config-file",
                str(self.root / "config.json"),
            ]
        else:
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
        self.log_path = work / f"{self.id}.log"
        registry.append(self)
        with self.log_path.open("wb") as log:
            self.process = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
            )
        fields = (
            Path(f"/proc/{self.process.pid}/stat").read_text().rsplit(")", 1)[1].split()
        )
        self.identity = {"pid": self.process.pid, "start_ticks": int(fields[19])}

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
            if not self.unjailed:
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False)
    work = Path(scratch.mkdtemp(prefix="capsid-guest-test-", default_dir="/var/tmp"))
    guests = []
    success = False
    try:
        for marker in ("first", "second"):
            guest = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
            launch(guest, marker)
            guest.wait(
                {"kind": "status"},
                lambda r: r.get("state", {}).get("application_ready", False),
            )
        first, second = guests
        # Losing the creation response must not repeat the command's side effect.
        action = {
            "kind": "exec",
            "argv": [
                "/bin/sh",
                "-c",
                "echo once >> /state/events; echo private > /state/shared; cat /state/owner; echo error >&2; exit 7",
            ],
        }
        first.request(action, "retry-exec", lose_response=True)
        result = first.wait(
            {"kind": "exec_status", "exec_id": "retry-exec"},
            lambda r: r.get("state", {}).get("kind") == "exited",
        )
        assert result["state"]["outcome"] == {"kind": "code", "value": 7}, result
        assert base64.b64decode(result["state"]["stdout"]) == b"first\n"
        assert base64.b64decode(result["state"]["stderr"]) == b"error\n"
        assert first.request(action, "retry-exec") == result
        changed = first.request(
            {"kind": "exec", "argv": ["echo", "different"]}, "retry-exec"
        )
        assert changed["kind"] == "error", changed
        once = first.execute(["cat", "/state/events"])
        assert base64.b64decode(once["stdout"]) == b"once\n", once
        isolated = second.execute(
            ["/bin/sh", "-c", "test ! -e /state/shared && cat /state/owner"]
        )
        assert isolated["outcome"] == {"kind": "code", "value": 0}, isolated
        assert base64.b64decode(isolated["stdout"]) == b"second\n", isolated
        orphan = first.execute(["/bin/sh", "-c", "sleep 0.05 & exit 0"])
        assert orphan["outcome"] == {"kind": "code", "value": 0}, orphan
        reaped = first.execute(
            [
                "/bin/sh",
                "-c",
                'for f in /proc/[0-9]*/stat; do if read pid name state rest < "$f"; then case "$state" in Z) echo "zombie:$pid"; exit 1;; esac; fi; done',
            ]
        )
        assert reaped["outcome"] == {"kind": "code", "value": 0}, reaped
        logs = first.request({"kind": "logs", "offset": 0})
        assert b"CAPSID_APP_READY" in base64.b64decode(logs["bytes"])
        assert logs["next_offset"] >= logs["offset"]
        # Malformed framing must terminate only that request, not the guest agent.
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            stream.settimeout(3)
            stream.connect(str(first.root / "vsock.sock"))
            stream.sendall(b"CONNECT 1024\n")
            reply = bytearray()
            while not reply.endswith(b"\n"):
                reply.extend(exact(stream, 1))
                assert len(reply) <= 64, "oversized vsock acknowledgement"
            stream.sendall(struct.pack(">I", 65537))
        assert first.request({"kind": "status"})["state"]["kind"] == "running"
        for guest in (first, second):
            assert (
                guest.request({"kind": "stop", "grace_ms": 2000})["kind"] == "accepted"
            )
            finish(guest, {"kind": "code", "value": 0})
        for argv, expected in [
            (["/app/hello", "exit", "42"], {"kind": "code", "value": 42}),
            (["/app/hello", "ignore-term"], {"kind": "signal", "value": 9}),
        ]:
            guest = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
            launch(guest, "mode-test", argv)
            if argv[1] == "ignore-term":
                guest.wait(
                    {"kind": "status"},
                    lambda r: r.get("state", {}).get("application_ready", False),
                )
                guest.request({"kind": "stop", "grace_ms": 50})
            finish(guest, expected)
        missing = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
        missing.wait(
            {"kind": "hello"}, lambda r: r.get("state", {}).get("kind") == "ready"
        )
        failure = missing.request(
            {
                "kind": "launch",
                "argv": ["/does-not-exist"],
                "env": {},
                "settings": FIXTURE_PROCESS,
            },
            "missing-main",
        )
        assert failure["state"]["kind"] == "launch_failed", failure
        assert missing.request({"kind": "ack_exit"})["kind"] == "accepted"
        assert missing.process.wait(timeout=10) == 0
        success = True
    finally:
        errors = []
        for guest in guests:
            try:
                guest.close()
            except Exception as error:  # noqa: BLE001 - collect each guest's cleanup failure
                errors.append(error)
        for log in work.glob("*.log"):
            shutil.copyfile(log, args.report_dir / log.name)
        report = {
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if success and not errors
            else "failed",
            "guest_count": len(guests),
            "host_kernel": os.uname().release,
            "manifest_sha256": digest(args.prepared),
            "driver_sha256": digest(Path(__file__)),
            "observed_processes": [
                guest.identity for guest in guests if guest.identity is not None
            ],
            "state_root": None
            if all(guest.confirmed_stopped for guest in guests)
            else str(work),
            "assertions": [
                "readiness",
                "exec_exit_status",
                "stdout_stderr",
                "lost_response_deduplication",
                "private_overlays",
                "orphan_reaping",
                "logs",
                "malformed_frame",
                "graceful_stop",
                "known_exit",
                "forced_stop",
                "launch_failure",
                "immutable_artifacts",
            ],
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if all(guest.confirmed_stopped for guest in guests):
            shutil.rmtree(work)
        else:
            print(
                f"termination uncertain; resources preserved at {work}", file=sys.stderr
            )
        if errors:
            raise errors[0]
    print(
        "PASS "
        + ("DIAGNOSTIC ONLY (unjailed)" if args.diagnostic_unjailed else "JAILED")
        + ": application and guest-protocol checks"
    )
    return 0


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001 - report acceptance failure
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
