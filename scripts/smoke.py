#!/usr/bin/env python3
"""Exercise a pinned guest twice, with a jailer and systemd by default."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import scratch
from guest_images import digest, make_disk

INIT = """#!/bin/sh
set -eu
B=/bin/busybox
$B mount -t proc proc /proc
$B mount -t sysfs sysfs /sys
case " $($B cat /proc/cmdline) " in
    *" capsid.mode=write "*)
        $B mount -t ext4 /dev/vdb /data
        echo CAPSID_GUEST_READY
        echo CAPSID_DISK_PROOF > /data/proof
        $B sync
        $B umount /data
        echo CAPSID_WRITE_COMPLETE
        ;;
    *" capsid.mode=verify "*)
        $B mount -t ext4 -o ro /dev/vdb /data
        test "$($B cat /data/proof)" = CAPSID_DISK_PROOF
        $B umount /data
        echo CAPSID_VERIFY_COMPLETE
        ;;
    *) exit 1 ;;
esac
$B reboot -f
"""


class UnconfirmedTermination(RuntimeError):
    """Owned disk files must remain until the corresponding VM is stopped."""


def block(reason):
    print(f"BLOCKED: {reason}", file=sys.stderr)
    return 77


def prerequisites(unjailed):
    required = ["firecracker", "mkfs.ext4"]
    if not unjailed:
        required += ["jailer", "systemd-run", "systemctl"]
    for name in required:
        if shutil.which(name) is None:
            return f"missing {name}; enter nix develop"
    for name in ["CAPSID_GUEST_KERNEL", "CAPSID_GUEST_BUSYBOX"]:
        if not os.environ.get(name) or not Path(os.environ[name]).is_file():
            return f"missing pinned {name}; enter nix develop"
    if not os.access("/dev/kvm", os.R_OK | os.W_OK):
        return "the current identity cannot open /dev/kvm"
    if not unjailed:
        if os.geteuid() != 0:
            return "jailed boot requires root on the host; this script never escalates privileges"
        fields = dict(
            line.split(":", 1)
            for line in Path("/proc/self/status").read_text().splitlines()
        )
        capabilities = int(fields["CapEff"].strip(), 16)
        required = sum(1 << bit for bit in [0, 1, 6, 7, 18, 21, 27])
        if capabilities & required != required:
            return (
                "root lacks required jailer capabilities; use the intended compute host"
            )
        if Path("/proc/1/comm").read_text().strip() != "systemd":
            return "jailed test requires a systemd host"
        if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
            return "jailed test requires cgroup v2"
    return None


def stop_unit(unit):
    # This exact randomly named unit belongs to this test. Never stop other VMs.
    subprocess.run(
        ["systemctl", "stop", unit], check=False, timeout=15, capture_output=True
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        state = subprocess.run(
            ["systemctl", "show", unit, "--property=ActiveState", "--value"],
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
        if state in ("inactive", "failed"):
            cgroup = Path("/sys/fs/cgroup/system.slice") / unit
            if not cgroup.exists():
                return
        time.sleep(0.05)
    raise UnconfirmedTermination(
        f"cannot confirm {unit} is stopped; preserve its files for diagnosis"
    )


def boot(work, rootfs, data, kernel, mode, unjailed):
    vm_id = "capsid-smoke-" + uuid.uuid4().hex
    unit = vm_id + ".service"
    firecracker = Path(shutil.which("firecracker")).resolve()
    if unjailed:
        root = work / vm_id
    else:
        root = work / "jails" / firecracker.name / vm_id / "root"
    root.mkdir(parents=True)
    for source, name in [(kernel, "vmlinux"), (rootfs, "rootfs.ext4")]:
        shutil.copyfile(source, root / name)
        (root / name).chmod(0o444)
    # Share only after the previous process has terminated. Verification is read-only.
    os.link(data, root / "data.ext4")
    path = (lambda name: str(root / name)) if unjailed else (lambda name: "/" + name)
    config = {
        "boot-source": {
            "kernel_image_path": path("vmlinux"),
            "boot_args": f"console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init capsid.mode={mode}",
        },
        "machine-config": {"vcpu_count": 1, "mem_size_mib": 128},
        "drives": [
            {
                "drive_id": "rootfs",
                "path_on_host": path("rootfs.ext4"),
                "is_root_device": True,
                "is_read_only": True,
            },
            {
                "drive_id": "data",
                "path_on_host": path("data.ext4"),
                "is_root_device": False,
                "is_read_only": mode == "verify",
            },
        ],
    }
    (root / "config.json").write_text(json.dumps(config))
    root_checksum = digest(root / "rootfs.ext4")
    if unjailed:
        command = [
            str(firecracker),
            "--no-api",
            "--config-file",
            str(root / "config.json"),
        ]
    else:
        os.chown(root / "data.ext4", 65534, 65534)
        command = [
            "systemd-run",
            "--quiet",
            "--wait",
            "--pipe",
            "--collect",
            "--service-type=exec",
            f"--unit={unit}",
            "--property=MemoryMax=512M",
            "--property=CPUQuota=100%",
            "--property=TasksMax=32",
            "--property=RuntimeMaxSec=40",
            "--property=KillMode=control-group",
            str(Path(shutil.which("jailer")).resolve()),
            "--id",
            vm_id,
            "--exec-file",
            str(firecracker),
            "--uid",
            "65534",
            "--gid",
            "65534",
            "--cgroup-version",
            "2",
            "--parent-cgroup",
            f"system.slice/{unit}",
            "--chroot-base-dir",
            str(work / "jails"),
            "--",
            "--no-api",
            "--config-file",
            "/config.json",
        ]
    log_path = work / f"{mode}.log"
    process = None
    try:
        with log_path.open("wb") as log:
            process = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
            )
            code = process.wait(timeout=45)
            if code != 0:
                raise RuntimeError(
                    f"{mode} boot exited {code}:\n{log_path.read_text(errors='replace')[-8192:]}"
                )
    finally:
        try:
            if not unjailed:
                try:
                    stop_unit(unit)
                except Exception as error:
                    raise UnconfirmedTermination(str(error)) from error
        finally:
            if process is not None and process.poll() is None:
                try:
                    process.kill()
                    process.wait(timeout=5)
                except (OSError, subprocess.TimeoutExpired) as error:
                    raise UnconfirmedTermination(str(error)) from error
    log = log_path.read_text(errors="replace")
    marker = "CAPSID_WRITE_COMPLETE" if mode == "write" else "CAPSID_VERIFY_COMPLETE"
    if marker not in log or "Kernel panic" in log:
        raise RuntimeError(f"{mode} guest failed its assertion:\n{log[-8192:]}")
    if mode == "write" and "CAPSID_GUEST_READY" not in log:
        raise RuntimeError("writer never reached readiness")
    if digest(root / "rootfs.ext4") != root_checksum:
        raise RuntimeError("guest changed its read-only root disk")
    return log


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--diagnostic-unjailed",
        action="store_true",
        help="test guest behavior only; never counts as jailed acceptance",
    )
    parser.add_argument(
        "--report-dir",
        type=Path,
        help="copy logs and a JSON evidence report to a new directory",
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    if args.report_dir:
        args.report_dir.mkdir(parents=True, exist_ok=False)
    kernel = Path(os.environ["CAPSID_GUEST_KERNEL"])
    busybox = Path(os.environ["CAPSID_GUEST_BUSYBOX"])
    # Manual cleanup preserves disk files if termination cannot be confirmed.
    # Keep uncertain live-VM resources outside nix develop's temporary directory.
    work = Path(scratch.mkdtemp(prefix="capsid-smoke-", default_dir="/var/tmp"))
    logs = {}
    try:
        root = work / "source"
        for directory in ["bin", "dev", "proc", "sys", "data"]:
            (root / directory).mkdir(parents=True)
        shutil.copyfile(busybox, root / "bin/busybox")
        (root / "bin/busybox").chmod(0o755)
        (root / "bin/sh").symlink_to("busybox")
        (root / "init").write_text(INIT)
        (root / "init").chmod(0o755)
        rootfs, data = work / "rootfs.ext4", work / "data.ext4"
        make_disk(rootfs, root)
        make_disk(data)
        original = digest(rootfs)
        for mode in ["write", "verify"]:
            logs[mode] = boot(
                work, rootfs, data, kernel, mode, args.diagnostic_unjailed
            )
        if digest(rootfs) != original:
            raise RuntimeError("read-only root fixture changed")
        report = {
            "schema_version": 1,
            "result": "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass",
            "host_kernel": os.uname().release,
            "guest_kernel_sha256": digest(kernel),
            "busybox_sha256": digest(busybox),
            "firecracker": subprocess.check_output(
                ["firecracker", "--version"], text=True
            ).splitlines()[0],
            "assertions": [
                "readiness",
                "disk_write",
                "separate_guest_read",
                "clean_shutdown",
                "immutable_root",
            ],
        }
        if args.report_dir:
            for mode, log in logs.items():
                (args.report_dir / f"{mode}.log").write_text(log)
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
        shutil.rmtree(work)
        qualifier = (
            "DIAGNOSTIC ONLY (unjailed)" if args.diagnostic_unjailed else "JAILED"
        )
        print(
            f"PASS {qualifier}: readiness, disk write, separate verification guest, clean shutdown and cleanup"
        )
        return 0
    except UnconfirmedTermination:
        print(f"FAILED: artifacts retained at {work}", file=sys.stderr)
        raise
    except BaseException:
        if args.report_dir:
            for log_path in work.glob("*.log"):
                shutil.copyfile(log_path, args.report_dir / log_path.name)
        shutil.rmtree(work)
        raise


if __name__ == "__main__":

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
