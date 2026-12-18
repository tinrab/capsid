"""Host checks that decide whether an acceptance suite can run, and jailed unit cleanup."""

import os
import shutil
import subprocess
import sys
import time
from pathlib import Path


def jailed():
    """Whether a daemon this process starts runs jailed: root in the host's
    initial user namespace. Anything else runs confined."""
    if os.geteuid() != 0:
        return False
    return Path("/proc/self/uid_map").read_text().split() == ["0", "0", "4294967295"]


def user_manager():
    """Whether the user's systemd manager answers with its control group."""
    try:
        result = subprocess.run(
            ["systemctl", "--user", "show", "--property=ControlGroup", "--value"],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0 and bool(result.stdout.strip())


class UnconfirmedTermination(RuntimeError):
    """Owned disk files must remain until the corresponding VM is stopped."""


def block(reason):
    print(f"BLOCKED: {reason}", file=sys.stderr)
    return 77


def prerequisites():
    required = ["firecracker", "mkfs.ext4", "systemd-run", "systemctl"]
    if jailed():
        required.append("jailer")
    for name in required:
        if shutil.which(name) is None:
            return f"missing {name}; enter nix develop"
    for name in ["CAPSID_GUEST_KERNEL", "CAPSID_GUEST_BUSYBOX"]:
        if not os.environ.get(name) or not Path(os.environ[name]).is_file():
            return f"missing pinned {name}; enter nix develop"
    if not os.access("/dev/kvm", os.R_OK | os.W_OK):
        return "the current identity cannot open /dev/kvm"
    if not jailed():
        if not user_manager():
            return "confined boot requires a user systemd manager that answers systemctl --user"
        return None
    fields = dict(
        line.split(":", 1)
        for line in Path("/proc/self/status").read_text().splitlines()
    )
    capabilities = int(fields["CapEff"].strip(), 16)
    required = sum(1 << bit for bit in [0, 1, 6, 7, 18, 21, 27])
    if capabilities & required != required:
        return "root lacks required jailer capabilities; use the intended compute host"
    if Path("/proc/1/comm").read_text().strip() != "systemd":
        return "jailed test requires a systemd host"
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        return "jailed test requires cgroup v2"
    return None


def runsc():
    """What a suite that runs only gVisor sandboxes is missing."""
    return None if shutil.which("runsc") else "this host has no runsc"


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
