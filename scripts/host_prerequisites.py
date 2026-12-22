"""Host checks that decide whether an acceptance suite can run, and jailed unit cleanup."""

import os
import shutil
import subprocess
from pathlib import Path

from acceptance_process import wait_until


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


def tools(*names):
    """What a suite that runs `names` is missing: the first that isn't on PATH."""
    for name in names:
        if shutil.which(name) is None:
            return f"missing {name}; enter nix develop"
    return None


def prerequisites():
    required = ["firecracker", "mkfs.ext4", "systemd-run", "systemctl"]
    if jailed():
        required.append("jailer")
    if reason := tools(*required):
        return reason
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
    return tools("runsc")


def docker(socket):
    """What a suite that uses Docker is missing: an engine that answers at `socket`."""
    try:
        result = subprocess.run(
            ["docker", "--host", f"unix://{socket}", "version"],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"cannot ask Docker for its version: {error}"
    return None if result.returncode == 0 else result.stderr.strip()


def runtime(name, docker_socket):
    """What a suite that runs its sandboxes under runtime `name` is missing."""
    if name == "docker":
        return docker(docker_socket)
    return runsc() if name == "gvisor" else prerequisites()


def nvidia_driver():
    """The version of the NVIDIA driver, or None on a host without a GPU."""
    if tools("nvidia-smi"):
        return None
    result = subprocess.run(
        ["nvidia-smi", "--query-gpu=driver_version", "--format=csv,noheader"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = result.stdout.split()
    return lines[0] if result.returncode == 0 and lines else None


def stop_unit(unit):
    # This exact randomly named unit belongs to this test. Never stop other VMs.
    subprocess.run(
        ["systemctl", "stop", unit], check=False, timeout=15, capture_output=True
    )

    def stopped():
        state = subprocess.run(
            ["systemctl", "show", unit, "--property=ActiveState", "--value"],
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
        cgroup = Path("/sys/fs/cgroup/system.slice") / unit
        return state in ("inactive", "failed") and not cgroup.exists()

    try:
        wait_until(stopped, 5)
    except TimeoutError as error:
        raise UnconfirmedTermination(
            f"cannot confirm {unit} is stopped; preserve its files for diagnosis"
        ) from error
