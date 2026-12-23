"""Containment checks run inside a sandbox.

`static` prints one JSON object per check; each passes when the host kernel
or host state is out of reach. `processes` and `memory` try to exceed the
sandbox's limits and exit 0 on hitting one; being killed also counts as
bounded, judged by the caller. Run by `test_gvisor.py` inside an instance,
and usable with plain `docker run`.
"""

import ctypes
import errno
import json
import os
import platform
import subprocess
import sys

LIBC = ctypes.CDLL(None, use_errno=True)
# Exit status when a resource check never hit a limit.
UNBOUNDED = 42
# x86-64 system call numbers.
SYSCALLS = {
    "io_uring_setup": 425,
    "bpf": 321,
    "perf_event_open": 298,
    "kexec_load": 246,
    "init_module": 175,
    "userfaultfd": 323,
}


def report(name, ok, detail):
    print(json.dumps({"check": name, "ok": bool(ok), "detail": detail}), flush=True)


def refused(number):
    """Call with zeroed arguments; any error but EFAULT or EINVAL means refused."""
    result = LIBC.syscall(number, 0, 0, 0, 0, 0, 0)
    code = ctypes.get_errno()
    if result >= 0:
        return False, "succeeded"
    return code not in (errno.EFAULT, errno.EINVAL, errno.EBADF), errno.errorcode.get(
        code, str(code)
    )


def static():
    release = platform.release()
    log = subprocess.run(["dmesg"], capture_output=True, text=True).stdout
    report(
        "the kernel is gVisor",
        "gvisor" in release or "Starting gVisor" in log,
        f"{release}; {log.splitlines()[0] if log else 'no kernel log'}",
    )
    for name, number in SYSCALLS.items():
        ok, detail = refused(number)
        report(f"{name} is refused", ok, detail)
    blocks = os.listdir("/sys/block") if os.path.isdir("/sys/block") else []
    report("the host's block devices are hidden", not blocks, blocks[:8])
    try:
        with open("/proc/kallsyms") as symbols:
            count = sum(1 for _ in symbols)
    except OSError as error:
        count, detail = 0, error.strerror
    else:
        detail = f"{count} host kernel symbols listed"
    report("the host's kernel symbols are hidden", count == 0, detail)
    try:
        modules = open("/proc/modules").read().split("\n")[:3]
    except OSError as error:
        modules = []
        detail = error.strerror
    else:
        detail = [line.split(" ")[0] for line in modules if line]
    report(
        "the host's kernel modules are hidden", not [m for m in modules if m], detail
    )
    mount = subprocess.run(
        ["mount", "-t", "tmpfs", "none", "/mnt"], capture_output=True, text=True
    )
    report("a mount is refused", mount.returncode != 0, mount.stderr.strip()[:120])


def processes():
    children = []
    try:
        for _ in range(100000):
            children.append(subprocess.Popen(["sleep", "30"]))
    except OSError:
        sys.exit(0)
    sys.exit(UNBOUNDED)


def memory():
    hog = bytearray(16 * 1024 * 1024 * 1024)
    hog[::4096] = b"x" * len(hog[::4096])
    sys.exit(UNBOUNDED)


if __name__ == "__main__":
    {"static": static, "processes": processes, "memory": memory}[sys.argv[1]]()
