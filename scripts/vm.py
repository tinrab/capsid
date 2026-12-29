#!/usr/bin/env python3
"""Start, reach, and stop the root-capable test VM (`nix/capsid-test-vm.nix`).

Build it first with `just vm-build`. The VM shares this repository at /work
and `.artifacts/vm/results` at /results, and its disk lives in `.artifacts/vm`.
Delete `.artifacts/vm/capsid-test.qcow2` to start from a clean disk. A second disk,
for the state of daemons, is new each time.
"""

import argparse
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from certificate_fixture import ssh_key
from repository import REPO

STATE = REPO / ".artifacts/vm"
RESULTS = STATE / "results"
KEY = STATE / "ssh/id_ed25519"
PID = STATE / "vm.pid"
CONSOLE = STATE / "console.log"

# The launcher keeps the second disk here, which grows to tens of GiB.
SCRATCH = STATE / "scratch"
PORT = 2222

# The part of the host's files that the VM sees at the same place.
SHARED = Path("/nix/store")


def ssh_command(*argv, tty=False):
    return [
        "ssh",
        *(["-t"] if tty else []),
        "-i",
        str(KEY),
        "-p",
        str(PORT),
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "LogLevel=ERROR",
        "-o",
        "ConnectTimeout=5",
        "root@127.0.0.1",
        *argv,
    ]


def running():
    try:
        pid = int(PID.read_text())
        os.kill(pid, 0)
        return pid
    except (FileNotFoundError, ValueError, ProcessLookupError):
        return None


def reachable():
    return (
        subprocess.run(
            ssh_command("true"), capture_output=True, timeout=30, check=False
        ).returncode
        == 0
    )


def up(args):
    launcher = STATE / "result/bin/run-capsid-test-vm"
    if not launcher.exists():
        sys.exit("the VM is not built; run `just vm-build`")
    if running():
        print("the VM is already running")
        return 0
    (STATE / "ssh").mkdir(parents=True, exist_ok=True)
    (RESULTS / "ssh").mkdir(parents=True, exist_ok=True)
    if not KEY.exists():
        ssh_key(KEY)
    (RESULTS / "ssh/authorized_keys").write_text(KEY.with_suffix(".pub").read_text())
    shutil.rmtree(SCRATCH, ignore_errors=True)
    SCRATCH.mkdir()
    environment = dict(
        os.environ,
        CAPSID_REPO=str(REPO),
        CAPSID_RESULTS=str(RESULTS),
        NIX_DISK_IMAGE=str(STATE / "capsid-test.qcow2"),
        TMPDIR=str(SCRATCH),
        USE_TMPDIR="1",
    )
    with CONSOLE.open("wb") as console:
        process = subprocess.Popen(
            [str(launcher)],
            stdin=subprocess.DEVNULL,
            stdout=console,
            stderr=subprocess.STDOUT,
            env=environment,
            start_new_session=True,
        )
    PID.write_text(f"{process.pid}\n")
    deadline = time.monotonic() + args.timeout
    while not reachable():
        if process.poll() is not None:
            sys.exit(f"the VM exited with {process.returncode}; see {CONSOLE}")
        if time.monotonic() > deadline:
            sys.exit(f"the VM did not answer SSH in {args.timeout}s; see {CONSOLE}")
        time.sleep(2)
    print(f"the VM is up; console log in {CONSOLE}")
    return 0


def down(args):
    pid = running()
    if pid is None:
        print("the VM is not running")
        return 0
    subprocess.run(ssh_command("systemctl", "poweroff"), capture_output=True)
    deadline = time.monotonic() + args.timeout
    while running() and time.monotonic() < deadline:
        time.sleep(1)
    if running():
        os.killpg(pid, signal.SIGKILL)
    PID.unlink(missing_ok=True)
    shutil.rmtree(SCRATCH, ignore_errors=True)
    print("the VM is down")
    return 0


def ssh(args):
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    tty = not command and sys.stdin.isatty()
    return subprocess.run(ssh_command(*command, tty=tty)).returncode


def host_runsc():
    """The directory of the host's `runsc`, which nixpkgs has only in an older
    version, if the VM sees it."""
    program = shutil.which("runsc")
    directory = Path(program).resolve().parent if program else None
    return directory if directory and directory.is_relative_to(SHARED) else None


def run(args):
    """Run a `just` recipe from /work inside the VM, as root."""
    command = f"cd /work && just {shlex.join(args.recipe)}"
    if directory := host_runsc():
        command = f"export PATH={directory}:$PATH && {command}"
    return subprocess.run(ssh_command(command)).returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    start = commands.add_parser("up", help="boot the VM and wait for SSH")
    start.add_argument("--timeout", type=int, default=300)
    start.set_defaults(handler=up)
    stop = commands.add_parser("down", help="power the VM off")
    stop.add_argument("--timeout", type=int, default=60)
    stop.set_defaults(handler=down)
    shell = commands.add_parser("ssh", help="open a root shell or run a command")
    shell.add_argument("command", nargs=argparse.REMAINDER)
    shell.set_defaults(handler=ssh)
    recipe = commands.add_parser("run", help="run a just recipe as root in /work")
    recipe.add_argument("recipe", nargs=argparse.REMAINDER)
    recipe.set_defaults(handler=run)
    args = parser.parse_args()
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())
