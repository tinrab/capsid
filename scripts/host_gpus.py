"""The GPUs of this host, for the suites that compute on them.

`--accept-driver` runs gVisor on a driver that Capsid refuses, such as one with
known holes or one that this `runsc` doesn't list: only for a suite's own programs.
"""

import subprocess

from acceptance_suite import Blocked
from host_prerequisites import tools


def add_driver_argument(parser):
    parser.add_argument(
        "--accept-driver",
        action="store_true",
        help="run gVisor on this host's GPU driver although Capsid refuses it",
    )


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


def driver_arguments(args):
    """What the daemon takes to compute on this host's GPUs."""
    if not args.accept_driver:
        return []
    return ["--accept-gpu-driver", nvidia_driver()]


def usable_gpus(session, runtime):
    """The GPUs of the started daemon, once sandboxes under `runtime` can use them all."""
    gpus = session.wait(lambda: session.json("node", "gpus"), timeout=60)
    for gpu in gpus:
        assert gpu["state"] == {"kind": "ready"}, gpu
        if runtime not in gpu["runtimes"]:
            raise Blocked(str(gpu["refusals"]))
    return gpus
