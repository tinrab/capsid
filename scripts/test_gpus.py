#!/usr/bin/env python3
"""Compute on this host's GPUs in gVisor sandboxes or Docker containers.

Needs a GPU that nothing else uses up. `--accept-driver` runs gVisor on a driver
that Capsid refuses, such as one with known holes: only for the programs here.
"""

import shutil
import subprocess
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_suite import Blocked, suite
from cli_session import CliSession

IMAGE = "docker.io/library/python:3.13-slim"

# Fills GPU memory through the driver's own library and reads it back.
COMPUTE = """
import ctypes, os
cuda = ctypes.CDLL("libcuda.so.1")
def check(result):
    assert result == 0, result
check(cuda.cuInit(0))
count = ctypes.c_int()
check(cuda.cuDeviceGetCount(ctypes.byref(count)))
device, context = ctypes.c_int(), ctypes.c_void_p()
check(cuda.cuDeviceGet(ctypes.byref(device), 0))
check(cuda.cuCtxCreate_v2(ctypes.byref(context), 0, device))
size = ctypes.c_size_t(64 << 20)
memory, read = ctypes.c_uint64(), (ctypes.c_uint8 * 4096)()
check(cuda.cuMemAlloc_v2(ctypes.byref(memory), size))
check(cuda.cuMemcpyDtoH_v2(read, memory, ctypes.c_size_t(4096)))
assert not any(read), "the memory holds what another program left"
check(cuda.cuMemsetD8_v2(memory, 7, size))
check(cuda.cuMemcpyDtoH_v2(read, memory, ctypes.c_size_t(4096)))
print(count.value, read[0], os.environ["NVIDIA_VISIBLE_DEVICES"])
"""

DEVICES = "import glob; print(sorted(glob.glob('/dev/nvidia*')))"


def driver():
    """The version of the NVIDIA driver, or None without a GPU."""
    if shutil.which("nvidia-smi") is None:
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


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--runtime", choices=["docker", "gvisor"], default="gvisor")
    parser.add_argument("--accept-driver", action="store_true")
    args = parser.parse_args()
    gvisor = args.runtime == "gvisor"
    version = driver()

    def missing(_unjailed):
        if version is None:
            return "this host has no NVIDIA GPU"
        if gvisor and shutil.which("runsc") is None:
            return "this host has no runsc"
        return None

    with suite(
        args, "capsid-gpu-", requires=missing, runtime=args.runtime, jailed=False
    ) as report:
        root = report.root / "state"
        root.mkdir(mode=0o700)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            diagnostic_unjailed=True,
            guest_assets=args.assets,
            daemon_args=[
                *([] if gvisor else ["--docker-socket", args.docker_socket]),
                *(["--accept-gpu-driver", version] if args.accept_driver else []),
            ],
        )
        report.defer(session.stop_daemon)
        session.start()

        def gpus():
            return session.json("node", "gpus")

        session.wait(lambda: bool(gpus()), timeout=60)
        listed = gpus()
        report["kinds"] = sorted({gpu["kind"] for gpu in listed})
        for gpu in listed:
            assert gpu["state"] == {"kind": "ready"}, gpu
            if args.runtime not in gpu["runtimes"]:
                raise Blocked(str(gpu["refusals"]))
        report.check("the_worker_reports_its_gpus")

        def run(*argv):
            return session.command(
                "run",
                "--runtime",
                args.runtime,
                "--egress",
                "none",
                "--memory-mib",
                "2048",
                *argv,
                timeout=600,
            )

        def compute(*argv):
            return run("--rm", *argv, IMAGE, "--", "python3", "-c", COMPUTE).split()

        session.command("pull", "--runtime", args.runtime, IMAGE, timeout=600)
        count, value, visible = compute("--gpu", "any")
        assert (count, value) == ("1", "7"), (count, value)
        assert visible in {gpu["uuid"] for gpu in listed}, "another GPU is visible"
        compute("--gpu", listed[0]["kind"], "--gpu-memory", "1GiB")
        report.check("a_program_computes_on_a_gpu")

        plain = run("--rm", IMAGE, "--", "python3", "-c", DEVICES)
        assert plain.strip() == "[]", plain
        report.check("an_instance_without_a_request_sees_no_gpu")

        def held():
            return [gpu for gpu in gpus() if gpu.get("holder")]

        def hold(index):
            run(
                *["-d", "--name", f"holder-{index}", "--gpu", "any", IMAGE],
                *["--", "sleep", "600"],
            )

        session.wait(lambda: not held(), timeout=60)
        for index in range(len(listed)):
            hold(index)
        session.wait(lambda: len(held()) == len(listed), timeout=60)
        waiter = subprocess.Popen(
            [
                *[session.capsid, "--socket", session.socket_path],
                *["run", "--runtime", args.runtime, "--egress", "none"],
                *["-d", "--name", "waiter", "--gpu", "any", IMAGE],
                *["--", "sleep", "600"],
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=session.environment,
        )

        def waits():
            try:
                waiter.wait(timeout=10)
            except subprocess.TimeoutExpired:
                return True
            return False

        assert waits(), "two instances got one GPU"
        session.command("stop", "holder-0", timeout=120)
        if not gvisor:
            assert waits(), "a stopped container gave up its GPU"
            session.command("rm", "holder-0", timeout=120)
        assert waiter.wait(timeout=120) == 0, waiter.communicate()
        report.check("one_instance_at_a_time_holds_a_gpu")

        # A daemon that starts again finds who holds what.
        names = [f"holder-{index}" for index in range(1, len(listed))] + ["waiter"]
        holders = {session.inspect(name)["id"] for name in names}
        session.wait(lambda: {gpu["holder"] for gpu in held()} == holders, timeout=60)
        session.stop_daemon()
        session.start()
        session.wait(lambda: {gpu["holder"] for gpu in held()} == holders, timeout=90)
        report.check("a_restarted_daemon_keeps_assignments")

        for name in names:
            session.command("stop", name, timeout=120)
            session.command("rm", name, timeout=120)
        if gvisor:
            session.command("rm", "holder-0", timeout=120)
        session.wait(lambda: not held(), timeout=60)
        compute("--gpu", "any")
        report.check("a_gpu_comes_back_clean")

        uuids = [gpu["uuid"] for gpu in listed]
        for uuid in uuids:
            session.command("node", "withdraw-gpu", uuid, "--reason", "maintenance")
        withdrawn = {"kind": "withdrawn", "reason": "maintenance"}
        session.wait(
            lambda: all(gpu["state"] == withdrawn for gpu in gpus()), timeout=60
        )
        for uuid in uuids:
            session.command("node", "return-gpu", uuid)
        session.wait(
            lambda: all(gpu["state"] == {"kind": "ready"} for gpu in gpus()),
            timeout=60,
        )
        compute("--gpu", "any")
        report.check("an_operator_withdraws_and_returns_a_gpu")
        report.succeed()


if __name__ == "__main__":
    main()
