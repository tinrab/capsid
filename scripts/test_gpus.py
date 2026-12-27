#!/usr/bin/env python3
"""Compute on this host's GPUs in gVisor sandboxes or Docker containers.

Needs a GPU that nothing else uses up.
"""

import subprocess

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from host_gpus import add_driver_argument, driver_arguments, nvidia_driver, usable_gpus
from host_prerequisites import jailed, runtime
from node_observer import NodeObserver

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

# What a renderer loads to trace rays and to remove noise.
OPTIX = """
import ctypes, glob, os
for name in ("libnvoptix.so.*", "libnvidia-rtcore.so.*"):
    ctypes.CDLL(glob.glob("/.capsid/nvidia/" + name)[0])
print(os.path.getsize("/usr/share/nvidia/nvoptix.bin") > 0)
"""

DEVICES = "import glob; print(sorted(glob.glob('/dev/nvidia*')))"


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "docker-socket")
    parser.add_argument("--runtime", choices=["docker", "gvisor"], default="gvisor")
    add_driver_argument(parser)
    args = parser.parse_args()
    gvisor = args.runtime == "gvisor"

    def missing():
        if nvidia_driver() is None:
            return "this host has no NVIDIA GPU"
        return runtime(args.runtime, args.docker_socket)

    with suite(args, requires=missing, runtime=args.runtime, jailed=jailed()) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=(
                *(() if gvisor else ("--docker-socket", args.docker_socket)),
                *driver_arguments(args),
            ),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()

        def gpus():
            return session.json("node", "gpus")

        listed = usable_gpus(session, args.runtime)
        report["kinds"] = sorted({gpu["kind"] for gpu in listed})
        report.check("the worker reports its GPUs")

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
        report.check("a program computes on a GPU")

        if gvisor:
            optix = run("--rm", "--gpu", "any", IMAGE, "--", "python3", "-c", OPTIX)
            assert optix.strip() == "True", optix
            report.check("a program loads OptiX")

        plain = run("--rm", IMAGE, "--", "python3", "-c", DEVICES)
        assert plain.strip() == "[]", plain
        report.check("an instance without a request sees no GPU")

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
        waiter = session.spawn(
            *["run", "--runtime", args.runtime, "--egress", "none"],
            *["-d", "--name", "waiter", "--gpu", "any", IMAGE],
            *["--", "sleep", "600"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        def waits():
            try:
                waiter.wait(timeout=10)
            except subprocess.TimeoutExpired:
                return True
            return False

        assert waits(), "two instances got one GPU"
        session.command("stop", "holder-0")
        if not gvisor:
            assert waits(), "a stopped container gave up its GPU"
            session.command("rm", "holder-0")
        assert waiter.wait(timeout=120) == 0, waiter.communicate()
        report.check("one instance at a time holds a GPU")

        # A daemon that starts again finds who holds what.
        names = [f"holder-{index}" for index in range(1, len(listed))] + ["waiter"]
        holders = {session.inspect(name)["id"] for name in names}
        session.wait(lambda: {gpu["holder"] for gpu in held()} == holders, timeout=60)
        session.stop_daemon()
        session.start()
        session.wait(lambda: {gpu["holder"] for gpu in held()} == holders, timeout=90)
        report.check("a restarted daemon keeps assignments")

        for name in names:
            session.command("stop", name)
            session.command("rm", name)
        if gvisor:
            session.command("rm", "holder-0")
        session.wait(lambda: not held(), timeout=60)
        compute("--gpu", "any")
        report.check("a GPU comes back clean")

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
        report.check("an operator withdraws and returns a GPU")
        report.succeed()


if __name__ == "__main__":
    main()
