#!/usr/bin/env python3
"""Start the sandboxes of a function from a snapshot of the first one after its setup.

The setup of the test class takes a while and draws a random token, so a sandbox
that has the token of another one was made from it. The suite checks what a copy
has of its own, that a new revision has another snapshot, that a class whose
copies crash goes on without them, and that a Firecracker snapshot's files hold
no copy of the token that its memory and disk had.
"""

import json
import os
import subprocess
import sys

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

APP = """
import os
import random
import time
import uuid

import capsid

app = capsid.App("snap", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
SMALL = {{
    "image": os.environ.get("TEST_IMAGE", ""),
    "runtime": "{runtime}",
    "memory_mib": 256,
    "writable_mib": 256,
    "snapshot": True,
    "idle": 2,
}}


@app.cls(**SMALL)
class Model:
    @capsid.enter
    def load(self):
        time.sleep(4)
        self.token = "{version}" + uuid.uuid4().hex
        open("/var/tmp/loaded", "w").write(self.token)

    @capsid.enter(after_snapshot=True)
    def connect(self):
        self.instance = capsid.identity()["instance"]

    @capsid.method
    def look(self, seconds):
        time.sleep(seconds)
        return {{
            "token": self.token,
            "file": open("/var/tmp/loaded").read(),
            "instance": self.instance,
            "asked": capsid.identity()["instance"],
            "random": random.random(),
            "bytes": os.urandom(8).hex(),
            "skew": time.time(),
        }}


@app.cls(**SMALL)
class Fragile:
    @capsid.enter
    def load(self):
        self.instance = capsid.identity()["instance"]

    @capsid.method
    def look(self):
        if capsid.identity()["instance"] != self.instance:
            os._exit(3)
        return {{"instance": self.instance}}


GPU = {gpu}
if GPU:

    @app.cls(**{{**SMALL, "memory_mib": 2048}}, gpu=GPU)
    class OnGpu:
        @capsid.enter
        def load(self):
            import ctypes

            self.token = uuid.uuid4().hex
            self.cuda = ctypes.CDLL("libcuda.so.1")
            self.context = ctypes.c_void_p()
            self.memory = ctypes.c_uint64()
            self.byte = random.randrange(256)
            for status in (
                self.cuda.cuInit(0),
                self.cuda.cuCtxCreate_v2(ctypes.byref(self.context), 0, 0),
                self.cuda.cuMemAlloc_v2(ctypes.byref(self.memory), ctypes.c_size_t(1 << 28)),
                self.cuda.cuMemsetD8_v2(self.memory, self.byte, ctypes.c_size_t(1 << 28)),
            ):
                assert status == 0, status

        @capsid.method
        def look(self):
            import ctypes

            read = ctypes.create_string_buffer(16)
            statuses = [
                self.cuda.cuCtxSetCurrent(self.context),
                self.cuda.cuMemcpyDtoH_v2(read, self.memory, ctypes.c_size_t(16)),
            ]
            return {{
                "token": self.token,
                "instance": capsid.identity()["instance"],
                "right": statuses == [0, 0] and read.raw == bytes([self.byte]) * 16,
            }}


if __name__ == "__main__":
    app.deploy()
"""


def holds(directory, needle):
    """Whether a sealed file under `directory` has `needle` in it.

    The opened copy that a snapshot's clones share is plain on purpose.
    """
    for path in sorted(directory.rglob("*")):
        if not path.is_file() or path.is_symlink() or "opened" in path.parts:
            continue
        with path.open("rb") as file:
            tail = b""
            while chunk := file.read(1 << 24):
                if needle in tail + chunk:
                    return True
                tail = chunk[-len(needle) :]
    return False


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--runtime", default="firecracker")
    parser.add_argument("--gpu", help="also a class that has memory on a GPU")
    parser.add_argument(
        "--accept-gpu-driver", help="a version that this runsc does not know"
    )
    args = parser.parse_args()
    with suite(args, "csn", image=args.image, runtime=args.runtime) as report:
        root, output = report.root, report.directory
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=(
                ["--gpu-headroom", "0", "--accept-gpu-driver", args.accept_gpu_driver]
                if args.accept_gpu_driver
                else []
            ),
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("pull", args.image, timeout=900)
        project = root / "project"
        project.mkdir()

        def deploy(version):
            (project / "app.py").write_text(
                APP.format(version=version, runtime=args.runtime, gpu=repr(args.gpu))
            )
            result = subprocess.run(
                [sys.executable, "app.py"],
                cwd=project,
                env={
                    **os.environ,
                    "CAPSID": str(session.capsid),
                    "PYTHONPATH": str(REPO / "sdk/python"),
                    "TEST_CAPSID_SOCKET": str(session.socket_path),
                    "TEST_IMAGE": args.image,
                },
                capture_output=True,
                text=True,
                timeout=600,
                check=False,
            )
            assert result.returncode == 0, result.stderr[-4000:]

        def send(function, *arguments):
            return session.command(
                "function", "call", function, "--method", "look", "--detach", *arguments
            ).strip()

        def result(call, expected=0):
            answer = session.execute(
                "function", "result", call, timeout=180, expected=expected
            )
            return json.loads(answer.stdout) if expected == 0 else answer.stderr

        def uses():
            """How each attempt used snapshots."""
            return [
                json.loads(path.read_bytes()).get("snapshot") or {}
                for path in (root / "attempts").glob("*/startup.json")
            ]

        deploy("a")
        first = result(send("snap-model", 0))
        kinds = [use.get("kind") for use in uses()]
        assert "captured" in kinds, uses()
        report.check("the_first_sandbox_is_saved_after_its_setup")

        calls = [send("snap-model", 20) for _ in range(3)]
        copies = [result(call) for call in calls]
        (output / "function.log").write_text(
            session.command("logs", "function/snap-model")
            + session.command("function", "inspect", "snap-model")
            + session.command("events", "--kind", "instance")
        )
        fresh = [copy for copy in copies if copy["instance"] != first["instance"]]
        assert len(fresh) >= 2, copies
        assert {copy["token"] for copy in copies} == {first["token"]}, copies
        assert {copy["file"] for copy in copies} == {first["token"]}, copies
        report.check("later_sandboxes_start_from_it_with_its_memory_and_files")

        if args.runtime == "firecracker":
            token = first["token"].encode()
            assert any((root / "snapshots").iterdir()), "no snapshot is stored"
            assert not holds(root / "snapshots", token), "a snapshot holds the token"
            report.check("a_snapshot_after_a_setup_holds_no_copy_of_what_it_read")
            opened = list((root / "snapshots").glob("*/opened/memory"))
            assert len(opened) == 1, opened
            report.check("the_copies_share_one_opened_copy_of_the_snapshot")

        everyone = [first, *copies]
        assert all(one["instance"] == one["asked"] for one in everyone), everyone
        for name in ("random", "bytes"):
            assert len({one[name] for one in everyone}) == len(everyone), everyone
        report.check("a_copy_has_its_own_identity_and_random_numbers")

        deploy("b")
        second = result(send("snap-model", 0))
        assert second["token"].startswith("b"), second
        report.check("a_new_revision_has_its_own_snapshot")

        assert result(send("snap-fragile"))
        session.wait(
            lambda: not session.json("function", "inspect", "snap-fragile")["runners"],
            120,
        )
        result(send("snap-fragile"), expected=FAILURE)
        assert result(send("snap-fragile"))
        report.check("a_snapshot_whose_copy_failed_is_not_used_again")

        if args.gpu:
            source = result(send("snap-ongpu"))
            assert source["right"], source
            session.wait(
                lambda: (
                    not session.json("function", "inspect", "snap-ongpu")["runners"]
                ),
                120,
            )
            copy = result(send("snap-ongpu"))
            assert copy["right"] and copy["instance"] != source["instance"], copy
            (output / "gpu.log").write_text(
                session.command("logs", "function/snap-ongpu") + json.dumps(uses())
            )
            assert copy["token"] == source["token"], (source, copy)
            report.check("a_copy_has_what_was_on_the_gpu")

        for function in session.json("function", "ls"):
            session.command("function", "rm", function["name"])
        session.wait(lambda: not session.json("ps"), 120)
        report.succeed()


if __name__ == "__main__":
    main()
