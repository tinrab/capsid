#!/usr/bin/env python3
"""`capsid blender run` on one host, with the image it takes by default.

The suite runs the scripts of `examples/blender`. Eight names in batches of
three make eight models, a file that was in the output directory before stays
as it was, and a name that the script refuses is named when its job fails. One
run renders a picture of each model with Cycles. With `runsc` on the host, a
model built under gVisor has the same bytes as under Firecracker.

Requires KVM and a network, to pull 646 MB from Docker Hub.
"""

import os
import shutil

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from host_prerequisites import runsc
from node_observer import NodeObserver
from repository import REPO

EXAMPLE = REPO / "examples/blender"

BUILD = ["--python", "tools/build.py", "--", "--out", "assets/models", "{}"]


def main():
    args = suite_parser(__doc__, "capsid", "assets").parse_args()
    with suite(args) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()

        tree = report.root / "game"
        shutil.copytree(EXAMPLE, tree / "tools")
        models = tree / "assets/models"
        models.mkdir(parents=True)
        (models / "tree_old.glb").write_text("from an earlier run")
        (tree / "notes.txt").write_text("not for the sandboxes")
        os.chdir(tree)

        def blender(*argv, expected=0, input=None):
            return session.execute(
                "blender", "run", *argv, expected=expected, timeout=1800, input=input
            )

        built = blender(
            "--only", "tools", "--each-line", "tools/names.txt", "--batch", "3",
            "--out", "assets/models", "--", *BUILD,
        )  # fmt: skip
        report["built"] = built.stderr
        assert "8 files from 3 runs" in built.stdout, built.stdout
        names = (tree / "tools/names.txt").read_text().split()
        for name in names:
            assert (models / f"{name}.glb").read_bytes()[:4] == b"glTF", name
        assert (models / "tree_old.glb").read_text() == "from an earlier run"
        session.wait(lambda: not session.json("job-group", "ls"), timeout=60)
        report.check("a list of names in batches makes a model of each")

        failed = blender(
            "--only", "tools", "--each-line", "-", "--out", "assets/models",
            "--", *BUILD, expected=FAILURE, input="tree_01\nrock_01\n",
        )  # fmt: skip
        assert "it had rock_01" in failed.stderr, failed.stderr
        assert "it had tree_01" not in failed.stderr, failed.stderr
        report.check("a script that fails also fails its job, whose name is shown")

        blender(
            "--each", "assets/models/tree_0*.glb", "--batch", "8", "--out", "pictures",
            "--", "--python", "tools/render.py", "--", "--samples", "4", "--out", "pictures", "{}",
        )  # fmt: skip
        for name in names:
            picture = (tree / f"pictures/{name}.png").read_bytes()
            assert picture.startswith(b"\x89PNG"), name
        report.check("Cycles renders a picture of each model")

        if missing := runsc():
            report["gvisor"] = missing
        else:
            before = (models / "tree_01.glb").read_bytes()
            (models / "tree_01.glb").unlink()
            blender(
                "--only", "tools", "--runtime", "gvisor", "--out", "assets/models",
                "--", *BUILD[:-1], "tree_01",
            )  # fmt: skip
            assert (models / "tree_01.glb").read_bytes() == before
            report.check("gVisor builds the same model")
        report.succeed()


if __name__ == "__main__":
    main()
