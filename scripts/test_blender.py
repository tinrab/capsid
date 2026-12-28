#!/usr/bin/env python3
"""`capsid blender` on one host, with the image it takes by default.

A Blender that stays open keeps its scene and variables between calls, also
when code never ends, after a crash without the variables, and in a fork. An
agent builds a barrel in one over MCP, looks at it, and exports it.

For `capsid blender run` the suite runs the scripts of `examples/blender`. Eight names in batches of
three make eight models, a file that was in the output directory before stays
as it was, and a name that the script refuses is named when its job fails. One
run renders a picture of each model with Cycles. With `runsc` on the host, a
model built under gVisor has the same bytes as under Firecracker.

Requires KVM and a network, to pull 646 MB from Docker Hub.
"""

import json
import os
import shutil

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from host_prerequisites import runsc
from mcp_client import Mcp
from node_observer import NodeObserver
from repository import REPO

EXAMPLE = REPO / "examples/blender"

PNG = b"\x89PNG\r\n\x1a\n"

BARREL = """
bpy.ops.wm.read_factory_settings(use_empty=True)
bpy.ops.mesh.primitive_cylinder_add(vertices=16, radius=0.4, depth=1, location=(0, 0, 0.5))
barrel = bpy.context.object
barrel.name = "barrel"
result = barrel.dimensions
"""

BUILD = ["--python", "tools/build.py", "--", "--out", "assets/models", "{}"]


def check_open_blender(session, report):
    def execute(target, code, *options, expected=0):
        ran = session.execute(
            "blender", "exec", target, "--code", code, *options,
            expected=expected, timeout=300,
        )  # fmt: skip
        return json.loads(ran.stdout)

    session.execute("blender", "start", "studio", timeout=1800)
    execute("studio", "wheels = 4; bpy.data.objects['Cube'].name = 'cart'")
    looked = execute(
        "studio",
        "result = [wheels, 'cart' in bpy.data.objects]",
        "--look",
        "iso=cart.png",
    )
    assert looked["result"] == [4, True], looked
    assert looked["scene"]["triangles"] == 12, looked
    with open("cart.png", "rb") as picture:
        assert picture.read(len(PNG)) == PNG
    report.check("the scene and variables stay between calls, and a picture comes back")

    endless = "bpy.ops.mesh.primitive_cone_add()\nwhile True: pass"
    stopped = execute("studio", endless, "--timeout", "1s", expected=FAILURE)
    assert "too long" in stopped["error"], stopped
    after = execute("studio", "result = [wheels, 'Cone' in bpy.data.objects]")
    assert after["result"] == [4, True] and "restarted" not in after, after
    report.check("code that never ends is interrupted, and the scene stays")

    session.execute("fork", "studio", "--name", "copy")
    execute("copy", "bpy.data.objects['cart'].name = 'sled'; wheels = 0")
    kept = execute("studio", "result = [wheels, 'cart' in bpy.data.objects]")
    assert kept["result"] == [4, True], kept
    session.execute("rm", "--force", "copy")
    report.check("a fork has the scene, and what it changes stays there")

    crashed = execute("studio", "import os; os.abort()", expected=FAILURE)
    assert "crashed" in crashed["error"], crashed
    back = execute(
        "studio", "result = ['wheels' in globals(), 'cart' in bpy.data.objects]"
    )
    assert back["result"] == [False, True] and back["restarted"], back
    report.check("after a crash the scene is back, and the answer says so")

    execute("studio", "bpy.ops.wm.save_as_mainfile(filepath='/work/cart.blend')")
    session.execute("cp", "studio:/work/cart.blend", "cart.blend")
    session.execute("rm", "--force", "studio")
    session.execute("blender", "start", "studio", "cart.blend", timeout=300)
    opened = execute(
        "studio", "result = [bpy.data.filepath, 'cart' in bpy.data.objects]"
    )
    assert opened["result"] == ["/work/cart.blend", True], opened
    session.execute("rm", "--force", "studio")
    report.check("a .blend file from this machine opens")


def check_mcp(session, report):
    with (report.directory / "mcp.log").open("wb") as log:
        mcp = Mcp(session, log)
    report.defer(mcp.process.kill)
    mcp.initialize()
    started = mcp.answer("blender_start", name="workshop")
    assert started["checkpoints"] and started["blender"].startswith("5."), started
    built, failed, pictures = mcp.settled(
        "blender_exec",
        {"sandbox": "workshop", "code": BARREL, "look": ["iso", "front"]},
    )
    assert not failed and built["scene"]["names"] == ["barrel"], built
    assert [round(side, 2) for side in built["result"]] == [0.8, 0.8, 1.0], built
    assert len(pictures) == 2 and pictures[0] != pictures[1]

    slow = mcp.first(
        "blender_exec", sandbox="workshop", code="while True: pass", wait_ms=0
    )
    refused, failed = mcp.call("blender_exec", sandbox="workshop", code="result = 1")
    assert failed and refused["failure"] == "conflict", refused
    assert slow["handle"] in refused["reason"], (slow, refused)
    ended = mcp.answer("cancel", handle=slow["handle"])
    assert "cancelled" in ended["error"], ended

    export = "bpy.ops.export_scene.gltf(filepath='/work/barrel.glb')"
    mcp.answer("blender_exec", sandbox="workshop", code=export)
    exported = mcp.answer("fs_stat", sandbox="workshop", path="/work/barrel.glb")
    assert exported["size"] > 0, exported
    mcp.answer("sandbox_remove", sandbox="workshop")
    mcp.close()
    report.check("an agent builds, looks at, and exports a model over MCP")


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

        check_open_blender(session, report)
        check_mcp(session, report)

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
