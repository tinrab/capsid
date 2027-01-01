#!/usr/bin/env python3
"""Images committed from running sandboxes.

A sandbox from the hello fixture adds, deletes, and replaces files and links
over its image, then `capsid commit` saves those changes as an image while the
sandbox keeps running. A sandbox of the committed image sees the same files,
runs the source's command by default, and has the base image's environment
without the values the source got at launch. A second commit stacks on the
first. The committed image exports as an OCI layout that imports again, and
pushes to a registry it pulls back from. `capsid image build-steps` commits what
each script of a file did, and starts after the last one that it did before.
"""

import json

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from node_observer import NodeObserver
from registry_fixture import RegistryFixture

IDLE = "sleep 3600"

# Busybox has no `ln` link of its own in the fixture.
CHANGES = (
    "echo changed > /app/new.txt"
    " && busybox ln /app/new.txt /app/new-hard"
    " && busybox ln -s new.txt /app/new-symlink"
    " && rm /state/hard-copy"
    " && rm -r /state/opaque && mkdir /state/opaque && echo fresh > /state/opaque/only"
)

STEP = """[[steps]]
run = '''{run}'''
egress = "none"
memory_mib = 128
writable_mib = 64
"""


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args) as report:
        registry = RegistryFixture(args.layout)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=("--registry-http-loopback", registry.authority),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def shell(name, script, expected=0):
            return session.execute(
                "exec", name, "--", "/bin/sh", "-c", script, expected=expected
            ).stdout

        def running(name):
            return session.inspect(name)["observed"]["kind"] == "running"

        def start(name, image, *extra, argv=()):
            session.command(
                "run", "-d", "--name", name, "--memory-mib", 128, "--writable-mib", 64,
                "--egress", "none", *extra, image, *argv,
            )  # fmt: skip
            session.wait(lambda: running(name), 120)

        def idle(name, image, *extra):
            start(
                name, image, *extra, "--entrypoint", "/bin/sh", argv=("--", "-c", IDLE)
            )

        session.start()
        session.import_image(args.layout, "hello")
        idle("source", "hello", "-e", "LAUNCH_VALUE=only-in-the-source")
        shell("source", CHANGES)
        attempt = session.inspect("source")["attempt"]

        committed = session.json("commit", "source", "snap")
        assert (committed["name"], committed["number"]) == ("snap", 1), committed
        # The source carries on in the same attempt.
        source = session.inspect("source")
        assert source["observed"]["kind"] == "running", source["observed"]
        assert source["attempt"] == attempt
        report.check("a running sandbox commits and keeps running")

        idle("copy", "snap")
        assert shell("copy", "cat /app/new.txt /app/new-hard") == "changed\nchanged\n"
        hard = shell("copy", "ls -i /app/new.txt /app/new-hard").split()
        assert hard[0] == hard[2], hard
        assert shell("copy", "cat /app/new-symlink") == "changed\n"
        shell("copy", "test ! -e /state/hard-copy")
        assert shell("copy", "cat /state/hard-source") == "linked\n"
        assert shell("copy", "ls -A /state/opaque").split() == ["only"]
        report.check("the committed image holds added, deleted, and replaced files")

        unset = shell("copy", 'echo "${LAUNCH_VALUE-unset}"')
        assert unset.strip() == "unset", unset
        start("defaults", "snap")
        spec = session.inspect("defaults")["spec"]
        assert spec["argv"] == ["/bin/sh", "-c", IDLE], spec["argv"]
        report.check("the image runs the source's command with the base environment")

        shell("copy", "echo again > /app/second.txt && rm /app/new-symlink")
        stacked = session.json("commit", "copy", "snap")
        assert stacked["number"] == 2, stacked
        idle("stacked", "snap")
        assert shell("stacked", "cat /app/new.txt /app/second.txt") == (
            "changed\nagain\n"
        )
        shell("stacked", "test ! -e /app/new-symlink")
        report.check("a commit of a committed image stacks another layer")

        session.refused("image", "rm", "snap@1", "--yes", contains="copy")
        assert session.json("image", "rollback", "snap")["image"] == committed["image"]
        idle("back", "snap")
        shell("back", "test ! -e /app/second.txt")
        history = session.json("image", "history", "snap")
        assert [each["number"] for each in history["versions"]] == [2, 1], history
        report.check("a name goes back to its earlier version, which nobody can remove")

        archive = report.root / "snap.tar"
        session.command("image", "export", "snap", archive)
        reimported = session.json("image", "import", archive, "--name", "reimported")
        assert reimported["image"] == committed["image"], reimported
        report.check("an export imports again as the same image")

        target = f"{registry.authority}/test/app:committed"
        receipt = session.json("image", "push", "snap", target)
        assert registry.tags["committed"] == receipt["manifest"], receipt
        session.command("pull", target)
        idle("pulled", target)
        report.check(
            "a pushed image pulls back with its changes",
            shell("pulled", "cat /app/new.txt") == "changed\n",
        )

        def build(*scripts, options=(), expected=0):
            steps = report.root / "steps.toml"
            steps.write_text("".join(STEP.format(run=run) for run in scripts))
            built = session.execute(
                "--json", "image", "build-steps", "--base", "hello", "--steps", steps,
                *options, expected=expected,
            )  # fmt: skip
            return json.loads(built.stderr if expected else built.stdout)

        def sandboxes():
            names = [each["spec"]["name"] for each in session.json("ps")]
            return [name for name in names if name.startswith("step-")]

        random = "cat /proc/sys/kernel/random/uuid > /app/random"
        first = build(random)
        assert (first["built"], first["kept"]) == (1, 0), first
        assert build(random) == {"image": first["image"], "built": 0, "kept": 1}
        failed = build(random, "echo half > /app/half; exit 3", expected=2)
        assert "step 2 of" in json.dumps(failed), failed
        session.wait(lambda: not sandboxes(), 60)
        second = build(random, "echo done > /app/done")
        assert (second["built"], second["kept"]) == (1, 1), second
        idle("built", second["image"])
        shell(
            "built", "test -s /app/random && test -f /app/done && test ! -e /app/half"
        )
        report.check("a build of steps goes on after the last step that it has")

        kept = build(
            random,
            "echo half > /app/half; exit 3",
            options=["--keep-failed"],
            expected=2,
        )
        report["kept"] = kept
        [step] = sandboxes()
        assert shell(step, "cat /app/half") == "half\n"
        session.command("rm", "--force", step)
        report.check("the sandbox of a failed step can stay to look around in")

        again = build(random, options=["--refresh"])
        assert again["built"] == 1 and again["image"] != first["image"], again
        listed = {each["name"] for each in session.json("image", "ls")["images"]}
        assert listed == {"hello", "snap", "reimported", target}, listed
        session.refused("run", "-d", f"sha256:{'0' * 64}", contains="has no image")
        report.check("steps run again when asked, and have no names")
        report.succeed()


if __name__ == "__main__":
    main()
