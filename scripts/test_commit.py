#!/usr/bin/env python3
"""Images committed from running sandboxes.

A sandbox from the hello fixture adds, deletes, and replaces files and links
over its image, then `capsid commit` saves those changes as an image while the
sandbox keeps running. A sandbox of the committed image sees the same files,
runs the source's command by default, and has the base image's environment
without the values the source got at launch. A second commit stacks on the
first. A stopped sandbox has nothing to commit. The committed image exports as
an OCI layout that imports again, and pushes to a registry it pulls back from.
"""

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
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


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-c-") as report:
        base = report.root
        root = base / "s"
        root.mkdir(mode=0o700)
        registry = RegistryFixture(args.layout)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets,
            daemon_args=["--registry-http-loopback", registry.authority],
        )
        report.defer(session.stop_daemon)
        sandboxes = ["source", "copy", "defaults", "stacked", "pulled"]

        # Leave no VM behind when a check failed midway.
        @report.defer
        def remove_sandboxes():
            if not report.passed and session.daemon and session.daemon.poll() is None:
                for name in sandboxes:
                    remove(name, expected=None)

        def shell(name, script, expected=0):
            return session.execute(
                "exec", name, "--", "/bin/sh", "-c", script, expected=expected
            ).stdout

        def running(name):
            return session.json("inspect", name)["observed"]["kind"] == "running"

        def start(name, image, *extra, argv=()):
            session.command(
                "run", "-d", "--name", name, "--memory-mib", 128, "--writable-mib", 64,
                "--egress", "none", *extra, image, *argv,
                timeout=300,
            )  # fmt: skip
            session.wait(lambda: running(name), 120)

        def idle(name, image, *extra):
            start(
                name, image, *extra, "--entrypoint", "/bin/sh", argv=("--", "-c", IDLE)
            )

        def remove(name, expected=0):
            session.execute("stop", name, expected=None, timeout=120)
            session.execute("rm", name, expected=expected, timeout=120)

        def states(name):
            # The state field of each process's stat line follows its command name.
            stats = shell(name, "cat /proc/[0-9]*/stat 2>/dev/null; true")
            return [line.rsplit(")", 1)[1].split()[0] for line in stats.splitlines()]

        session.start()
        session.command("image", "import", args.layout, "--name", "hello", timeout=300)
        idle("source", "hello", "-e", "LAUNCH_VALUE=only-in-the-source")
        shell("source", CHANGES)
        attempt = session.json("inspect", "source")["attempt"]

        committed = session.json("commit", "source", "snap", timeout=900)
        assert committed["state"]["kind"] == "ready", committed
        assert "snap" in {entry["name"] for entry in session.json("image", "ls")}
        # The source carries on in the same attempt, and the pause released
        # every process it stopped.
        source = session.json("inspect", "source")
        assert source["observed"]["kind"] == "running", source["observed"]
        assert source["attempt"] == attempt
        assert "T" not in states("source"), states("source")
        report.check("a_running_sandbox_commits_and_keeps_running")

        idle("copy", "snap")
        assert shell("copy", "cat /app/new.txt /app/new-hard") == "changed\nchanged\n"
        hard = shell("copy", "ls -i /app/new.txt /app/new-hard").split()
        assert hard[0] == hard[2], hard
        assert shell("copy", "cat /app/new-symlink") == "changed\n"
        shell("copy", "test ! -e /state/hard-copy")
        assert shell("copy", "cat /state/hard-source") == "linked\n"
        assert shell("copy", "ls -A /state/opaque").split() == ["only"]
        report.check("the_committed_image_holds_added_deleted_and_replaced_files")

        unset = shell("copy", 'echo "${LAUNCH_VALUE-unset}"')
        assert unset.strip() == "unset", unset
        start("defaults", "snap")
        spec = session.json("inspect", "defaults")["spec"]
        assert spec["argv"] == ["/bin/sh", "-c", IDLE], spec["argv"]
        report.check("the_image_runs_the_sources_command_with_the_base_environment")

        shell("copy", "echo again > /app/second.txt && rm /app/new-symlink")
        session.json("commit", "copy", "snap:2", timeout=900)
        idle("stacked", "snap:2")
        assert shell("stacked", "cat /app/new.txt /app/second.txt") == (
            "changed\nagain\n"
        )
        shell("stacked", "test ! -e /app/new-symlink")
        report.check("a_commit_of_a_committed_image_stacks_another_layer")

        archive = base / "snap.tar"
        digest = session.command("image", "export", "snap", archive).strip()
        assert digest.startswith("sha256:") and archive.stat().st_size > 0, digest
        session.refused("image", "export", "snap", archive, contains="exists")
        reimported = session.json(
            "image", "import", archive, "--name", "reimported", timeout=300
        )
        assert reimported["state"]["kind"] == "ready", reimported
        report.check("an_export_is_an_oci_layout_that_imports_again")

        target = f"{registry.authority}/test/app:committed"
        receipt = session.json("image", "push", "snap", target, timeout=300)
        assert registry.tags["committed"] == receipt["manifest"], receipt
        session.command("pull", target, timeout=300)
        idle("pulled", target)
        assert shell("pulled", "cat /app/new.txt") == "changed\n"
        report.check("a_pushed_image_pulls_back_with_its_changes")

        session.command("stop", "stacked", timeout=120)
        session.refused("commit", "stacked", "never", contains="running sandbox")
        report.check("a_stopped_sandbox_has_nothing_to_commit")

        for name in sandboxes:
            remove(name)
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
