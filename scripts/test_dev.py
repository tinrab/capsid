#!/usr/bin/env python3
"""A repository's environment with `capsid dev`, on one host.

The suite writes a `capsid.toml` over the BusyBox fixture with one step, locks
it, and builds the environment once. Runs read a snapshot of the tree without
what `.gitignore` and `[sync] exclude` name, pass their exit status through,
and write an output that downloads into the tree. Twenty runs fan out four at
a time and each output comes back. An instance's box takes pushes: a new file
arrives, a removed one goes, and an excluded directory in the box stays.
A prebuild saves a box after its first start, and a new box starts from it.
`dev fork --count 2` copies the instance, its service's data and the box's
files included, into two projects below it.

Nix packages need the network and are not covered here. Requires KVM.
"""

import os

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession

FILE = """[environment]
name = "suite"
image = "base"
memory_mib = 256
writable_mib = 256

[[environment.steps]]
run = "for applet in cp ln; do /bin/busybox ln -sf busybox /bin/$applet; done"
inputs = ["step-input.txt"]

[sync]
exclude = ["scratch/"]

[services.kv]
image = "base"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", "[ -f /data/value ] || cat /proc/sys/kernel/random/uuid > /data/value; exec /bin/busybox httpd -f -p 8080 -h /data"]
exposed_ports = [8080]
resources = { vcpus = 1, memory_mib = 128, writable_mib = 32 }
volumes = { data = { size_mib = 32, path = "/data" } }

[dev]
prebuild = ["echo $CAPSID_WORKLOAD > /work/prebuilt.txt"]
"""


FILES = 20


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args, "capsid-dev-") as report:
        root = report.root
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(args.capsid, state, report.directory, args.assets)
        report.defer(session.stop_daemon)
        session.start()
        session.command(
            "image", "import", "--runtime", "firecracker", args.layout.resolve(),
            "--name", "base",
            timeout=600,
        )  # fmt: skip
        # The service runs the same image from the instance's project.
        session.command("image", "share", "base", "--with", "subtree")

        tree = root / "repository"
        (tree / "inputs").mkdir(parents=True)
        (tree / "scratch").mkdir()
        (tree / "capsid.toml").write_text(FILE)
        (tree / "step-input.txt").write_text("one\n")
        (tree / ".gitignore").write_text("*.log\n")
        (tree / "hello.txt").write_text("from the laptop\n")
        (tree / "build.log").write_text("ignored\n")
        (tree / "scratch" / "notes").write_text("excluded\n")
        for index in range(FILES):
            (tree / "inputs" / f"{index}.txt").write_text(f"input {index}\n")
        os.chdir(tree)

        def dev(*argv, expected=0, timeout=600):
            return session.execute("dev", *argv, expected=expected, timeout=timeout)

        def shell(script, *options, expected=0):
            return dev(
                "run", *options, "--", "/bin/sh", "-c", script, expected=expected
            )

        refused = dev("run", "--", "/bin/sh", "-c", "true", expected=None)
        assert refused.returncode != 0 and "capsid dev lock" in refused.stderr, refused
        dev("lock")
        lock = (tree / "capsid.lock").read_text()
        assert "manifest" in lock, lock
        report.check("a_run_without_a_lock_is_refused_and_lock_writes_one")

        first = dev("build").stdout.strip()
        again = dev("build").stdout.strip()
        assert first.startswith("step-") and first == again, (first, again)
        steps = [
            image
            for image in session.json("image", "ls")
            if str(image.get("name", "")).startswith("step-")
        ]
        assert len(steps) == 1, steps
        report.check("the_environment_is_built_once_and_named_by_its_inputs")

        read = shell("cat /work/hello.txt; ls /work")
        assert read.stdout.startswith("from the laptop\n"), read.stdout
        listed = read.stdout.split()
        assert "build.log" not in listed and "scratch" not in listed, listed
        assert "capsid.toml" in listed, listed
        report.check("a_run_reads_the_snapshot_without_ignored_and_excluded_paths")

        failed = shell("exit 7", expected=7)
        assert failed.returncode == 7, failed
        changed = shell("echo changed > /work/hello.txt; cat /work/hello.txt")
        assert changed.stdout == "changed\n", changed.stdout
        assert (tree / "hello.txt").read_text() == "from the laptop\n"
        report.check("a_run_passes_its_status_through_and_writes_only_its_overlay")

        shell("echo result > /work/out/result.txt", "--out", "out/")
        assert (tree / "out" / "result.txt").read_text() == "result\n"
        report.check("a_run_writes_an_output_that_downloads_into_the_tree")

        fanned = dev(
            "run", "--each", "inputs/*.txt", "--concurrency", "4", "--out", "results/",
            "--", "/bin/sh", "-c", "cat {} > results/{stem}.out; echo $CAPSID_COUNT >> results/{stem}.out",
            timeout=1800,
        )  # fmt: skip
        report["fan_out"] = fanned.stderr
        for index in range(FILES):
            got = (tree / "results" / f"{index}.out").read_text()
            assert got == f"input {index}\n{FILES}\n", (index, got)
        report.check("twenty_runs_fan_out_and_each_output_comes_back")

        prebuilt = dev("prebuild", timeout=1200).stdout.strip()
        assert prebuilt.startswith("prebuild-"), prebuilt
        dev("up", "suite-box", timeout=1200)
        box = ["--instance", "suite-box"]
        got = dev("exec", *box, "--", "/bin/cat", "/work/prebuilt.txt")
        assert got.stdout == "prebuild\n", got.stdout
        report.check("a_new_box_starts_from_the_prebuild")

        (tree / "new.txt").write_text("pushed\n")
        got = dev("exec", *box, "--", "/bin/sh", "-c", "cat /work/new.txt")
        assert got.stdout == "pushed\n", got.stdout
        report.check("a_push_brings_a_new_file_to_the_box")

        dev(
            "exec",
            *box,
            "--",
            "/bin/sh",
            "-c",
            "mkdir -p /work/scratch && echo box > /work/scratch/own",
        )
        (tree / "new.txt").unlink()
        gone = dev(
            "exec", *box, "--", "/bin/sh", "-c",
            "test -e /work/new.txt && echo present; cat /work/scratch/own",
        )  # fmt: skip
        assert gone.stdout == "box\n", gone.stdout
        report.check("a_removed_file_leaves_the_box_and_an_excluded_directory_stays")

        def kv(instance):
            return dev(
                "exec", "--instance", instance, "--",
                "/bin/busybox", "wget", "-qO-", "http://kv:8080/value",
            ).stdout  # fmt: skip

        value = kv("suite-box")
        assert len(value.strip()) == 36, value
        dev("fork", "--from", "suite-box", "--count", "2", timeout=1800)
        for copy in ("suite-box/fork-1", "suite-box/fork-2"):
            assert kv(copy) == value, copy
            got = dev("exec", "--instance", copy, "--", "/bin/cat", "/work/scratch/own")
            assert got.stdout == "box\n", (copy, got.stdout)
        dev(
            "exec", "--instance", "suite-box/fork-1", "--",
            "/bin/sh", "-c", "echo fork > /work/scratch/own",
        )  # fmt: skip
        got = dev("exec", *box, "--", "/bin/cat", "/work/scratch/own")
        assert got.stdout == "box\n", got.stdout
        report.check("a_fork_copies_the_box_and_the_service_data_into_projects_below")

        listed = dev("ls").stdout
        assert "suite-box" in listed and "suite-box/fork-2" in listed, listed
        dev("down", *box, "--purge", timeout=600)
        report.check("an_instance_lists_and_purges")
        dev("prebuild", "--rm", timeout=600)
        report.succeed()


if __name__ == "__main__":
    main()
