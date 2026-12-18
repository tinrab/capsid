#!/usr/bin/env python3
"""Publish versions of datasets and read them from sandboxes on two workers.

The suite uploads a directory, mounts it read-only in many gVisor sandboxes on one
copy, writes a new version from a sandbox, and checks which version later ones get.
A gVisor sandbox changes a writable version through an overlay and writes a new
version inside it, without the capability to mount.
A Firecracker VM reads a version from its disk, writes the next, and `dataset get`
downloads it. It also checks limits, sharing with projects below, and a worker
killed while it copies.

Requires `runsc` and KVM.
"""

import hashlib
import os
from concurrent.futures import ThreadPoolExecutor

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from host_prerequisites import runsc

LARGE_MIB = 256
READERS = 20

CAP_SYS_ADMIN = 21


def main():
    args = suite_parser(__doc__, "capsid", "assets", "layout").parse_args()
    with suite(args, "capsid-ds-", requires=runsc) as report:
        root = report.root
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        assets = args.assets.resolve()
        session = CliSession(
            args.capsid.resolve(), state, report.directory, assets, worker=False
        )
        cluster = Cluster(report, session, 2, cpus=None)

        def start(index):
            return cluster.start(index, arguments=["--guest-assets", assets])

        def run(*argv, script, project=None, expected=0, timeout=120):
            scope = ["--project", project] if project else []
            return session.execute(
                *scope, "run", "--rm", "--runtime", "gvisor", "--memory-mib", "128",
                "--writable-mib", "64", *argv, "--entrypoint", "/bin/busybox", "base",
                "--", "sh", "-c", script, expected=expected, timeout=timeout,
            )  # fmt: skip

        def newest(name):
            return session.json("dataset", "inspect", name)["dataset"]["newest"]

        def trees(index):
            return list((cluster.workers[index].root / "datasets").glob("*/trees/*"))

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index in range(2):
            cluster.join(index)
            start(index)
        first, second = cluster.nodes
        for runtime in ["gvisor", "firecracker"]:
            session.command(
                "image",
                "import",
                "--runtime",
                runtime,
                args.layout.resolve(),
                "--name",
                "base",
                timeout=600,
            )

        # A model as Hugging Face keeps it: content, and links to it.
        model = root / "model"
        (model / "blobs").mkdir(parents=True)
        (model / "blobs" / "one").write_text("first weights\n")
        (model / "weights").symlink_to("blobs/one")
        (model / "empty").touch()
        session.command("dataset", "create", "weights")
        session.refused(
            "run",
            "--runtime",
            "gvisor",
            "--dataset",
            "weights=/m",
            "base",
            contains="no version",
        )
        put = session.json("dataset", "put", "weights", model)
        assert put["number"] == 1, put
        again = session.json("dataset", "put", "weights", model)
        assert again["number"] == 1, again
        report.check("an_upload_becomes_a_version_and_the_same_files_do_not_again")

        (root / "secret").write_text("not yours")
        (model / "outside").symlink_to("../secret")
        session.refused(
            "dataset", "put", "weights", model, contains="not in the dataset"
        )
        (model / "outside").unlink()
        report.check("a_link_that_leads_outside_is_refused")

        read = run("--node", first, "--dataset", "weights=/m", script="cat /m/weights")
        assert read.stdout == "first weights\n", read
        write = run(
            "--node",
            first,
            "--dataset",
            "weights=/m",
            script="echo x > /m/weights",
            expected=None,
        )
        assert write.returncode != 0, write
        read = run("--node", first, "--dataset", "weights=/m", script="cat /m/weights")
        assert read.stdout == "first weights\n", read
        report.check("a_sandbox_reads_a_version_and_cannot_change_it")

        with ThreadPoolExecutor(READERS) as pool:
            answers = list(
                pool.map(
                    lambda _: run(
                        "--node", first, "--cpus", "1", "--dataset", "weights=/m",
                        script="cat /m/weights; sleep 2", timeout=300,
                    ).stdout,
                    range(READERS),
                )
            )  # fmt: skip
        assert answers == ["first weights\n"] * READERS, answers
        assert len(trees(0)) == 1 and not trees(1), (trees(0), trees(1))
        report.check("many_sandboxes_read_one_copy")

        run(
            "--dataset", "weights:new=/out", "--dataset", "weights:1=/in",
            script="/bin/busybox cp /in/blobs/one /out/old && echo second weights > /out/weights",
        )  # fmt: skip
        session.wait(lambda: newest("weights") == 2, timeout=60)
        read = run("--dataset", "weights=/m", script="cat /m/old /m/weights")
        assert read.stdout == "first weights\nsecond weights\n", read
        read = run("--dataset", "weights:1=/m", script="cat /m/weights")
        assert read.stdout == "first weights\n", read
        report.check("a_sandbox_that_ends_well_publishes_what_it_wrote")

        failed = run(
            "--dataset",
            "weights:new=/out",
            script="echo bad > /out/weights; exit 3",
            expected=None,
        )
        assert failed.returncode == 3, failed
        outputs = [worker.root / "dataset-outputs" for worker in cluster.workers]
        session.wait(
            lambda: not any(list(path.glob("*.json")) for path in outputs), timeout=60
        )
        assert newest("weights") == 2
        report.check("a_sandbox_that_fails_publishes_nothing")

        session.command(
            "run", "-d", "--name", "reader", "--runtime", "gvisor", "--memory-mib", "128",
            "--writable-mib", "64", "--dataset", "weights:1=/m", "--entrypoint", "/bin/busybox",
            "base", "--", "sleep", "3600", timeout=120,
        )  # fmt: skip
        session.refused("dataset", "rm", "weights", contains="reader")
        session.refused("dataset", "rm", "weights", "--version", "1", contains="reader")
        session.command("stop", "reader", timeout=60)
        session.command("rm", "reader", timeout=60)
        report.check("a_version_in_use_is_kept")

        session.command("project", "create", "team")
        session.command("project", "create", "team/app")
        session.command("project", "create", "other")
        session.command("--project", "team", "dataset", "create", "shared")
        session.command("--project", "team", "dataset", "put", "shared", model)
        mount = ["run", "--runtime", "gvisor", "--dataset", "shared=/m", "base"]
        before = session.execute("--project", "team/app", *mount, expected=None)
        assert before.returncode != 0 and "shared" in before.stderr, before
        session.command(
            "--project", "team", "dataset", "share", "shared", "--with", "subtree"
        )
        for project, allowed in [("team/app", True), ("other", False)]:
            found = session.execute(
                "--project", project, "dataset", "inspect", "shared", expected=None
            )
            assert found.returncode != 0, (project, found)
            outcome = session.execute(
                "--project", project, *mount, expected=None, timeout=120
            )
            told = "shared" in outcome.stderr and "dataset" in outcome.stderr
            assert told != allowed, (project, outcome)
        report.check("only_projects_below_mount_a_shared_dataset")

        vm = session.execute(
            "run", "--rm", "--memory-mib", "256", "--dataset", "weights:2=/in",
            "--dataset", "weights:new=/out", "--entrypoint", "/bin/busybox", "base", "--",
            "sh", "-c",
            "cat /in/weights; ! touch /in/x 2>/dev/null && set -- $(ls -ln /in/weights) && echo $3"
            " && mkdir /out/vm && echo third weights > /out/vm/weights"
            " && /bin/busybox ln -s vm/weights /out/weights",
            timeout=300,
        )  # fmt: skip
        assert vm.stdout == "second weights\n0\n", vm
        session.wait(lambda: newest("weights") == 3, timeout=60)
        fetched = root / "fetched"
        (fetched / "stale").mkdir(parents=True)
        got = session.json("dataset", "get", "weights", fetched, "--delete")
        assert got["version"] == 3 and got["removed"] == 1, got
        assert (fetched / "weights").read_text() == "third weights\n"
        assert (fetched / "weights").is_symlink()
        again = session.json("dataset", "get", "weights", fetched)
        assert again["fetched"] == 0 and again["kept"] == 1, again
        report.check("a_vm_reads_a_version_writes_the_next_and_it_downloads")

        # The agent mounts the overlay with a capability the application lacks.
        writable = run(
            "--dataset", "weights:3=/w:rw", "--dataset", "weights:new=/w/out",
            script="cat /w/weights && echo changed > /w/weights && echo note > /w/out/note"
            " && /bin/busybox grep CapEff /proc/self/status"
            " && ! /bin/busybox mount -t tmpfs none /w 2>/dev/null",
        )  # fmt: skip
        lines = writable.stdout.split("\n")
        assert lines[0] == "third weights", writable
        assert not int(lines[1].split()[1], 16) & 1 << CAP_SYS_ADMIN, writable
        session.wait(lambda: newest("weights") == 4, timeout=60)
        read = run("--dataset", "weights:3=/m", script="cat /m/weights")
        assert read.stdout == "third weights\n", read
        read = run("--dataset", "weights:4=/m", script="cat /m/note")
        assert read.stdout == "note\n", read
        report.check("a_sandbox_changes_a_writable_version_without_changing_it")

        large = root / "large"
        large.mkdir()
        digest = hashlib.sha256()
        with (large / "weights").open("wb") as file:
            for _ in range(LARGE_MIB):
                block = os.urandom(1024 * 1024)
                digest.update(block)
                file.write(block)
        session.command("dataset", "create", "large")
        session.command("dataset", "put", "large", large, timeout=300)
        with ThreadPoolExecutor(1) as pool:
            summed = pool.submit(
                run, "--node", second, "--dataset", "large=/m",
                script="/bin/busybox sha256sum /m/weights", timeout=300,
            )  # fmt: skip
            objects = cluster.workers[1].root / "datasets"

            def copying():
                return [
                    part
                    for part in objects.glob("*/objects/*.partial")
                    if part.stat().st_size
                ]

            partial = session.wait(copying, timeout=60, interval=0.01)[0]
            cluster.workers[1].daemon.kill()
            cluster.workers[1].daemon.wait()
            held = partial.stat().st_size
            assert 0 < held < LARGE_MIB * 1024 * 1024, held
            start(1)
            answer = summed.result()
        assert answer.stdout.split()[0] == digest.hexdigest(), answer
        report.check("a_copy_goes_on_after_its_worker_was_killed")
        report.succeed()


if __name__ == "__main__":
    main()
