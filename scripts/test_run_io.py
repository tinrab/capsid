#!/usr/bin/env python3
"""Import code bundles into runs, move them through a registry, and read the
results runs post back."""

import json

from acceptance_arguments import suite_parser
from acceptance_process import terminal
from acceptance_suite import suite
from cli_session import CliSession
from registry_fixture import RegistryFixture

RESOURCES = ["--memory-mib", "128", "--writable-mib", "64", "--egress", "none"]
SHELL = ["--entrypoint", "/bin/busybox", "hello", "--", "sh", "-c"]
# The guest gateway binds shortly after boot, so a fast process retries.
POST = (
    "for i in $(/bin/busybox seq 40); do /bin/busybox wget -q -O /dev/null "
    "--post-file={source} http://127.0.0.1:7377/v1/result && exit 0; "
    "/bin/busybox sleep 0.25; done; exit 9"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "cbu") as report:
        root = report.root
        registry = RegistryFixture(args.layout)
        report.defer(registry.close)
        session = CliSession(
            args.capsid.resolve(),
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=["--registry-http-loopback", registry.authority],
        )
        report.defer(session.stop_daemon)

        def run(*argv, expected=0):
            return session.execute(
                "run", "--rm", *RESOURCES, *argv, expected=expected, timeout=180
            )

        session.start()
        session.command(
            "image", "import", args.layout.resolve(), "--name", "hello", timeout=300
        )
        project = root / "project"
        (project / "lib").mkdir(parents=True)
        (project / "lib/data.txt").write_text("first\n")
        (project / "run.sh").write_text("cat /app/lib/data.txt\n")

        first = session.json("bundle", "import", project)
        again = session.json("bundle", "import", project)
        report.check("a pushed directory is named by its content", first == again)
        listed = session.json("bundle", "ls")
        report.check(
            "the daemon lists pushed bundles",
            [value["id"] for value in listed] == [first["id"]],
        )

        result = run("--bundle", f"{first['id']}:/app", *SHELL, "sh /app/run.sh")
        report.check(
            "a run reads its bundle before the process starts", "first" in result.stdout
        )

        (project / "lib/data.txt").write_text("second\n")
        second = session.json("bundle", "import", project)
        report.check(
            "a changed directory gets a new identity", second["id"] != first["id"]
        )
        result = run(
            "--bundle", f"{second['id']}:/app", *SHELL, "cat /app/lib/data.txt"
        )
        report.check("a run sees the bundle it names", "second" in result.stdout)

        result = run(
            "--bundle",
            f"{first['id']}:/app",
            "--bundle",
            f"{second['id']}:/srv/code",
            *SHELL,
            "cat /app/lib/data.txt /srv/code/lib/data.txt",
            expected=None,
        )
        report["missing_parent"] = result.stdout + result.stderr
        report.check(
            "a target whose parent is missing fails the run and names the bundle",
            result.returncode != 0 and second["id"] in result.stdout + result.stderr,
        )

        reference = f"{registry.authority}/team/code:v1"
        pushed = session.json("bundle", "push", first["id"], reference, timeout=120)
        manifest = json.loads(registry.blobs[pushed["manifest"]])
        report["pushed_manifest"] = manifest
        report.check(
            "a bundle pushes as an artifact whose one layer is the bundle",
            registry.tags["team/code:v1"] == pushed["manifest"]
            and manifest["artifactType"] == "application/vnd.capsid.bundle.v1"
            and [layer["digest"] for layer in manifest["layers"]] == [first["id"]],
        )
        session.command("bundle", "rm", first["id"])
        pulled = session.json("bundle", "pull", reference, timeout=120)
        result = run("--bundle", f"{pulled['id']}:/app", *SHELL, "sh /app/run.sh")
        report.check(
            "a bundle pulled back after removal keeps its ID and content",
            pulled["id"] == first["id"] and "first" in result.stdout,
        )
        image = session.execute("pull", reference, expected=None, timeout=120)
        report["image_pull_of_bundle"] = image.stdout + image.stderr
        report.check(
            "an image pull of a bundle names the command that takes it",
            image.returncode != 0
            and "capsid bundle pull" in image.stdout + image.stderr,
        )

        session.command("bundle", "rm", first["id"])
        result = run("--bundle", f"{first['id']}:/app", *SHELL, "true", expected=None)
        report.check(
            "a run that names an absent bundle is refused",
            result.returncode != 0 and "capsid bundle import" in result.stderr,
        )
        report.check(
            "removed bundles leave the list",
            [value["id"] for value in session.json("bundle", "ls")] == [second["id"]],
        )

        session.command(
            "run",
            "--name",
            "poster",
            *RESOURCES,
            *SHELL,
            "printf 'answer 42' > /tmp/out; " + POST.format(source="/tmp/out"),
            timeout=180,
        )
        posted = session.execute("result", "poster", timeout=60)
        report.check(
            "a run posts a result that outlives its process",
            posted.stdout == "answer 42",
        )
        first_attempt = session.inspect("poster")["attempt"]
        posted = session.execute(
            "result", "poster", "--attempt", first_attempt, timeout=60
        )
        report.check("a result is read by attempt", posted.stdout == "answer 42")
        session.command("rm", "poster", timeout=60)

        session.command(
            "run", "--name", "silent", *RESOURCES, *SHELL, "true", timeout=180
        )
        silent = session.execute("result", "silent", expected=None, timeout=60)
        report.check(
            "an attempt that posted nothing has no result",
            silent.returncode != 0 and "posted no result" in silent.stderr,
        )
        session.command("rm", "silent", timeout=60)

        large = session.execute(
            "run",
            "--name",
            "large",
            *RESOURCES,
            *SHELL,
            "/bin/busybox yes | /bin/busybox head -c 1048577 > /tmp/out; "
            + POST.format(source="/tmp/out"),
            expected=None,
            timeout=180,
        )
        refused = session.execute("result", "large", expected=None, timeout=60)
        report.check(
            "results above 1 MiB are refused",
            large.returncode != 0 and refused.returncode != 0,
        )
        session.command("rm", "large", timeout=60)

        oversized = root / "oversized"
        oversized.mkdir()
        with (oversized / "blob").open("wb") as blob:
            blob.truncate(65 * 1024 * 1024)
        result = session.execute(
            "bundle", "import", oversized, expected=None, timeout=180
        )
        report.check("bundles above 64 MiB are refused", result.returncode != 0)
        session.wait(lambda: terminal(root), 60)
        report.succeed()


if __name__ == "__main__":
    main()
