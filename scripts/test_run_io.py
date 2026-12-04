"""Push code bundles into runs and read the results runs post back."""

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

from cli_session import CliSession
from smoke import prerequisites
from test_templates import terminal

RESOURCES = ["--memory-mib", "128", "--writable-mib", "64", "--egress", "none"]
SHELL = ["--entrypoint", "/bin/busybox", "hello", "--", "sh", "-c"]
# The guest gateway binds shortly after boot, so a fast process retries.
POST = (
    "for i in $(/bin/busybox seq 40); do /bin/busybox wget -q -O /dev/null "
    "--post-file={source} http://127.0.0.1:7377/v1/result && exit 0; "
    "/bin/busybox sleep 0.25; done; exit 9"
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--layout", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="cbu", dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    checks = []
    report = {"ok": False, "checks": checks}

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def run(*argv, expected=0):
        return session.execute(
            "run", "--rm", *RESOURCES, *argv, expected=expected, timeout=180
        )

    try:
        session.start()
        session.command(
            "image", "import", args.layout.resolve(), "--name", "hello", timeout=300
        )
        project = root / "project"
        (project / "lib").mkdir(parents=True)
        (project / "lib/data.txt").write_text("first\n")
        (project / "run.sh").write_text("cat /app/lib/data.txt\n")

        first = session.json("bundle", "push", project)
        again = session.json("bundle", "push", project)
        check("a pushed directory is named by its content", first == again)
        listed = session.json("bundle", "ls")
        check(
            "the daemon lists pushed bundles",
            [value["id"] for value in listed] == [first["id"]],
        )

        result = run("--bundle", f"{first['id']}:/app", *SHELL, "sh /app/run.sh")
        check(
            "a run reads its bundle before the process starts", "first" in result.stdout
        )

        (project / "lib/data.txt").write_text("second\n")
        second = session.json("bundle", "push", project)
        check("a changed directory gets a new identity", second["id"] != first["id"])
        result = run(
            "--bundle", f"{second['id']}:/app", *SHELL, "cat /app/lib/data.txt"
        )
        check("a run sees the bundle it names", "second" in result.stdout)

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
        check(
            "a target whose parent is missing fails the run and names the bundle",
            result.returncode != 0 and second["id"] in result.stdout + result.stderr,
        )

        session.command("bundle", "rm", first["id"])
        result = run("--bundle", f"{first['id']}:/app", *SHELL, "true", expected=None)
        check(
            "a run that names an absent bundle is refused",
            result.returncode != 0 and "capsid bundle push" in result.stderr,
        )
        check(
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
        check(
            "a run posts a result that outlives its process",
            posted.stdout == "answer 42",
        )
        first_attempt = session.inspect("poster")["attempt"]
        posted = session.execute(
            "result", "poster", "--attempt", first_attempt, timeout=60
        )
        check("a result is read by attempt", posted.stdout == "answer 42")
        session.command("rm", "poster", timeout=60)

        session.command(
            "run", "--name", "silent", *RESOURCES, *SHELL, "true", timeout=180
        )
        silent = session.execute("result", "silent", expected=None, timeout=60)
        check(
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
        check(
            "results above 1 MiB are refused",
            large.returncode != 0 and refused.returncode != 0,
        )
        session.command("rm", "large", timeout=60)

        oversized = root / "oversized"
        oversized.mkdir()
        with (oversized / "blob").open("wb") as blob:
            blob.truncate(65 * 1024 * 1024)
        result = session.execute(
            "bundle", "push", oversized, expected=None, timeout=180
        )
        check("bundles above 64 MiB are refused", result.returncode != 0)
        session.wait(lambda: terminal(root), 60)
        report["ok"] = True
    finally:
        session.stop_daemon()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["ok"]:
        shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    sys.exit(main())
