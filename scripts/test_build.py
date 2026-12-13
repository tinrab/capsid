#!/usr/bin/env python3
"""Images built from Dockerfiles with `capsid build`.

A `FROM scratch` Dockerfile copies the static BusyBox and a file from the
context, runs a step with a build argument, and builds in a sandbox of the
project; the result runs as an image and pushes to a registry. A Dockerfile
whose step fails reports BuildKit's output and imports nothing. Neither build
leaves its sandbox behind.
"""

import os
import shutil

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from registry_fixture import RegistryFixture

DOCKERFILE = """FROM scratch
COPY busybox /bin/busybox
COPY message.txt /message.txt
ARG GREETING=unset
RUN ["/bin/busybox", "sh", "-c", "echo $GREETING > /greeting"]
ENTRYPOINT ["/bin/busybox", "cat", "/message.txt", "/greeting"]
"""

FAILING = """FROM scratch
COPY busybox /bin/busybox
RUN ["/bin/busybox", "sh", "-c", "echo step-output-marker; exit 3"]
"""


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    args = parser.parse_args()
    busybox = os.environ.get("CAPSID_GUEST_BUSYBOX")
    if not busybox:
        parser.error("enter nix develop to select the pinned static BusyBox")
    with suite(args, "capsid-b-") as report:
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

        def builds():
            return [
                instance
                for instance in session.json("ps")
                if instance["name"].startswith("build-")
                and instance["observed"]["kind"] != "removed"
            ]

        context = base / "context"
        context.mkdir()
        shutil.copyfile(busybox, context / "busybox")
        (context / "busybox").chmod(0o755)
        (context / "message.txt").write_text("built from a Dockerfile\n")
        (context / "Dockerfile").write_text(DOCKERFILE)
        (context / "Failing.dockerfile").write_text(FAILING)

        session.start()
        reference = f"{registry.authority}/team/built:v1"
        built = session.execute(
            "build", context, "-t", "built", "--build-arg", "GREETING=hello",
            "--push", reference,
            timeout=900,
        )  # fmt: skip
        report["build_output"] = built.stdout + built.stderr
        ran = session.execute(
            "run", "--rm", "--memory-mib", 128, "--writable-mib", 64,
            "--egress", "none", "built",
            timeout=300,
        )  # fmt: skip
        report.check(
            "a FROM scratch build runs its steps and imports an image that runs",
            ran.stdout == "built from a Dockerfile\nhello\n",
        )
        report.check(
            "a build pushes the image when asked",
            "team/built:v1" in registry.tags,
        )
        session.wait(lambda: not builds(), 120)
        report.check("a passed build removes its sandbox")

        failed = session.execute(
            "build", context, "-t", "broken", "-f", "Failing.dockerfile",
            expected=None, timeout=900,
        )  # fmt: skip
        report["failed_build_output"] = failed.stdout + failed.stderr
        report.check(
            "a failed build reports BuildKit's output and imports nothing",
            failed.returncode != 0
            and "step-output-marker" in failed.stdout + failed.stderr
            and session.execute("image", "inspect", "broken", expected=None).returncode
            != 0,
        )
        session.wait(lambda: not builds(), 120)
        report.check("a failed build removes its sandbox")
        report.succeed()


if __name__ == "__main__":
    main()
