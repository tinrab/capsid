#!/usr/bin/env python3
"""Images built from Dockerfiles with `capsid build`.

A `FROM scratch` Dockerfile copies the static BusyBox and the files of the
context that `.dockerignore` leaves, and runs steps, one with a build argument,
one that reads a secret, and one that deletes what another wrote; the result runs
as an image and pushes to a registry. A build whose step fails reports BuildKit's
output, of which its record keeps the end, and names nothing. An agent builds one
over MCP from the text of a Dockerfile. A step that an earlier build ran comes
from the cache, under Firecracker even if that build failed. `capsid deploy`
builds the image of a manifest with `build`, and an unchanged context changes
nothing. A build that is left running shows in the list, and stops when cancelled.
No build leaves its sandbox behind. With `--runtime gvisor`, the daemon finds no
KVM.
"""

import os
import re
import shutil
from functools import partial

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession, seal_key
from host_prerequisites import runtime
from mcp_client import Mcp
from node_observer import NodeObserver
from registry_fixture import RegistryFixture

DOCKERFILE = """FROM scratch
COPY busybox /bin/busybox
COPY files /files
ARG GREETING=unset
RUN ["/bin/busybox", "sh", "-c", "echo $GREETING > /greeting"]
RUN --mount=type=secret,id=token ["/bin/busybox", "sh", "-c", "/bin/busybox wc -c < /run/secrets/token > /length"]
RUN ["/bin/busybox", "sh", "-c", "/bin/busybox mkdir /kept && echo > /kept/old"]
RUN ["/bin/busybox", "sh", "-c", "/bin/busybox rm -r /kept && /bin/busybox mkdir /kept && echo > /kept/new"]
ENTRYPOINT ["/bin/busybox", "sh", "-c", "/bin/busybox cat /files/message.txt /greeting /length && /bin/busybox ls /kept /files"]
"""

STEPS = """FROM scratch
COPY busybox /bin/busybox
RUN ["/bin/busybox", "sh", "-c", "echo first-step-ran"]
ARG RESULT
RUN ["/bin/busybox", "sh", "-c", "exit $RESULT"]
"""

NOTE = """FROM scratch
COPY <<EOF /note
written in the Dockerfile
EOF
"""

MISSING = """FROM scratch
COPY absent /
"""

ENDLESS = """FROM scratch
COPY busybox /bin/busybox
RUN ["/bin/busybox", "sleep", "3600"]
"""

MANIFEST = """kind = "service"
name = "greeter"
runtime = "{runtime}"
build = {{ context = "context", secrets = {{ token = "token" }} }}
entrypoint = "/bin/busybox"
argv = ["sleep", "3600"]

[resources]
vcpus = 1
memory_mib = 128
writable_mib = 64
"""

SECRET = "secret-value"


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "runtime")
    args = parser.parse_args()
    busybox = os.environ.get("CAPSID_GUEST_BUSYBOX")
    if not busybox:
        parser.error("enter nix develop to select the pinned static BusyBox")
    missing = partial(runtime, args.runtime)
    with suite(args, requires=missing, runtime=args.runtime) as report:
        registry = RegistryFixture(args.layout)
        report.defer(registry.close)
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=(
                "--registry-http-loopback",
                registry.authority,
                "--seal-file",
                seal_key(args.capsid, report.root / "seal.key"),
            ),
            kvm=args.runtime != "gvisor",
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def sandboxes():
            return [
                instance
                for instance in session.json("ps")
                if instance["spec"]["name"].startswith("build-")
                and instance["observed"]["kind"] != "removed"
            ]

        def build(name, *argv, expected=0, **options):
            built = session.execute(
                "build", context, "-t", name, *argv,
                expected=expected, timeout=900, **options,
            )  # fmt: skip
            report[f"output_{len(outputs)}"] = built.stdout + built.stderr
            outputs.append(built.stderr)
            return built

        outputs = []
        context = report.root / "context"
        (context / "files").mkdir(parents=True)
        shutil.copyfile(busybox, context / "busybox")
        (context / "busybox").chmod(0o755)
        (context / "files/message.txt").write_text("built from a Dockerfile\n")
        (context / "files/left-out.txt").write_text("not sent\n")
        (context / ".dockerignore").write_text("**/left-out*\n")
        (context / "Dockerfile").write_text(DOCKERFILE)

        session.start()
        reference = f"{registry.authority}/team/built:v1"
        options = ("--build-arg", "GREETING=hello", "--secret", "token")
        refused = build("built", *options, expected=None)
        report.check(
            "a build with a secret that the project lacks is refused",
            refused.returncode != 0 and not session.json("image", "builds"),
        )
        session.json("secret", "put", "token", input=SECRET)
        built = build("built", *options, "--push", reference)
        ran = session.execute(
            "run", "--rm", "--memory-mib", 128, "--writable-mib", 64,
            "--egress", "none", "built",
        )  # fmt: skip
        report.check(
            "a FROM scratch build runs its steps and names an image that runs",
            built.stdout.startswith("built@1\n")
            and ran.stdout
            == f"built from a Dockerfile\nhello\n{len(SECRET)}\n"
            "/files:\nmessage.txt\n\n/kept:\nnew\n",
        )
        report.check(
            "a build pushes the image when asked",
            "team/built:v1" in registry.tags,
        )
        session.wait(lambda: not sandboxes(), 120)
        report.check("a passed build removes its sandbox")

        # gVisor has only the cache of builds that passed.
        first = "0" if args.runtime == "gvisor" else "3"
        outcomes = [
            build(
                "steps", "-f", "-", "--build-arg", f"RESULT={result}",
                expected=None, input=STEPS,
            )
            for result in (first, "00")
        ]  # fmt: skip
        ran = re.compile(r"^#\d+ [\d.]+ first-step-ran$", re.MULTILINE)
        report.check(
            "a build doesn't run a step again that an earlier one ran",
            ran.search(outcomes[0].stderr)
            and not ran.search(outcomes[1].stderr)
            and outcomes[1].returncode == 0,
        )
        failed = build("broken", "-f", "-", "--build-arg", "RESULT=3",
                       expected=None, input=STEPS)  # fmt: skip
        report.check(
            "a failed build reports BuildKit's output and names nothing",
            failed.returncode != 0
            and "exit code: 3" in failed.stderr
            and session.json("image", "inspect", "broken", expected=None) is None,
        )
        ended = next(
            build["state"]
            for build in session.json("image", "builds")
            if build["request"]["name"] == "broken"
        )
        report.check(
            "the record of a failed build keeps the end of the output",
            ended["category"] == "invalid_input"
            and "exit code: 3" in ended["reason"]
            and "Dockerfile:" in ended["output"],
        )

        with (report.directory / "mcp.log").open("wb") as log:
            agent = Mcp(session, log, "--egress", "public")
        report.defer(agent.process.kill)
        agent.initialize()
        made = agent.answer("image_build", dockerfile=NOTE, name="agent-note")
        broken, _ = agent.call("image_build", dockerfile=MISSING, name="agent-note")
        others, _ = agent.call("image_build", dockerfile=NOTE, name="built")
        agent.close()
        report.check(
            "an agent builds an image from a Dockerfile, and reads why one doesn't build",
            made == {"image": "agent-note@1"}
            and broken["failure"] == "invalid_input"
            and "/absent" in broken["reason"]
            and others["failure"] == "permission_denied",
        )

        manifest = report.root / "greeter.toml"
        manifest.write_text(MANIFEST.format(runtime=args.runtime))

        def deployed(*argv):
            result = session.json("deploy", manifest, *argv, timeout=900)
            return result["workload"]["revision"] if not argv else result["action"]

        def newest():
            return session.json("image", "inspect", "greeter")["version"]["number"]

        first = deployed()
        unchanged = (deployed(), deployed("--plan"), newest())
        # Of the same size, since that is all BuildKit sees of a file from a dataset.
        (context / "files/message.txt").write_text("BUILT FROM A DOCKERFILE\n")
        changed = (deployed(), newest())
        report.check(
            "a deploy builds the manifest's image, and does nothing for the same files",
            unchanged == (first, "unchanged", 1)
            and changed[0] != first
            and changed[1] == 2,
        )
        session.execute("workload", "rm", "greeter", timeout=120)

        (context / "Endless.dockerfile").write_text(ENDLESS)
        started = build(
            "endless", "-f", context / "Endless.dockerfile", "--detach"
        ).stdout.strip()

        def state():
            builds = session.json("image", "builds")
            return next(
                build["state"]["kind"]
                for build in builds
                if build["request"]["request_id"] == started
            )

        session.wait(lambda: state() == "running" and sandboxes(), 120)
        session.execute("image", "cancel-build", started)
        session.wait(lambda: state() == "cancelled" and not sandboxes(), 120)
        report.check("a build that was cancelled stops and removes its sandbox")
        report.succeed()


if __name__ == "__main__":
    main()
