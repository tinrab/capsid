#!/usr/bin/env python3
"""Run scheduled functions declared with `@app.function(schedule=...)` in real Firecracker guests.

The suite writes a small project that imports the SDK from `sdk/python`,
deploys it with `app.deploy()` against a disposable daemon, and watches the
controller call the functions: one that is due every few seconds runs again and
again, a slow one with `concurrency = "skip"` drops the slots that come while it
runs, an endless one with `replace` is stopped at each slot, and a redeploy
keeps the schedule and runs the new code.
"""

import os
import subprocess
import sys
import time

from acceptance_arguments import suite_parser
from acceptance_process import terminal
from acceptance_suite import REPO, suite
from cli_session import CliSession

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

JOBS = """
import os
import time

import capsid

# The sandbox imports this module too, where neither variable is set.
app = capsid.App("timer", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")
VERSION = "{version}"


@app.function(image=IMAGE, memory_mib=256, writable_mib=256, schedule="*/5 * * * * *")
def tick():
    print("tick", VERSION, flush=True)
    return VERSION


@app.function(image=IMAGE, memory_mib=256, writable_mib=256, schedule="*/2 * * * * *")
def slow():
    time.sleep(12)


@app.function(
    image=IMAGE,
    memory_mib=256,
    writable_mib=256,
    schedule="*/6 * * * * *",
    concurrency="replace",
)
def endless():
    time.sleep(600)
"""

DEPLOY = """
import jobs

jobs.app.deploy()
print("{}")
"""


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    with suite(args, "csc", image=args.image) as report:
        root, output = report.root, report.directory
        session = CliSession(
            args.capsid.resolve(),
            root,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        project = root / "project"

        def deploy(version):
            (project / "jobs.py").write_text(JOBS.format(version=version))
            (project / "deploy.py").write_text(DEPLOY)
            environment = {
                **os.environ,
                "CAPSID": str(session.capsid),
                "PYTHONPATH": str(REPO / "sdk/python"),
                "TEST_CAPSID_SOCKET": str(session.socket_path),
                "TEST_IMAGE": args.image,
            }
            result = subprocess.run(
                [sys.executable, "deploy.py"],
                cwd=project,
                env=environment,
                capture_output=True,
                text=True,
                timeout=600,
                check=False,
            )
            (output / f"deploy-{version}.log").write_text(result.stdout + result.stderr)
            assert result.returncode == 0, result.stderr[-4000:]

        def inspect(name):
            return session.json("function", "inspect", name)

        def schedule(name):
            return inspect(name)["function"].get("schedule") or {}

        def outcomes(name):
            """How the scheduled calls ended, the latest first."""
            return [
                call["state"]["outcome"]["kind"]
                for call in inspect(name)["calls"]
                if call["state"]["kind"] == "finished"
            ]

        session.start()
        session.command("pull", args.image, timeout=900)
        project.mkdir()

        deploy("v1")
        report.check(
            "deploying a scheduled function doesn't run it",
            schedule("timer-slow").get("started", 0) <= 1,
        )
        started = time.monotonic()
        session.wait(lambda: len(outcomes("timer-tick")) >= 3, 120)
        report["tick_seconds"] = round(time.monotonic() - started, 3)
        calls = inspect("timer-tick")["calls"]
        report.check(
            "a scheduled function is called at its slots",
            set(outcomes("timer-tick")) == {"returned"}
            and all(call["scheduled"] for call in calls),
        )
        state = schedule("timer-tick")
        report.check(
            "inspect shows the last and next slots",
            state["next_slot"] > state["last_slot"],
        )

        session.wait(lambda: schedule("timer-slow").get("skipped", 0) >= 3, 120)
        slow = schedule("timer-slow")
        report["slow"] = slow
        calls = inspect("timer-slow")["calls"]
        report.check(
            "skip drops slots that come while the last call is still going",
            len(calls) == slow["started"]
            and sum(call["state"]["kind"] != "finished" for call in calls) <= 1,
        )
        session.command("function", "rm", "timer-slow")

        session.wait(lambda: len(outcomes("timer-endless")) >= 2, 180)
        report["endless"] = outcomes("timer-endless")
        report.check(
            "replace stops a call that is still going when the next slot comes",
            set(report["endless"]) == {"cancelled"},
        )
        session.command("function", "rm", "timer-endless")

        deploy("v2")

        def latest():
            for call in inspect("timer-tick")["calls"]:
                if call["state"]["kind"] == "finished":
                    return session.command("function", "logs", call["id"], timeout=30)
            return ""

        session.wait(lambda: "tick v2" in latest(), 120)
        report.check(
            "a redeploy keeps the schedule and runs the new code",
            schedule("timer-tick")["started"] > state["started"],
        )

        # The v2 deploy declared `slow` and `endless` again.
        for name in ("timer-tick", "timer-slow", "timer-endless"):
            session.command("function", "rm", name)

        def gone():
            report["remaining"] = session.json("ps")
            return report["remaining"] == [] and session.json("function", "ls") == []

        session.wait(gone, 120)
        session.wait(lambda: terminal(root), 60)
        report.check("no scheduled call outlives its function")
        report.succeed()


if __name__ == "__main__":
    main()
