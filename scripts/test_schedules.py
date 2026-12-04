#!/usr/bin/env python3
"""Run scheduled jobs declared with `@app.function(schedule=...)` in real Firecracker guests.

The suite writes a small project that imports the SDK from `sdk/python`,
deploys it with `app.deploy()` against a disposable daemon, and watches the
controller start runs: a job due every few seconds runs again and again, a
slow job with `concurrency = "skip"` drops the slots that come while it runs,
an endless one with `replace` is stopped at each slot,
`capsid workload retry` starts a run at once, and a redeploy replaces the job
and runs the new code.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from cli_session import CliSession
from smoke import prerequisites
from test_templates import terminal

REPO = Path(__file__).resolve().parent.parent
PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"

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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--image", default=f"docker.io/library/python:{PYTHON}-slim")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="csc", dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    checks = []
    report = {"ok": False, "checks": checks, "image": args.image}
    project = root / "project"

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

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

    def schedule(name):
        return session.json("workload", "inspect", name)["workload"].get("schedule")

    def runs(name):
        return session.json("workload", "runs", name)

    def finished(run):
        return run["state"]["kind"] == "finished"

    def logs(name):
        replicas = session.json("workload", "inspect", name)["replicas"]
        instance = replicas[0]["instance"]
        return session.command("logs", instance["id"], timeout=30) if instance else ""

    try:
        session.start()
        session.command("pull", args.image, timeout=900)
        project.mkdir()

        deploy("v1")
        started = time.monotonic()
        session.wait(lambda: (schedule("timer-tick") or {}).get("started", 0) >= 2, 120)
        report["tick_seconds"] = round(time.monotonic() - started, 3)
        session.wait(lambda: all(finished(run) for run in runs("timer-tick")), 60)
        tick_runs = runs("timer-tick")
        report["tick_runs"] = len(tick_runs)
        check(
            "a scheduled job runs at its slots after the deploy run",
            len(tick_runs) >= 3
            and all(run["state"]["result"]["kind"] == "exited" for run in tick_runs),
        )
        state = schedule("timer-tick")
        check(
            "inspect shows the last and next slots",
            state["next_slot"] > state["last_slot"],
        )

        session.wait(lambda: (schedule("timer-slow") or {}).get("skipped", 0) >= 3, 120)
        slow = schedule("timer-slow")
        report["slow"] = slow
        check(
            "skip drops slots that come while the last run is still going",
            slow["skipped"] >= 3 and len(runs("timer-slow")) <= slow["started"] + 1,
        )

        session.command("workload", "rm", "timer-slow", timeout=120)

        session.wait(
            lambda: (schedule("timer-endless") or {}).get("started", 0) >= 2, 180
        )
        endless = runs("timer-endless")
        report["endless"] = [run["state"] for run in endless]
        check(
            "replace stops a run that is still going when the next slot comes",
            len(endless) >= 3
            and all(finished(run) for run in endless[:-1])
            and not any(
                finished(run) and run["state"]["result"]["kind"] == "exited"
                for run in endless
            ),
        )
        session.command("workload", "rm", "timer-endless", timeout=120)
        session.wait(lambda: finished(runs("timer-tick")[-1]), 60)
        before = len(runs("timer-tick"))
        session.command("workload", "retry", "timer-tick", "--detach", timeout=60)
        check(
            "capsid workload retry starts a run at once",
            len(runs("timer-tick")) == before + 1,
        )

        deploy("v2")
        session.wait(lambda: "tick v2" in logs("timer-tick"), 120)
        check("a redeploy replaces the job and runs the new code")

        # The v2 deploy declared `slow` and `endless` again.
        session.command("workload", "rm", "timer-tick", timeout=120)
        session.command("workload", "rm", "timer-slow", timeout=120)
        session.command("workload", "rm", "timer-endless", timeout=120)

        def gone():
            report["remaining"] = session.json("ps")
            report["workloads"] = session.json("workload", "ls")
            return report["remaining"] == []

        session.wait(gone, 120)
        session.wait(lambda: terminal(root), 60)
        check("no scheduled job outlives the suite")
        report["ok"] = True
    finally:
        session.stop_daemon()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        if report["ok"]:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    sys.exit(main())
