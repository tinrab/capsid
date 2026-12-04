"""Time request-to-command for cold, template, and pool starts of a pulled image."""

import argparse
import concurrent.futures
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from acceptance_process import terminate_owned
from build_python_fixture import REFERENCE
from cli_session import CliSession
from smoke import prerequisites
from test_templates import terminal

REPO = Path(__file__).resolve().parent.parent
COMMAND = ["/usr/local/bin/python3", "-c", "pass"]
RESOURCES = ["--memory-mib", "256", "--writable-mib", "64", "--egress", "none"]
STAGES = ["preparation_started", "files_ready", "vmm_started", "management_ready"]
IDLE = "touch /tmp/ready; while :; do sleep 1; done"


def summary(values):
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "p50": statistics.median(ordered),
        "p95": ordered[min(len(ordered) - 1, round(0.95 * (len(ordered) - 1)))],
        "max": ordered[-1],
    }


def stages(root, attempt):
    timeline = json.loads((root / "attempts" / attempt / "startup.json").read_text())
    if any(timeline.get(name) is None for name in STAGES):
        return None
    values = [timeline[name]["ms"] for name in STAGES]
    return {
        "file_preparation_ms": values[1] - values[0],
        "vmm_start_ms": values[2] - values[1],
        "vmm_to_management_ready_ms": values[3] - values[2],
    }


def owned(root):
    for path in root.glob("*/*/status.json"):
        value = json.loads(path.read_text())
        for record in (
            value.get("supervisor"),
            value.get("runtime", {}).get("process"),
        ):
            if record:
                yield record


class Bench:
    def __init__(self, session):
        self.session = session

    def run(self, source):
        """Start a named instance attached, so the CLI returns when the command exits."""
        name = f"b{uuid.uuid4().hex[:12]}"
        started = time.monotonic()
        self.session.command(
            "run", "--name", name, *RESOURCES, *source, "--", *COMMAND, timeout=300
        )
        seconds = time.monotonic() - started
        instance = self.session.inspect(name)
        sample = {
            "seconds": seconds,
            **(stages(self.session.root, instance["attempt"]) or {}),
        }
        self.session.command("rm", name, timeout=120)
        return sample

    def claim(self, pool):
        started = time.monotonic()
        claim = self.session.json(
            "pool", "claim", pool, "--lease-seconds", "120", "--wait-seconds", "20"
        )
        selection = claim["state"]["selection"]
        self.session.command(
            "exec",
            selection["instance"],
            "--attempt",
            selection["attempt"],
            "--",
            *COMMAND,
            timeout=120,
        )
        seconds = time.monotonic() - started
        self.session.json(
            "pool",
            "release",
            claim["id"],
            "--expected-attempt",
            selection["attempt"],
        )
        return {"seconds": seconds}


def measure(sample, runs, concurrency, before_round=None):
    """Run in rounds of `concurrency` when each round needs fresh capacity."""
    started = time.monotonic()
    samples = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        if before_round is None:
            samples = list(executor.map(lambda _: sample(), range(runs)))
        else:
            for _ in range(max(1, runs // concurrency)):
                before_round()
                samples += executor.map(lambda _: sample(), range(concurrency))
    report = {
        "concurrency": concurrency,
        "wall_seconds": time.monotonic() - started,
        "seconds": summary([value["seconds"] for value in samples]),
    }
    for key in ("file_preparation_ms", "vmm_start_ms", "vmm_to_management_ready_ms"):
        values = [value[key] for value in samples if key in value]
        if values:
            report[key] = summary(values)
    return report


def pool_definition(path, name, template, ready):
    path.write_text(f"""name = "{name}"
template = {json.dumps(template)}
ready = {ready}
max_total = {min(ready * 2, 16)}
lease_ms = 120000
max_lease_ms = 120000
egress = "none"
argv = ["/bin/sh", "-c", {json.dumps(IDLE)}]
[resources]
vcpus = 1
memory_mib = 256
writable_mib = 64
[readiness]
kind = "file"
path = "/tmp/ready"
""")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--image", default=REFERENCE)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=16)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 8, 32])
    parser.add_argument(
        "--cases",
        nargs="+",
        default=["cold", "template", "pool"],
        choices=["cold", "template", "pool"],
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="cb", dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    bench = Bench(session)
    report = {
        "capsid": str(args.capsid),
        "commit": subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=REPO,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip(),
        "cores": os.cpu_count(),
        "runs": args.runs,
        "results": {},
    }
    ok = False
    try:
        session.start()
        # Pull once, so every measured start finds the image prepared.
        started = time.monotonic()
        session.command("pull", args.image, "--json", timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), 60)
        report["pull_seconds"] = time.monotonic() - started
        image = [args.image, "--pull", "never"]
        if "cold" in args.cases:
            report["results"]["cold"] = [
                measure(lambda: bench.run(image), args.runs, concurrency)
                for concurrency in args.concurrency
            ]
        if {"template", "pool"} & set(args.cases):
            session.command(
                "run",
                "-d",
                "--name",
                "source",
                *RESOURCES,
                *image,
                "--",
                "/bin/sh",
                "-c",
                IDLE,
                timeout=300,
            )
            session.wait(
                lambda: session.inspect("source")["observed"]["kind"] == "running", 60
            )
            session.command("stop", "source", timeout=60)
            session.json(
                "template", "create", "python", "--from", "source", timeout=300
            )
            session.command("rm", "source", timeout=60)
        if "template" in args.cases:
            report["results"]["template"] = [
                measure(
                    lambda: bench.run(["--template", "python"]), args.runs, concurrency
                )
                for concurrency in args.concurrency
            ]
        if "pool" in args.cases:
            report["results"]["pool"] = []
            for concurrency in args.concurrency:
                definition = root / "pool.toml"
                pool_definition(
                    definition, f"bench{concurrency}", "python", concurrency
                )
                session.json("pool", "create", definition)

                def filled(concurrency=concurrency):
                    session.wait(
                        lambda: (
                            session.json("pool", "inspect", f"bench{concurrency}")[
                                "counts"
                            ]["ready"]
                            >= concurrency
                        ),
                        300,
                    )

                report["results"]["pool"].append(
                    measure(
                        lambda: bench.claim(f"bench{concurrency}"),
                        args.runs,
                        concurrency,
                        filled,
                    )
                )
                session.command(
                    "pool", "rm", "--force", f"bench{concurrency}", timeout=120
                )
                session.wait(lambda: terminal(root), 120)
        ok = True
    finally:
        report["ok"] = ok
        session.stop_daemon()
        terminate_owned(owned(root))
        (output / "bench.json").write_text(json.dumps(report, indent=2) + "\n")
    shutil.rmtree(root)
    print(json.dumps(report["results"], indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
