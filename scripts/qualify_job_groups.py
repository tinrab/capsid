#!/usr/bin/env python3
"""Build one candidate and qualify grouped jobs plus affected local regressions."""

import argparse
import json
import subprocess
import sys
import traceback
from pathlib import Path

from guest_images import digest
from qualify_outbound import source_identity

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--postgres-layout", type=Path, required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {
        "result": "running",
        "scope": "local diagnostic testing on one Linux kernel",
        "source_sha256": source_identity(),
        "driver_sha256": digest(Path(__file__)),
        "steps": [],
    }

    def save():
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    def run(label, argv, expected=0):
        entry = {"name": label, "command": list(map(str, argv)), "result": "running"}
        report["steps"].append(entry)
        save()
        print(f"RUN: {label}", flush=True)
        with (output / f"{label}.log").open("wb") as log:
            result = subprocess.run(
                entry["command"], cwd=REPO, stdout=log, stderr=subprocess.STDOUT
            )
        entry["exit_code"] = result.returncode
        entry["result"] = "failed"
        save()
        recorded = json.loads((output / label / "report.json").read_bytes())
        if expected:
            assert result.returncode == expected
            assert (
                recorded["result"] == "failed"
                and "injected driver failure with four live and 36 queued jobs"
                in recorded["error"]
            )
            assert (
                recorded["cleanup"]["errors"]
                == recorded["cleanup"]["forced_processes"]
                == []
            )
            assert recorded["observations"]["error"] is None
            assert max(recorded["observations"]["peak_application_vms"].values()) == 4
        else:
            assert result.returncode == 0 and recorded["result"] in {
                "pass",
                "diagnostic_pass",
            }
        if "cell_sha256" in report:
            assert recorded["cell_sha256"] == report["cell_sha256"]
        entry["checks"] = recorded.get("checks", [])
        entry["result"] = "pass"
        save()
        print(f"PASS: {label}", flush=True)
        return recorded

    try:
        base = run(
            "outbound",
            [
                "just",
                "qualify-outbound",
                output / "outbound",
                args.postgres_layout.resolve(strict=True),
            ],
        )
        report["cell_sha256"] = base["cell_sha256"]
        cell = output / "outbound/bin/cell"
        assets = output / "outbound/assets/builder.json"
        layout = output / "outbound/hello-oci"
        common = ["--cell", cell, "--assets", assets]
        for label, script, extra in (
            ("jobs", "test_jobs.py", ["--diagnostic-unjailed"]),
            ("scaling", "test_scaling.py", ["--diagnostic-unjailed"]),
            (
                "drain",
                "test_node_drain.py",
                ["--diagnostic-unjailed", "--layout", layout],
            ),
            ("groups", "test_job_groups.py", ["--layout", layout]),
            (
                "injected-cleanup",
                "test_job_groups.py",
                ["--layout", layout, "--case", "core", "--inject-failure"],
            ),
        ):
            run(
                label,
                [
                    "uv",
                    "run",
                    "--no-project",
                    "--python",
                    sys.executable,
                    REPO / "scripts" / script,
                    *common,
                    *extra,
                    "--report-dir",
                    output / label,
                ],
                expected=1 if label == "injected-cleanup" else 0,
            )
        assert source_identity() == report["source_sha256"], (
            "source changed during qualification"
        )
        report["result"] = "pass"
    except (Exception, KeyboardInterrupt):
        report["result"] = "failed"
        report["error"] = traceback.format_exc()
        raise
    finally:
        save()
    return 0


if __name__ == "__main__":
    sys.exit(main())
