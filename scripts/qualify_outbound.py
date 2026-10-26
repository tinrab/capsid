#!/usr/bin/env python3
"""Build and qualify outbound workers and local regressions without release archives.

Run inside nix develop. PostgreSQL must be supplied as the pinned OCI layout used
by the private-network fixture. All network tests own disposable namespaces.
"""

import argparse
import json
import shutil
import subprocess
import sys
import traceback
from pathlib import Path

from guest_images import digest
from test_private_network import POSTGRES

REPO = Path(__file__).resolve().parent.parent


def source_identity():
    listed = (
        subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=REPO,
            capture_output=True,
            check=True,
        )
        .stdout.decode()
        .split("\0")
    )
    return {
        name: digest(REPO / name)
        for name in sorted(listed)
        if name
        and (REPO / name).is_file()
        and (
            Path(name).suffix in {".rs", ".py", ".toml", ".lock", ".nix"}
            or name in {"justfile", "guest/init", "guest/builder-init"}
        )
        and Path(name).parts[0] not in {"experiments", ".artifacts"}
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--postgres-layout", type=Path, required=True)
    args = parser.parse_args()
    output, postgres = (
        args.report_dir.resolve(),
        args.postgres_layout.resolve(strict=True),
    )
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    index = json.loads((postgres / "index.json").read_bytes())
    assert index["manifests"][0]["digest"] == POSTGRES, (
        "select the pinned PostgreSQL fixture"
    )
    report = {
        "result": "running",
        "scope": "local diagnostic qualification on one Linux kernel",
        "driver_sha256": digest(Path(__file__)),
        "source_sha256": source_identity(),
        "postgres_manifest": POSTGRES,
        "steps": [],
    }

    def save():
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    def run(label, argv, runtime=None):
        argv = list(map(str, argv))
        entry = {"name": label, "command": argv, "result": "running"}
        report["steps"].append(entry)
        save()
        print(f"RUN: {label}", flush=True)
        with (output / f"{label}.log").open("wb") as log:
            result = subprocess.run(
                argv, cwd=REPO, stdout=log, stderr=subprocess.STDOUT
            )
        entry["exit_code"] = result.returncode
        entry["result"] = "pass" if result.returncode == 0 else "failed"
        if runtime is not None:
            path = output / runtime / "report.json"
            entry["report"] = str(path)
            if path.exists():
                recorded = json.loads(path.read_bytes())
                entry["checks"] = recorded.get("checks", [])
                if recorded["result"] not in {"pass", "diagnostic_pass"}:
                    entry["result"] = "failed"
                expected = (
                    report["faults_sha256"]
                    if label.endswith("faults")
                    else report["cell_sha256"]
                )
                if recorded.get("cell_sha256") != expected:
                    entry["result"] = "failed"
                    entry["error"] = "runtime report used a different executable"
            else:
                entry["result"] = "failed"
                entry["error"] = "runtime report is missing"
        save()
        if entry["result"] != "pass":
            raise RuntimeError(f"{label} failed; inspect {output / (label + '.log')}")
        print(f"PASS: {label}", flush=True)

    def python(label, script, *arguments, runtime=None):
        run(
            label,
            [
                "uv",
                "run",
                "--no-project",
                "--python",
                sys.executable,
                REPO / "scripts" / script,
                *arguments,
            ],
            runtime,
        )

    try:
        run("source", ["just", "verify"])
        run(
            "build-faults",
            [
                "just",
                "build",
                "--package",
                "cell-cli",
                "--features",
                "fault-injection",
                "--target-dir",
                "target/faults",
            ],
        )
        binaries = output / "bin"
        binaries.mkdir(mode=0o700)
        cell, faults = binaries / "cell", binaries / "cell-faults"
        for source, target in (
            (REPO / "target/debug/cell", cell),
            (REPO / "target/faults/debug/cell", faults),
        ):
            shutil.copyfile(source, target)
            target.chmod(0o700)
        report.update(cell_sha256=digest(cell), faults_sha256=digest(faults))
        assets, prepared, layout = (
            output / "assets",
            output / "hello",
            output / "api-oci",
        )
        python("build-guests", "build_builder.py", "--output", assets)
        python("build-hello", "build_fixture.py", "--output", prepared)
        python(
            "build-api",
            "build_oci_fixture.py",
            "--mode",
            "private-network",
            "--output",
            layout,
        )
        hello_layout = output / "hello-oci"
        python("build-oci-hello", "build_oci_fixture.py", "--output", hello_layout)
        assets = assets / "builder.json"
        prepared = prepared / "prepared.json"
        report.update(
            guest_assets=json.loads(assets.read_bytes()),
            prepared_sha256=digest(prepared),
        )
        save()
        common = ["--cell", cell, "--assets", assets]
        private = [*common, "--layout", layout, "--postgres-layout", postgres]
        cases = [
            (
                "outbound",
                "test_outbound_network.py",
                ["--cell", cell, "--relay", "--prepared", prepared],
            ),
            ("outbound-private", "test_private_workers.py", [*private, "--outbound"]),
            ("direct-private", "test_private_workers.py", private),
            (
                "local-private-faults",
                "test_private_network.py",
                [
                    "--cell",
                    faults,
                    "--assets",
                    assets,
                    "--layout",
                    layout,
                    "--postgres-layout",
                    postgres,
                    "--fault-injection",
                ],
            ),
            ("egress", "test_egress.py", [*common, "--layout", hello_layout]),
            (
                "egress-faults",
                "test_egress_faults.py",
                [
                    "--cell",
                    faults,
                    "--assets",
                    assets,
                    "--layout",
                    hello_layout,
                    "--boundaries-only",
                ],
            ),
            (
                "exec",
                "test_exec_sessions.py",
                ["--cell", cell, "--prepared", prepared, "--diagnostic-unjailed"],
            ),
            (
                "ssh",
                "test_remote.py",
                [*common, "--layout", hello_layout, "--diagnostic-unjailed"],
            ),
        ]
        for label, script, arguments in cases:
            python(
                label, script, *arguments, "--report-dir", output / label, runtime=label
            )
        if source_identity() != report["source_sha256"]:
            raise RuntimeError(
                "source changed during qualification; use a fresh report directory"
            )
        report["result"] = "pass"
        save()
        return 0
    except (Exception, KeyboardInterrupt) as error:
        report["result"] = "failed"
        report["error"] = str(error)[:1024]
        save()
        raise


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
