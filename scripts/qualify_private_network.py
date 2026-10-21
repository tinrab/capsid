#!/usr/bin/env python3
"""Build and qualify private networking plus existing egress, SSH, and ingress paths.

Run inside nix develop. The regression archive supplies ingress fixture assets;
the current executable is used throughout. Upgrade qualification is separate.
All network changes occur in disposable namespaces.
"""

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def runtime_directory(output, name, previous):
    if previous is None:
        return output / name
    command = previous["command"]
    directory = Path(command[command.index("--report-dir") + 1])
    if previous["result"] == "pass" or not directory.exists():
        return directory
    number = 1
    while (output / f"{name}-retry-{number}").exists():
        number += 1
    return output / f"{name}-retry-{number}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--regression-archive", type=Path, required=True)
    parser.add_argument(
        "--resume",
        action="store_true",
        help="rebuild and verify input identities, then reuse passing runtime reports",
    )
    parser.add_argument(
        "--postgres-layout",
        type=Path,
        default=REPO / ".artifacts/private-network/postgres-oci",
    )
    args = parser.parse_args()
    output = args.report_dir.resolve()
    archive = args.regression_archive.resolve(strict=True)
    postgres = args.postgres_layout.resolve(strict=True)
    output.mkdir(mode=0o700, parents=True, exist_ok=args.resume)
    binaries = output / "bin"
    binaries.mkdir(mode=0o700, exist_ok=args.resume)
    assets, layout = output / "assets", output / "api-oci"
    report = {
        "result": "running",
        "driver_sha256": digest(Path(__file__)),
        "regression_archive_sha256": digest(archive),
        "steps": [],
        "executables": {},
        "scope": "diagnostic unjailed; local and two isolated workers on one Linux host",
    }
    previous_assets = previous_api = None
    if args.resume:
        report = json.loads((output / "report.json").read_bytes())
        if report["regression_archive_sha256"] != digest(archive):
            raise RuntimeError(
                "regression archive changed; use a fresh report directory"
            )
        previous_assets = json.loads((assets / "builder.json").read_bytes())
        previous_api = json.loads((layout / "index.json").read_bytes())
        report.setdefault("driver_history", []).append(report["driver_sha256"])
        report["driver_sha256"] = digest(Path(__file__))
        report["result"] = "running"
    runtime_steps = {
        "local",
        "local-faults",
        "workers",
        "capabilities",
        "egress",
        "ssh",
        "cluster-ingress",
    }

    def save():
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    def run(name, command):
        command = list(map(str, command))
        previous = next(
            (step for step in report["steps"] if step["name"] == name), None
        )
        if (
            args.resume
            and name in runtime_steps
            and previous
            and previous["result"] == "pass"
        ):
            directory = Path(command[command.index("--report-dir") + 1])
            result = json.loads((directory / "report.json").read_bytes())
            if previous["command"] != command or result["result"] not in (
                "pass",
                "diagnostic_pass",
            ):
                raise RuntimeError(
                    f"{name} inputs or result changed; use a fresh report directory"
                )
            if result["driver_sha256"] != digest(Path(command[1])) or result[
                "cell_sha256"
            ] != digest(Path(command[command.index("--cell") + 1])):
                raise RuntimeError(
                    f"{name} driver or executable changed; use a fresh report directory"
                )
            if "guest_assets" in result and result["guest_assets"] != json.loads(
                (assets / "builder.json").read_bytes()
            ):
                raise RuntimeError(
                    f"{name} guest assets changed; use a fresh report directory"
                )
            if "probe_sha256" in result and result["probe_sha256"] != digest(
                REPO / "guest/private-network.rs"
            ):
                raise RuntimeError(
                    f"{name} guest probe changed; use a fresh report directory"
                )
            print(f"REUSE: {name} (verified input identities)", flush=True)
            return
        entry = {"name": name, "command": command, "result": "running"}
        if previous:
            report.setdefault("step_history", []).append(previous)
            report["steps"].remove(previous)
        report["steps"].append(entry)
        save()
        print(f"RUN: {name}", flush=True)
        with (output / f"{name}.log").open("wb") as log:
            result = subprocess.run(
                command, cwd=REPO, stdout=log, stderr=subprocess.STDOUT
            )
        entry["exit_code"] = result.returncode
        entry["result"] = "pass" if result.returncode == 0 else "failed"
        save()
        if result.returncode:
            raise RuntimeError(f"{name} failed; inspect {output / (name + '.log')}")
        print(f"PASS: {name}", flush=True)

    def driver(name, script, *options):
        options = list(options)
        if name in runtime_steps:
            previous = next(
                (step for step in report["steps"] if step["name"] == name), None
            )
            directory = runtime_directory(
                output, name, previous if args.resume else None
            )
            options[options.index("--report-dir") + 1] = directory
            report.setdefault("runtime_reports", {})[name] = str(
                directory / "report.json"
            )
        run(name, [sys.executable, REPO / "scripts" / script, *options])

    def pin(name, source):
        target = binaries / name
        if args.resume:
            expected = report["executables"][name]
            if digest(source) != expected or digest(target) != expected:
                raise RuntimeError(
                    "qualified executable changed; use a fresh report directory"
                )
            return target
        shutil.copyfile(source, target)
        target.chmod(0o700)
        report["executables"][name] = digest(target)
        save()
        return target

    try:
        driver("source", "dev.py", "--tier", "source")
        run(
            "build-faults",
            [
                "cargo",
                "build",
                "-p",
                "cell-cli",
                "--features",
                "fault-injection",
                "--target-dir",
                "target/faults",
                "--locked",
            ],
        )
        cell = pin("cell", REPO / "target/debug/cell")
        faults = pin("cell-faults", REPO / "target/faults/debug/cell")
        driver("build-guests", "build_builder.py", "--output", assets)
        driver(
            "build-api",
            "build_oci_fixture.py",
            "--mode",
            "private-network",
            "--output",
            layout,
        )
        if args.resume and (
            previous_assets != json.loads((assets / "builder.json").read_bytes())
            or previous_api != json.loads((layout / "index.json").read_bytes())
        ):
            raise RuntimeError(
                "qualified guest or application fixture changed; use a fresh report directory"
            )
        private = [
            "--assets",
            assets / "builder.json",
            "--layout",
            layout,
            "--postgres-layout",
            postgres,
        ]
        driver(
            "local",
            "test_private_network.py",
            "--cell",
            cell,
            *private,
            "--report-dir",
            output / "local",
        )
        driver(
            "local-faults",
            "test_private_network.py",
            "--cell",
            faults,
            *private,
            "--fault-injection",
            "--report-dir",
            output / "local-faults",
        )
        driver(
            "workers",
            "test_private_workers.py",
            "--cell",
            cell,
            *private,
            "--report-dir",
            output / "workers",
        )
        driver(
            "capabilities",
            "test_private_network_capabilities.py",
            "--cell",
            cell,
            "--report-dir",
            output / "capabilities",
        )
        driver(
            "egress",
            "test_egress.py",
            "--cell",
            cell,
            "--assets",
            assets / "builder.json",
            "--report-dir",
            output / "egress",
        )
        driver(
            "ssh",
            "test_remote.py",
            "--cell",
            cell,
            "--assets",
            assets / "builder.json",
            "--diagnostic-unjailed",
            "--report-dir",
            output / "ssh",
        )
        driver(
            "cluster-ingress",
            "test_remote_ingress.py",
            "--cell",
            cell,
            "--assets",
            assets / "builder.json",
            "--archive",
            archive,
            "--diagnostic-unjailed",
            "--same-version",
            "--report-dir",
            output / "cluster-ingress",
        )
        for name in (
            "local",
            "local-faults",
            "workers",
            "capabilities",
            "egress",
            "ssh",
            "cluster-ingress",
        ):
            result = json.loads(Path(report["runtime_reports"][name]).read_bytes())
            if result["result"] not in ("pass", "diagnostic_pass"):
                raise RuntimeError(
                    f"{name} did not record a passing qualification result"
                )
        report["result"] = "diagnostic_pass"
        print(
            f"PASS: complete private-network qualification; {output / 'report.json'}",
            flush=True,
        )
    except BaseException:
        report["result"] = "failed"
        raise
    finally:
        save()
    return 0


if __name__ == "__main__":
    sys.exit(main())
