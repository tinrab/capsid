#!/usr/bin/env python3
"""Run source tests and Clippy with explicit, disposable build and report paths."""

import argparse
import hashlib
import json
import os
import re
import signal
import subprocess
import time
from pathlib import Path

import scratch

REPO = Path(__file__).resolve().parent.parent


def fingerprints():
    paths = {REPO / "Cargo.toml", REPO / "Cargo.lock"}
    for root in REPO.glob("cell*"):
        if root.is_dir():
            paths.update(
                p
                for p in root.rglob("*")
                if p.is_file()
                and "target" not in p.parts
                and (
                    p.suffix
                    in {".rs", ".toml", ".c", ".h", ".json", ".go", ".md", ".py"}
                    or p.name in {"LICENSE", "NOTICE"}
                )
            )
    return {
        str(p.relative_to(REPO)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(paths)
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--build-root", type=Path)
    parser.add_argument("--test-root", type=Path)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    before = fingerprints()
    report = {
        "schema_version": 1,
        "result": "failed",
        "source_sha256": before,
        "commands": [],
        "scope": "workspace source only; no native or installed-release qualification",
    }
    try:
        with (
            scratch.TemporaryDirectory(
                prefix="cell-build-", root=args.build_root
            ) as build,
            scratch.TemporaryDirectory(
                prefix="cell-tests-", root=args.test_root
            ) as tests,
        ):
            env = {
                **os.environ,
                "CARGO_TARGET_DIR": build,
                "TMPDIR": tests,
                "CARGO_INCREMENTAL": "0",
            }
            flags = ["--workspace", "--all-features", "--locked"] + (
                ["--offline"] if args.offline else []
            )
            commands = [
                ("tests", ["cargo", "test", *flags, "--", "--test-threads=1"]),
                (
                    "clippy",
                    [
                        "cargo",
                        "clippy",
                        "--all-targets",
                        *flags,
                        "--",
                        "-D",
                        "warnings",
                    ],
                ),
            ]
            for label, command in commands:
                started = time.monotonic()
                with (args.report_dir / f"{label}.log").open("wb") as log:
                    process = subprocess.Popen(
                        command,
                        cwd=REPO,
                        env=env,
                        stdout=log,
                        stderr=log,
                        start_new_session=True,
                    )
                    try:
                        code = process.wait(timeout=900)
                    except BaseException:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait(timeout=10)
                        raise
                report["commands"].append(
                    {
                        "label": label,
                        "argv": command,
                        "exit_code": code,
                        "elapsed_seconds": round(time.monotonic() - started, 2),
                    }
                )
                if code:
                    raise RuntimeError(f"{label} failed; inspect its report log")
                if label == "tests":
                    summaries = re.findall(
                        r"test result: ok\. (\d+) passed; 0 failed; (\d+) ignored;",
                        (args.report_dir / "tests.log").read_text(),
                    )
                    if not summaries:
                        raise RuntimeError("no test summaries were recorded")
                    report["tests_passed"] = sum(int(passed) for passed, _ in summaries)
                    report["tests_ignored"] = sum(
                        int(ignored) for _, ignored in summaries
                    )
        report["scratch_removed"] = (
            not Path(build).exists() and not Path(tests).exists()
        )
        if before != fingerprints():
            raise RuntimeError("source changed during the run")
        report["result"] = "pass"
        return 0
    except (OSError, RuntimeError) as error:
        report["error"] = str(error)
        return 1
    finally:
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )


if __name__ == "__main__":
    raise SystemExit(main())
