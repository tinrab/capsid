#!/usr/bin/env python3
"""Run fast style checks, source checks, or an explicitly selected runtime driver."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tier", choices=("fast", "source", "runtime"), default="fast")
    parser.add_argument("--scratch-root", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    env = dict(os.environ)
    if args.scratch_root:
        env["CELL_TEST_SCRATCH_ROOT"] = str(args.scratch_root.resolve(strict=True))
    if args.tier == "runtime":
        command = args.command[1:] if args.command[:1] == ["--"] else args.command
        if not command:
            parser.error("runtime tier requires an explicit driver command after --")
        commands = [command]
    else:
        if args.command:
            parser.error("a driver command is only supported by the runtime tier")
        commands = [
            ["cargo", "fmt", "--all", "--", "--check"],
            [sys.executable, "scripts/check_versions.py"],
            [sys.executable, "scripts/check_docs.py"],
            [
                "uv",
                "tool",
                "run",
                "ruff==0.17.0",
                "check",
                "--no-cache",
                "scripts",
                "cell-oci-spec/tools",
            ],
            [
                "uv",
                "tool",
                "run",
                "ruff==0.17.0",
                "format",
                "--no-cache",
                "--check",
                "scripts",
                "cell-oci-spec/tools",
            ],
        ]
        if args.tier == "source":
            commands.extend(
                [
                    [sys.executable, "cell-oci-spec/tools/check.py"],
                    [sys.executable, "scripts/test_scratch.py"],
                    [sys.executable, "scripts/test_acceptance_process.py"],
                    [sys.executable, "scripts/test_installer_bootstrap.py"],
                    [sys.executable, "scripts/test_qualification_resume.py"],
                    [
                        "cargo",
                        "clippy",
                        "--workspace",
                        "--all-targets",
                        "--all-features",
                        "--locked",
                        "--",
                        "-D",
                        "warnings",
                    ],
                    ["cargo", "test", "--workspace", "--all-features", "--locked"],
                    ["cargo", "build", "-p", "cell-cli", "--locked"],
                ]
            )
    for command in commands:
        subprocess.run(command, cwd=REPO, env=env, check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
