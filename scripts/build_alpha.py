#!/usr/bin/env python3
"""Build the portable CLI and matching guest bundle with explicit cache and reports."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from release_bundle import digest

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--work-dir",
        type=Path,
        required=True,
        help="private build cache and guest assets; reusable",
    )
    parser.add_argument(
        "--report-dir", type=Path, required=True, help="new evidence directory"
    )
    parser.add_argument(
        "--output", type=Path, required=True, help="new portable archive"
    )
    args = parser.parse_args()
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        parser.error("output already exists; choose a new archive")
    work = args.work_dir.absolute()
    if work.is_symlink():
        parser.error("work directory must not be a symlink")
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    metadata = work.stat()
    if metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
        parser.error("work directory must be owned by this user with mode 0700")
    report = args.report_dir.absolute()
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    scratch = work / "scratch"
    scratch.mkdir(mode=0o700, exist_ok=True)
    environment = dict(os.environ)
    compiler = Path(environment.get("CELL_RELEASE_CC", ""))
    if not compiler.is_file():
        parser.error(
            "enter nix develop to select CELL_RELEASE_CC; use the host Rust toolchain"
        )
    for key in ("NIX_CFLAGS_COMPILE", "NIX_LDFLAGS", "LIBRARY_PATH", "PKG_CONFIG_PATH"):
        environment.pop(key, None)
    environment.update(
        {
            "CC_x86_64_unknown_linux_musl": str(compiler),
            "CXX_x86_64_unknown_linux_musl": str(
                compiler.with_name("x86_64-unknown-linux-musl-c++")
            ),
            "AR_x86_64_unknown_linux_musl": str(
                compiler.with_name("x86_64-unknown-linux-musl-ar")
            ),
            "CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER": str(compiler),
            "CARGO_TARGET_DIR": str(work / "target"),
            "CARGO_INCREMENTAL": "0",
            "CELL_TEST_SCRATCH_ROOT": str(scratch),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )
    paths = {"work": str(work), "report": str(report), "archive": str(output)}
    (report / "paths.json").write_text(json.dumps(paths, indent=2) + "\n")
    commands = [
        [
            sys.executable,
            "-B",
            "scripts/build_builder.py",
            "--output",
            str(work / "guests"),
        ],
        [
            sys.executable,
            "-B",
            "scripts/build_release.py",
            "--assets",
            str(work / "guests/builder.json"),
            "--output",
            str(output),
        ],
    ]
    steps = []
    for index, command in enumerate(commands):
        log = report / f"build-{index}.log"
        print(
            f"Building {'guest assets' if index == 0 else 'portable CLI and archive'}; log: {log}",
            flush=True,
        )
        with log.open("w") as stream:
            result = subprocess.run(
                command,
                cwd=REPO,
                env=environment,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )
        steps.append({"command": command, "exit": result.returncode, "log": str(log)})
        (report / "build-steps.json").write_text(json.dumps(steps, indent=2) + "\n")
        if result.returncode:
            print("\n".join(log.read_text().splitlines()[-35:]), file=sys.stderr)
            return result.returncode
    identity = {
        "archive": str(output),
        "sha256": digest(output),
        "size_bytes": output.stat().st_size,
    }
    (report / "archive.json").write_text(json.dumps(identity, indent=2) + "\n")
    print(json.dumps(identity), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
