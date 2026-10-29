#!/usr/bin/env python3
"""Run fast style and consistency checks shared by `just lint`."""

import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RUFF = ["uv", "tool", "run", "ruff==0.17.0"]
PYTHON = ["scripts", "examples", "cell-oci-spec/tools"]


def main():
    for command in [
        ["cargo", "fmt", "--all", "--", "--check"],
        [sys.executable, "scripts/check_versions.py"],
        [sys.executable, "scripts/check_docs.py"],
        [*RUFF, "check", "--no-cache", *PYTHON],
        [*RUFF, "format", "--no-cache", "--check", *PYTHON],
    ]:
        subprocess.run(command, cwd=REPO, check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
