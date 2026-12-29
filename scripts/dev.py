#!/usr/bin/env python3
"""Format the repository, or check formatting and style, for `just format`,
`just format-check`, and `just lint`.

Ruff's version and file selection come from `pyproject.toml`.
"""

import argparse
import subprocess
import sys
import tomllib

from repository import REPO


def ruff():
    settings = tomllib.loads((REPO / "pyproject.toml").read_text())
    return ["uv", "tool", "run", "ruff" + settings["tool"]["ruff"]["required-version"]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", nargs="?", choices=("lint", "format", "format-check"), default="lint"
    )
    args = parser.parse_args()
    if args.action == "format":
        commands = [
            ["cargo", "fmt", "--all"],
            ["oxfmt", "."],
            [*ruff(), "format", "--no-cache"],
        ]
    else:
        commands = [
            ["cargo", "fmt", "--all", "--", "--check"],
            ["oxfmt", "--check", "."],
            [*ruff(), "format", "--no-cache", "--check"],
        ]
    if args.action == "lint":
        commands += [
            [sys.executable, "scripts/check_docs.py"],
            [*ruff(), "check", "--no-cache"],
            ["shellcheck", "scripts/install.sh.in", "scripts/try_release.sh"],
        ]
    for command in commands:
        subprocess.run(command, cwd=REPO, check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
