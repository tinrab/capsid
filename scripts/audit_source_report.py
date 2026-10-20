#!/usr/bin/env python3
"""Audit an explicit source-check report without assuming historical test counts."""

import argparse
import hashlib
import json
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument(
        "--historical",
        action="store_true",
        help="inspect recorded identities without claiming they match current source",
    )
    args = parser.parse_args()
    report = json.loads((args.report_dir / "report.json").read_bytes())
    if report.get("result") != "pass" or not report.get("scratch_removed"):
        raise ValueError("source check did not pass and remove its scratch")
    commands = report.get("commands", [])
    if {row.get("label") for row in commands} != {"tests", "clippy"} or any(
        row.get("exit_code") != 0 for row in commands
    ):
        raise ValueError("missing successful tests or Clippy command")
    identities = report.get("source_sha256", {})
    if not identities or report.get("tests_passed", 0) < 1:
        raise ValueError("report has no source identities or passing tests")
    if not args.historical:
        for relative, expected in identities.items():
            path = (REPO / relative).resolve(strict=True)
            if (
                not path.is_relative_to(REPO)
                or hashlib.sha256(path.read_bytes()).hexdigest() != expected
            ):
                raise ValueError(f"current source differs: {relative}")
    print(
        json.dumps(
            {
                "result": "pass",
                "tests_passed": report["tests_passed"],
                "historical": args.historical,
                "scope": report["scope"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
