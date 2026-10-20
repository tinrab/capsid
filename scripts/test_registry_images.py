#!/usr/bin/env python3
"""Run OCI and Docker schema-2 registry fixtures through acquisition and microVMs."""

import argparse
import json
import subprocess
import sys
import traceback
from pathlib import Path

from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reader", type=Path, default=REPO / "target/debug/examples/fetch"
    )
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, exist_ok=False, parents=True)
    fixture = RegistryFixture(args.layout)
    results = []
    clean = False
    try:
        for name, source in (("oci", fixture.index), ("docker", fixture.docker)):
            command = [
                sys.executable,
                str(REPO / "scripts/smoke_registry.py"),
                "--reader",
                str(args.reader),
                "--cell",
                str(args.cell),
                "--assets",
                str(args.assets),
                "--reference",
                f"{fixture.authority}/test/app@{source}",
                "--insecure-registry",
                fixture.authority,
                "--expect",
                "works\n",
                "--report-dir",
                str(args.report_dir / name),
            ]
            if args.diagnostic_unjailed:
                command.append("--diagnostic-unjailed")
            subprocess.run(
                [*command, "--", "/bin/echo", "works"], check=True, timeout=120
            )
            results.append(
                json.loads((args.report_dir / name / "report.json").read_text())
            )
        clean = True
    finally:
        fixture.close()
        (args.report_dir / "report.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "result": (
                        "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
                    )
                    if clean
                    else "failed",
                    "cases": results,
                },
                indent=2,
            )
            + "\n"
        )
    print(
        "PASS: OCI index and Docker schema-2 acquisition, preserved identities, microVM runs, and cleanup"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
