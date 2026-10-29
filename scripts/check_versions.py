#!/usr/bin/env python3
"""Check or regenerate the current protocol table from authoritative Rust constants."""

import argparse
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CONTRACTS = [
    ("Cluster protocol", "cell/src/versions.rs", "CLUSTER"),
    ("Durable state", "cell/src/versions.rs", "STATE"),
    ("Local API", "cell/src/api.rs", "VERSION"),
    ("Optional host peer networking", "cell-p2p/src/lib.rs", "VERSION"),
    ("Persistent peer identity", "cell-p2p/src/lib.rs", "IDENTITY_VERSION"),
    ("Private peer API", "cell-p2p/src/lib.rs", "LOCAL_API_VERSION"),
    ("Peer memory reservations", "cell-p2p/src/lib.rs", "MEMORY_RESERVATION_VERSION"),
    ("Application guest protocol", "cell-protocol/src/lib.rs", "VERSION"),
    ("Builder bundle", "cell-image/src/builder.rs", "BUNDLE_SCHEMA_VERSION"),
    (
        "Builder control protocol",
        "cell-image/src/builder.rs",
        "BUILDER_PROTOCOL_VERSION",
    ),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    lines = [
        "# Current protocol versions",
        "",
        "Generated from Rust constants. Run `uv run --no-project scripts/check_versions.py`",
        "to check this table, or add `--write` to regenerate it. Historical verification",
        "reports retain the versions and executable hashes they actually exercised.",
        "",
        "| Contract | Version | Source |",
        "| --- | ---: | --- |",
    ]
    for label, source, constant in CONTRACTS:
        matches = re.findall(
            rf"^pub(?:\(crate\))? const {constant}: u\d+ = (\d+);$",
            (REPO / source).read_text(),
            re.MULTILINE,
        )
        if len(matches) != 1:
            raise ValueError(f"expected one authoritative {constant} in {source}")
        lines.append(f"| {label} | {matches[0]} | [`{constant}`](../{source}) |")
    lines += [
        "",
        "Every role, helper, and CLI is built from one version of Cell. State files and",
        "protocols accept exactly their current version; there are no upgrade paths.",
        "",
    ]
    expected = "\n".join(lines)
    output = REPO / "docs/versions.md"
    if args.write:
        output.write_text(expected)
    elif not output.exists() or output.read_text() != expected:
        print(
            "Protocol table is stale; run scripts/check_versions.py --write",
            file=sys.stderr,
        )
        return 1
    print(
        f"PASS: {len(CONTRACTS)} current protocol versions match their Rust constants"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
