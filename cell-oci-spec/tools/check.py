#!/usr/bin/env python3
"""Check owned OCI source generation and every supported feature combination."""

import argparse
import itertools
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    subprocess.run(
        [
            sys.executable,
            str(Path(__file__).with_name("generate_models.py")),
            "--check",
        ],
        cwd=REPO,
        check=True,
    )
    for count in range(4):
        for features in itertools.combinations(
            ("image", "distribution", "runtime"), count
        ):
            flags = ["-p", "cell-oci-spec", "--locked", "--no-default-features"]
            if args.offline:
                flags.append("--offline")
            if features:
                flags += ["--features", ",".join(features)]
            print("OCI features: " + (",".join(features) or "none"), flush=True)
            subprocess.run(["cargo", "test", *flags], cwd=REPO, check=True)
            subprocess.run(
                ["cargo", "clippy", *flags, "--all-targets", "--", "-D", "warnings"],
                cwd=REPO,
                check=True,
            )


if __name__ == "__main__":
    main()
