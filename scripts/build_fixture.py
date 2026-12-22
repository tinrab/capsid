#!/usr/bin/env python3
"""Build the prepared hello application.

Its kernel and runtime disk are the guest asset bundle's, the only ones a
worker boots; suites that start Firecracker without the daemon read it.
"""

import argparse
import os
import shutil
from pathlib import Path

from guest_images import REPO, guest_tree, make_disk, prepared_application


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to use the pinned static BusyBox")
    output = args.output.resolve()
    output.mkdir(parents=True)
    tree = output / "tree"
    guest_tree(
        tree,
        "bin sbin dev proc sys run tmp app state".split(),
        {
            "bin/busybox": os.environ["CAPSID_GUEST_BUSYBOX"],
            "app/hello": REPO / "guest/hello",
        },
        ("sh", "echo", "sleep", "mkdir", "cat", "touch"),
    )
    make_disk(output / "application.ext4", tree)
    shutil.rmtree(tree)
    prepared_application(output, args.assets)
    print(output / "prepared.json")


if __name__ == "__main__":
    main()
