#!/usr/bin/env python3
"""Build the workspace fixtures' application disks without mounting disks on the host.

Their kernel and runtime disk are the guest asset bundle's; the runtime disk
already holds sshfs for the agent's workspace mounts.
"""

import argparse
import os
import shutil
import subprocess
from pathlib import Path

from guest_images import (
    REPO,
    build_guest_packages,
    copy_closure,
    guest_tree,
    make_disk,
    oci_archive,
    oci_files,
    prepared_application,
    trusted_archive,
)


def image_archive(tree, output):
    """Pack the application tree as an image that a daemon imports."""
    layer = output / "layer.tar"
    trusted_archive(tree, layer)
    process = {
        "Cmd": ["/app/hello", "long"],
        "Env": ["PATH=/bin"],
        "User": "0",
        "WorkingDir": "/",
    }
    oci_archive(
        oci_files([layer.read_bytes()], process, "workspace"),
        output / "application.oci.tar",
    )
    layer.unlink()


def sftp_server():
    built = subprocess.run(
        ["nix", "build", "--no-link", "--print-out-paths", ".#workspace-sftp^out"],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
        timeout=600,
    )
    return Path(built.stdout.strip()) / "libexec/sftp-server"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--sshfs",
        action="store_true",
        help="put sshfs and its closure in the application disk",
    )
    parser.add_argument(
        "--image",
        action="store_true",
        help="also write the application tree as an OCI archive for the daemon",
    )
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to select the pinned guest tools")
    output = args.output.resolve()
    output.mkdir(parents=True)
    package = ["capsid-workspace"]
    binaries = build_guest_packages(package)
    build_guest_packages(package, examples=["workspace-probe"])
    tree = output / "tree"
    guest_tree(
        tree,
        "bin app dev proc sys tmp state etc".split(),
        {
            "bin/busybox": os.environ["CAPSID_GUEST_BUSYBOX"],
            "app/hello": REPO / "guest/hello",
            "bin/sftp-server": sftp_server(),
            "bin/workspace-probe": binaries / "examples/workspace-probe",
            "bin/capsid-workspace": binaries / "capsid-workspace",
        },
        ("sh", "echo", "sleep", "mkdir", "cat", "touch"),
    )
    (tree / "etc/passwd").write_text(
        "root:x:0:0:root:/:/bin/sh\nnobody:x:65534:65534:nobody:/data:/bin/false\n"
    )
    (tree / "etc/group").write_text("root:x:0:\nnogroup:x:65534:\n")
    if args.sshfs:
        sshfs = Path(os.environ["CAPSID_GUEST_SSHFS"])
        copy_closure(tree, sshfs)
        (tree / "bin/sshfs").symlink_to(sshfs / "bin/sshfs")
    make_disk(output / "application.ext4", tree, size_mib=256 if args.sshfs else 32)
    if args.image:
        image_archive(tree, output)
    shutil.rmtree(tree)
    prepared_application(output)
    print(output / "prepared.json")


if __name__ == "__main__":
    main()
