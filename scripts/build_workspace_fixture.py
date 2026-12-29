#!/usr/bin/env python3
"""Build the workspace fixtures: an image that a daemon imports, or the files of a VM
that a suite boots without one."""

import argparse
import json
import os
import shutil
import subprocess
from pathlib import Path

from guest_images import (
    REPO,
    artifact,
    build_guest_packages,
    guest_tree,
    make_disk,
    oci_archive,
    oci_files,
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


def boot_files(tree, output):
    """Write the application tree as a disk, beside the kernel and the runtime
    disk of the guest assets in `fixtures/`, with `guest.json` naming the three."""
    make_disk(output / "application.ext4", tree)
    assets = REPO / "fixtures/builder/builder.json"
    bundle = json.loads(assets.read_text())["artifacts"]
    for name in ("vmlinux", "runtime.ext4"):
        shutil.copyfile(assets.parent / bundle[name]["path"], output / name)
    manifest = {
        "kernel": artifact(output / "vmlinux"),
        "runtime": artifact(output / "runtime.ext4"),
        "application": artifact(output / "application.ext4"),
    }
    (output / "guest.json").write_text(json.dumps(manifest, indent=2) + "\n")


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
        "--vm",
        action="store_true",
        help="write the files of a VM, with sshfs in its application disk",
    )
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to select the pinned guest tools")
    output = args.output.resolve()
    output.mkdir(parents=True)
    package = ["capsid-workspace"]
    binaries = build_guest_packages(package)
    build_guest_packages(package, examples=["workspace-probe"])
    programs = {
        "bin/busybox": os.environ["CAPSID_GUEST_BUSYBOX"],
        "app/hello": REPO / "guest/hello",
        "bin/sftp-server": sftp_server(),
        "bin/workspace-probe": binaries / "examples/workspace-probe",
        "bin/capsid-workspace": binaries / "capsid-workspace",
    }
    if args.vm:
        programs["bin/sshfs"] = os.environ["CAPSID_GUEST_SSHFS"]
    tree = output / "tree"
    guest_tree(
        tree,
        "bin app dev proc sys tmp state etc".split(),
        programs,
        ("sh", "echo", "sleep", "mkdir", "cat", "touch"),
    )
    (tree / "etc/passwd").write_text(
        "root:x:0:0:root:/:/bin/sh\nnobody:x:65534:65534:nobody:/data:/bin/false\n"
    )
    (tree / "etc/group").write_text("root:x:0:\nnogroup:x:65534:\n")
    (boot_files if args.vm else image_archive)(tree, output)
    shutil.rmtree(tree)


if __name__ == "__main__":
    main()
