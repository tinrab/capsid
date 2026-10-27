#!/usr/bin/env python3
"""Build the trusted OCI builder guest independently of application conversion."""

import argparse
import json
import os
import shutil
from pathlib import Path

import scratch
from guest_images import (
    BUILDER_BUNDLE_SCHEMA,
    BUILDER_PREPARER,
    BUILDER_PROTOCOL_VERSION,
    EGRESS_VERSION,
    FILESYSTEM_TEMPLATE_VERSION,
    PRIVATE_NETWORK_VERSION,
    PROTOCOL_VERSION,
    READINESS_VERSION,
    TCP_FORWARDING_VERSION,
    TRUSTED_DISK_CONFIG,
    VOLUME_MOUNT_VERSION,
    build_guest_packages,
    digest,
    make_disk,
    trusted_formatter,
)

REPO = Path(__file__).resolve().parent.parent
TARGET = "x86_64-unknown-linux-musl"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=REPO / "fixtures/builder")
    parser.add_argument(
        "--unpacker-wrapper",
        type=Path,
        help="trusted development wrapper for umoci; the original binary is /sbin/umoci.real",
    )
    args = parser.parse_args()
    keys = (
        "CELL_GUEST_KERNEL",
        "CELL_GUEST_BUSYBOX",
        "CELL_GUEST_UMOCI",
        "CELL_GUEST_MKE2FS",
    )
    if not all(os.environ.get(key) for key in keys):
        parser.error("enter nix develop to select the pinned guest tools")
    binaries = build_guest_packages(REPO, ["cell-builder", "cell-agent"], TARGET)
    sources = {
        "kernel": Path(os.environ["CELL_GUEST_KERNEL"]),
        "busybox": Path(os.environ["CELL_GUEST_BUSYBOX"]),
        "umoci": Path(os.environ["CELL_GUEST_UMOCI"]),
        "mke2fs": Path(os.environ["CELL_GUEST_MKE2FS"]),
        "builder": binaries / "cell-builder",
        "init": REPO / "guest/builder-init",
        "recipe": Path(__file__),
        "image_helpers": REPO / "scripts/guest_images.py",
    }
    sources.update(
        agent=binaries / "cell-agent",
        runtime_init=REPO / "guest/init",
    )
    sources.update(
        disk_config=TRUSTED_DISK_CONFIG,
        formatter=trusted_formatter(),
    )
    if args.unpacker_wrapper is not None:
        sources["umoci_wrapper"] = args.unpacker_wrapper.resolve()
    fingerprint = {name: digest(path) for name, path in sources.items()}
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / "builder.json").exists():
        old = json.loads((output / "builder.json").read_text())
        if old["inputs"] == fingerprint:
            for artifact in old["artifacts"].values():
                assert digest(output / artifact["path"]) == artifact["sha256"], (
                    "corrupt builder artifact"
                )
            print(output / "builder.json")
            return
    with scratch.TemporaryDirectory(prefix=".builder-", dir=output.parent) as temporary:
        staging = Path(temporary)
        tree = staging / "root"
        for name in (
            "bin",
            "sbin",
            "dev",
            "proc",
            "sys",
            "input",
            "work",
            "tmp",
            "run",
            "etc",
        ):
            (tree / name).mkdir(parents=True)
            (tree / name).chmod(0o755)
        for key, name in [
            ("busybox", "bin/busybox"),
            ("umoci", "sbin/umoci"),
            ("mke2fs", "sbin/mke2fs"),
            ("builder", "sbin/cell-builder"),
            ("init", "init"),
        ]:
            shutil.copyfile(sources[key], tree / name)
            (tree / name).chmod(0o755)
        if args.unpacker_wrapper is not None:
            (tree / "sbin/umoci").rename(tree / "sbin/umoci.real")
            shutil.copyfile(sources["umoci_wrapper"], tree / "sbin/umoci")
            (tree / "sbin/umoci").chmod(0o755)
        (tree / "bin/sh").symlink_to("busybox")
        make_disk(staging / "builder.ext4", tree, size_mib=96)
        runtime = staging / "application-runtime"
        for name in ("bin", "sbin", "dev", "proc", "sys", "run", "tmp", "app", "state"):
            (runtime / name).mkdir(parents=True)
            (runtime / name).chmod(0o755)
        for source, name in [
            (sources["busybox"], "bin/busybox"),
            (sources["agent"], "sbin/cell-agent"),
            (sources["runtime_init"], "init"),
        ]:
            shutil.copyfile(source, runtime / name)
            (runtime / name).chmod(0o755)
        (runtime / "bin/sh").symlink_to("busybox")
        make_disk(staging / "runtime.ext4", runtime, size_mib=64)
        shutil.copyfile(sources["kernel"], staging / "vmlinux")
        artifacts = {}
        for name in ("vmlinux", "builder.ext4", "runtime.ext4"):
            path = staging / name
            checksum = digest(path)
            immutable = f"{checksum}-{name}"
            path.chmod(0o444)
            with path.open("rb") as source:
                os.fsync(source.fileno())
            try:
                os.link(path, output / immutable)
            except FileExistsError:
                assert digest(output / immutable) == checksum
            artifacts[name] = {
                "path": immutable,
                "sha256": checksum,
                "size_bytes": path.stat().st_size,
            }
        assert fingerprint == {name: digest(path) for name, path in sources.items()}, (
            "builder inputs changed during build"
        )
        manifest = {
            "schema_version": BUILDER_BUNDLE_SCHEMA,
            "preparer": BUILDER_PREPARER,
            "builder_protocol_version": BUILDER_PROTOCOL_VERSION,
            "guest_protocol_version": PROTOCOL_VERSION,
            "tcp_forwarding_version": TCP_FORWARDING_VERSION,
            "egress_version": EGRESS_VERSION,
            "private_network_version": PRIVATE_NETWORK_VERSION,
            "volume_mount_version": VOLUME_MOUNT_VERSION,
            "readiness_version": READINESS_VERSION,
            "filesystem_template_version": FILESYSTEM_TEMPLATE_VERSION,
            "architecture": "x86_64",
            "firecracker_version": "1.17.0",
            "inputs": fingerprint,
            "artifacts": artifacts,
        }
        metadata = staging / "builder.json"
        metadata.write_text(json.dumps(manifest, indent=2) + "\n")
        with metadata.open("rb") as source:
            os.fsync(source.fileno())
        os.replace(metadata, output / "builder.json")
        directory = os.open(output, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    print(output / "builder.json")


if __name__ == "__main__":
    main()
