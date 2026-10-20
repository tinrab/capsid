#!/usr/bin/env python3
"""Build a static Linux x86-64 node archive with verified guest artifacts."""

import argparse
import gzip
import json
import os
import shutil
import subprocess
from pathlib import Path

import scratch
from guest_images import (
    BUILDER_BUNDLE_SCHEMA,
    BUILDER_PREPARER,
    BUILDER_PROTOCOL_VERSION,
    EGRESS_VERSION,
    PROTOCOL_VERSION,
    READINESS_VERSION,
    TCP_FORWARDING_VERSION,
    TRUSTED_DISK_CONFIG,
    VOLUME_MOUNT_VERSION,
    digest,
    trusted_archive,
)
from release_bundle import secret_service_version, state_versions, static_elf

REPO = Path(__file__).resolve().parent.parent
TARGET = "x86_64-unknown-linux-musl"
LAUNCHER = """#!/bin/sh
set -eu
cell_root=$(CDPATH= cd -- "${0%/*}/.." && pwd -P)
if [ ! -f "$cell_root/release.json" ]; then
    cell_root=$(CDPATH= cd -- "$cell_root/current" && pwd -P)
fi
PATH="$cell_root/bin:$PATH"
export PATH
CELL_GUEST_ASSETS="$cell_root/share/cell/guests/builder.json"
MKE2FS_CONFIG="$cell_root/share/cell/mke2fs.conf"
export CELL_GUEST_ASSETS MKE2FS_CONFIG
if [ -z "${SSL_CERT_FILE:-}" ]; then
    SSL_CERT_FILE="$cell_root/share/cell/ca-certificates.crt"
    export SSL_CERT_FILE
fi
exec "$cell_root/bin/cell" "$@"
"""


def build_binary():
    compiler = Path(os.environ.get("CELL_RELEASE_CC", ""))
    if not compiler.is_file():
        raise ValueError(
            "enter nix develop to select CELL_RELEASE_CC; use the host Rust toolchain"
        )
    environment = dict(os.environ)
    # Do not feed development-shell glibc headers or libraries to target C builds.
    for key in ("NIX_CFLAGS_COMPILE", "NIX_LDFLAGS", "LIBRARY_PATH", "PKG_CONFIG_PATH"):
        environment.pop(key, None)
    environment.update(
        {
            "CC_x86_64_unknown_linux_musl": str(compiler),
            "CXX_x86_64_unknown_linux_musl": str(
                compiler.with_name("x86_64-unknown-linux-musl-c++")
            ),
            "AR_x86_64_unknown_linux_musl": str(
                compiler.with_name("x86_64-unknown-linux-musl-ar")
            ),
            "CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER": str(compiler),
            "CARGO_INCREMENTAL": "0",
        }
    )
    subprocess.run(
        [
            "cargo",
            "build",
            "--release",
            "--locked",
            "-j2",
            "--target",
            TARGET,
            "-p",
            "cell-cli",
        ],
        cwd=REPO,
        env=environment,
        check=True,
    )
    target = Path(environment.get("CARGO_TARGET_DIR", REPO / "target"))
    return (REPO / target / TARGET / "release/cell").resolve()


def guest_manifest(path):
    if path.stat().st_size > 64 * 1024:
        raise ValueError("guest manifest exceeds 64 KiB")
    manifest = json.loads(path.read_bytes())
    expected = {
        "schema_version": BUILDER_BUNDLE_SCHEMA,
        "preparer": BUILDER_PREPARER,
        "builder_protocol_version": BUILDER_PROTOCOL_VERSION,
        "guest_protocol_version": PROTOCOL_VERSION,
        "tcp_forwarding_version": TCP_FORWARDING_VERSION,
        "egress_version": EGRESS_VERSION,
        "volume_mount_version": VOLUME_MOUNT_VERSION,
        "readiness_version": READINESS_VERSION,
        "architecture": "x86_64",
        "firecracker_version": "1.17.0",
    }
    if any(manifest.get(key) != value for key, value in expected.items()):
        raise ValueError("incompatible guest artifact manifest")
    if set(manifest.get("artifacts", {})) != {
        "vmlinux",
        "builder.ext4",
        "runtime.ext4",
    }:
        raise ValueError("guest manifest must contain kernel, builder, and runtime")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument(
        "--binary",
        type=Path,
        help="package an existing static executable instead of building",
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="new .tar.gz archive; never overwritten",
    )
    args = parser.parse_args()
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        parser.error("output already exists; select a new archive path")
    assets = args.assets.resolve(strict=True)
    manifest = guest_manifest(assets)
    certificates = Path(os.environ.get("CELL_RELEASE_CA_BUNDLE", ""))
    if not certificates.is_file():
        raise ValueError("enter nix develop to select CELL_RELEASE_CA_BUNDLE")
    binary = args.binary.resolve(strict=True) if args.binary else build_binary()
    capability = json.loads(
        subprocess.check_output(
            [str(binary), "version", "--json"],
            text=True,
        )
    )
    if capability.get("schema_version") != 1:
        raise ValueError("unsupported executable version report")
    formats = state_versions(capability.get("state_versions"))
    secret_services = secret_service_version(
        capability.get("managed_secret_service_version", 0)
    )
    selected = {
        "cell": binary,
        "firecracker": Path(shutil.which("firecracker") or ""),
        "jailer": Path(shutil.which("jailer") or ""),
        "mkfs.ext4": Path(os.environ.get("CELL_GUEST_MKE2FS", "")),
    }
    for path in selected.values():
        static_elf(path)
    for name in ("firecracker", "jailer"):
        version = subprocess.check_output(
            [str(selected[name]), "--version"], text=True
        ).splitlines()[0]
        if version.split()[-1] != "v" + manifest["firecracker_version"]:
            raise ValueError(f"{name} does not match guest artifacts: {version}")
    output.parent.mkdir(parents=True, exist_ok=True)
    with scratch.TemporaryDirectory(
        prefix=".cell-release-", dir=output.parent
    ) as temporary:
        staging = Path(temporary)
        root = staging / "node"
        (root / "bin").mkdir(parents=True)
        guests = root / "share/cell/guests"
        guests.mkdir(parents=True)
        for name, path in selected.items():
            destination = root / "bin" / name
            shutil.copyfile(path, destination)
            destination.chmod(0o755)
        launcher = root / "bin/cell-node"
        launcher.write_text(LAUNCHER)
        launcher.chmod(0o755)
        (root / "libexec").mkdir()
        for name in ("install.py", "release_bundle.py"):
            shutil.copyfile(REPO / "scripts" / name, root / "libexec" / name)
            (root / "libexec" / name).chmod(0o644)
        shutil.copyfile(TRUSTED_DISK_CONFIG, root / "share/cell/mke2fs.conf")
        shutil.copyfile(certificates, root / "share/cell/ca-certificates.crt")
        for artifact in manifest["artifacts"].values():
            relative = Path(artifact["path"])
            if (
                relative.is_absolute()
                or ".." in relative.parts
                or relative.name != str(relative)
            ):
                raise ValueError("guest artifacts must be relative filenames")
            source = (assets.parent / relative).resolve(strict=True)
            if (
                source.parent != assets.parent
                or not 0 < artifact["size_bytes"] <= 512 * 1024 * 1024
            ):
                raise ValueError("invalid guest artifact path or size")
            destination = guests / relative
            shutil.copyfile(source, destination)
            if (
                destination.stat().st_size != artifact["size_bytes"]
                or digest(destination) != artifact["sha256"]
            ):
                raise ValueError(f"guest artifact identity mismatch: {relative}")
            destination.chmod(0o444)
        (guests / "builder.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        )
        for path in root.rglob("*"):
            if path.is_dir():
                path.chmod(0o755)
        for path in (
            root / "share/cell/mke2fs.conf",
            root / "share/cell/ca-certificates.crt",
            guests / "builder.json",
        ):
            path.chmod(0o644)
        files = {
            path.relative_to(root).as_posix(): {
                "sha256": digest(path),
                "size_bytes": path.stat().st_size,
                "mode": path.stat().st_mode & 0o777,
            }
            for path in sorted(root.rglob("*"))
            if path.is_file()
        }
        release = {
            "schema_version": 1,
            "platform": "linux/amd64",
            "target": TARGET,
            "state_versions": formats,
            "service_roles": ["controller", "worker"],
            "worker_service_options_version": 1,
            "managed_secret_service_version": secret_services,
            "version": subprocess.check_output(
                [str(binary), "--version"], text=True
            ).strip(),
            "firecracker_version": manifest["firecracker_version"],
            "cargo_lock_sha256": digest(REPO / "Cargo.lock"),
            "flake_lock_sha256": digest(REPO / "flake.lock"),
            "files": files,
        }
        (root / "release.json").write_text(
            json.dumps(release, sort_keys=True, indent=2) + "\n"
        )
        (root / "release.json").chmod(0o644)
        archive = staging / "node.tar"
        trusted_archive(root, archive)
        compressed = staging / "node.tar.gz"
        with compressed.open("wb") as stream:
            with (
                archive.open("rb") as source,
                gzip.GzipFile(
                    filename="", mode="wb", fileobj=stream, mtime=0
                ) as target,
            ):
                shutil.copyfileobj(source, target)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(compressed, output)
        directory = os.open(output.parent, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    print(
        json.dumps(
            {
                "archive": str(output),
                "sha256": digest(output),
                "size_bytes": output.stat().st_size,
            }
        )
    )


if __name__ == "__main__":
    main()
