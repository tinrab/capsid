#!/usr/bin/env python3
"""Build and atomically publish the trusted prepared hello application."""

import argparse
import json
import os
import shutil
from pathlib import Path

import scratch
from guest_images import (
    EGRESS_VERSION,
    FILESYSTEM_TEMPLATE_VERSION,
    FIXTURE_PROCESS,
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
    parser.add_argument("--output", type=Path, default=REPO / "fixtures/hello")
    args = parser.parse_args()
    if not all(
        os.environ.get(key) for key in ("CELL_GUEST_KERNEL", "CELL_GUEST_BUSYBOX")
    ):
        parser.error("enter nix develop to use the pinned kernel and static BusyBox")
    kernel = Path(os.environ["CELL_GUEST_KERNEL"])
    busybox = Path(os.environ["CELL_GUEST_BUSYBOX"])
    binaries = build_guest_packages(REPO, ["cell-agent"], TARGET)
    agent = binaries / "cell-agent"
    sources = {
        "kernel": kernel,
        "busybox": busybox,
        "agent": agent,
        "init": REPO / "guest/init",
        "application": REPO / "guest/hello",
        "recipe": Path(__file__),
        "image_helpers": REPO / "scripts/guest_images.py",
        "disk_config": TRUSTED_DISK_CONFIG,
        "formatter": trusted_formatter(),
    }
    fingerprint = {name: digest(path) for name, path in sources.items()}
    output = args.output.resolve()
    if (output / "build.json").exists() and (output / "prepared.json").exists():
        old = json.loads((output / "build.json").read_text())
        manifest = json.loads((output / "prepared.json").read_text())
        if old == fingerprint:
            for key in ("kernel", "runtime", "application"):
                artifact = manifest[key]
                if digest(output / artifact["path"]) != artifact["sha256"]:
                    parser.error(f"published {key} artifact failed its checksum")
            print(output / "prepared.json")
            return
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(scratch.mkdtemp(prefix=".cell-fixture-", dir=output.parent))
    try:
        runtime = staging / "runtime-tree"
        app = staging / "application-tree"
        for path in (runtime, app):
            for name in (
                "bin",
                "sbin",
                "dev",
                "proc",
                "sys",
                "run",
                "tmp",
                "app",
                "state",
            ):
                (path / name).mkdir(parents=True)
                (path / name).chmod(0o755)
            shutil.copyfile(busybox, path / "bin/busybox")
            (path / "bin/busybox").chmod(0o755)
            for name in ("sh", "echo", "sleep", "mkdir", "cat", "touch"):
                (path / "bin" / name).symlink_to("busybox")
        shutil.copyfile(agent, runtime / "sbin/cell-agent")
        (runtime / "sbin/cell-agent").chmod(0o755)
        shutil.copyfile(sources["init"], runtime / "init")
        (runtime / "init").chmod(0o755)
        shutil.copyfile(sources["application"], app / "app/hello")
        (app / "app/hello").chmod(0o755)
        shutil.copyfile(kernel, staging / "vmlinux")
        make_disk(staging / "runtime.ext4", runtime, size_mib=64)
        make_disk(staging / "application.ext4", app)
        shutil.rmtree(runtime)
        shutil.rmtree(app)

        def artifact(name):
            path = staging / name
            path.chmod(0o444)
            checksum = digest(path)
            immutable_name = f"{checksum}-{name}"
            path.rename(staging / immutable_name)
            return {
                "path": immutable_name,
                "sha256": checksum,
                "size_bytes": (staging / immutable_name).stat().st_size,
            }

        manifest = {
            "schema_version": 2,
            "architecture": "x86_64",
            "guest_protocol_version": PROTOCOL_VERSION,
            "tcp_forwarding_version": TCP_FORWARDING_VERSION,
            "egress_version": EGRESS_VERSION,
            "volume_mount_version": VOLUME_MOUNT_VERSION,
            "readiness_version": READINESS_VERSION,
            "filesystem_template_version": FILESYSTEM_TEMPLATE_VERSION,
            "firecracker_version": "1.17.0",
            "kernel": artifact("vmlinux"),
            "runtime": artifact("runtime.ext4"),
            "application": artifact("application.ext4"),
            "argv": ["/app/hello", "long"],
            "env": {},
            "process": FIXTURE_PROCESS,
        }
        (staging / "prepared.json").write_text(json.dumps(manifest, indent=2) + "\n")
        if fingerprint != {name: digest(path) for name, path in sources.items()}:
            raise RuntimeError(
                "fixture inputs changed during the build; retry after edits finish"
            )
        (staging / "build.json").write_text(json.dumps(fingerprint, indent=2) + "\n")
        for path in staging.iterdir():
            with path.open("rb") as source:
                os.fsync(source.fileno())
        directory = os.open(staging, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        output.mkdir(parents=True, exist_ok=True)
        for key in ("kernel", "runtime", "application"):
            artifact = manifest[key]
            destination = output / artifact["path"]
            try:
                os.link(staging / artifact["path"], destination)
            except FileExistsError:
                if digest(destination) != artifact["sha256"]:
                    raise RuntimeError(
                        f"existing immutable artifact is corrupt: {destination}"
                    )
        # Replacing only the manifest keeps already published artifact files intact.
        os.replace(staging / "prepared.json", output / "prepared.json")
        os.replace(staging / "build.json", output / "build.json")
        directory = os.open(output, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        directory = os.open(output.parent, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        print(output / "prepared.json")
    finally:
        if staging.exists():
            shutil.rmtree(staging)


if __name__ == "__main__":
    main()
