#!/usr/bin/env python3
"""Build the trusted OCI builder guest independently of application conversion."""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

import scratch
from guest_images import (
    BUILDER_BUNDLE_SCHEMA,
    BUILDER_PREPARER,
    BUILDER_PROTOCOL_VERSION,
    PROTOCOL_VERSION,
    TRUSTED_DISK_CONFIG,
    build_guest_packages,
    digest,
    make_disk,
    trusted_formatter,
)

REPO = Path(__file__).resolve().parent.parent
TARGET = "x86_64-unknown-linux-musl"

# The image that script hosts run: `capsid-isolate` and the directories that a
# runtime mounts over, and no shell. The daemon imports it into no project.
ISOLATE_ARCHIVE = "capsid-isolate.oci.tar"
ISOLATE_PROGRAM = "capsid-isolate"
ISOLATE_DIRECTORIES = ("dev", "proc", "sys", "run", "etc", "var", "var/lib")


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def isolate_archive(program, destination):
    """Pack `program` as a one-layer OCI archive with stable bytes."""
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as layer:
        for name in ISOLATE_DIRECTORIES:
            entry = tarfile.TarInfo(name)
            entry.type, entry.mode, entry.mtime = tarfile.DIRTYPE, 0o755, 0
            layer.addfile(entry)
        entry = tarfile.TarInfo("tmp")
        entry.type, entry.mode, entry.mtime = tarfile.DIRTYPE, 0o1777, 0
        layer.addfile(entry)
        data = program.read_bytes()
        entry = tarfile.TarInfo(ISOLATE_PROGRAM)
        entry.size, entry.mode, entry.mtime = len(data), 0o755, 0
        layer.addfile(entry, io.BytesIO(data))
    raw = stream.getvalue()
    blobs = {}

    def blob(data, media):
        checksum = hashlib.sha256(data).hexdigest()
        blobs[checksum] = data
        return {"mediaType": media, "digest": f"sha256:{checksum}", "size": len(data)}

    layer = blob(
        gzip.compress(raw, mtime=0), "application/vnd.oci.image.layer.v1.tar+gzip"
    )
    config = blob(
        encode(
            {
                "architecture": "amd64",
                "os": "linux",
                "config": {
                    "Cmd": [f"/{ISOLATE_PROGRAM}", "serve"],
                    "Env": ["PATH=/"],
                    "WorkingDir": "/",
                    "User": "0",
                    "StopSignal": "SIGTERM",
                },
                "rootfs": {
                    "type": "layers",
                    "diff_ids": [f"sha256:{hashlib.sha256(raw).hexdigest()}"],
                },
            }
        ),
        "application/vnd.oci.image.config.v1+json",
    )
    manifest = blob(
        encode(
            {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "config": config,
                "layers": [layer],
            }
        ),
        "application/vnd.oci.image.manifest.v1+json",
    )
    manifest["platform"] = {"os": "linux", "architecture": "amd64"}
    files = {
        "oci-layout": encode({"imageLayoutVersion": "1.0.0"}),
        "index.json": encode({"schemaVersion": 2, "manifests": [manifest]}),
    }
    files.update({f"blobs/sha256/{name}": data for name, data in blobs.items()})
    with tarfile.open(destination, "w", format=tarfile.USTAR_FORMAT) as archive:
        for name in sorted(files):
            entry = tarfile.TarInfo(name)
            entry.size, entry.mode, entry.mtime = len(files[name]), 0o444, 0
            archive.addfile(entry, io.BytesIO(files[name]))


def sshfs_closure(sshfs):
    """The Nix store paths sshfs needs at run time, itself included."""
    result = subprocess.run(
        ["nix-store", "--query", "--requisites", str(sshfs)],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return [Path(line) for line in result.stdout.splitlines()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=REPO / "fixtures/builder")
    args = parser.parse_args()
    keys = (
        "CAPSID_GUEST_KERNEL",
        "CAPSID_GUEST_BUSYBOX",
        "CAPSID_GUEST_UMOCI",
        "CAPSID_GUEST_MKE2FS",
        "CAPSID_GUEST_SSHFS",
    )
    if not all(os.environ.get(key) for key in keys):
        parser.error("enter nix develop to select the pinned guest tools")
    binaries = build_guest_packages(REPO, ["capsid-builder", "capsid-agent"], TARGET)
    # Built alone, so that its features don't change the other programs'.
    isolate = build_guest_packages(REPO, ["capsid-isolate"], TARGET) / ISOLATE_PROGRAM
    sshfs = Path(os.environ["CAPSID_GUEST_SSHFS"])
    sources = {
        "kernel": Path(os.environ["CAPSID_GUEST_KERNEL"]),
        "busybox": Path(os.environ["CAPSID_GUEST_BUSYBOX"]),
        "umoci": Path(os.environ["CAPSID_GUEST_UMOCI"]),
        "mke2fs": Path(os.environ["CAPSID_GUEST_MKE2FS"]),
        "sshfs": sshfs / "bin/sshfs",
        "builder": binaries / "capsid-builder",
        "init": REPO / "guest/builder-init",
        "recipe": Path(__file__),
        "image_helpers": REPO / "scripts/guest_images.py",
    }
    sources.update(
        agent=binaries / "capsid-agent",
        runtime_init=REPO / "guest/init",
        isolate=isolate,
    )
    sources.update(
        disk_config=TRUSTED_DISK_CONFIG,
        formatter=trusted_formatter(),
    )
    fingerprint = {name: digest(path) for name, path in sources.items()}
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / "builder.json").exists():
        old = json.loads((output / "builder.json").read_text())
        if old["inputs"] == fingerprint:
            for artifact in old["artifacts"].values():
                assert (
                    f"sha256:{digest(output / artifact['path'])}" == artifact["digest"]
                ), "corrupt builder artifact"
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
            ("builder", "sbin/capsid-builder"),
            ("init", "init"),
        ]:
            shutil.copyfile(sources[key], tree / name)
            (tree / name).chmod(0o755)
        (tree / "bin/sh").symlink_to("busybox")
        # The builder formats application disks with the trusted disks' settings.
        shutil.copyfile(TRUSTED_DISK_CONFIG, tree / "etc/mke2fs.conf")
        (tree / "etc/mke2fs.conf").chmod(0o644)
        make_disk(staging / "builder.ext4", tree, size_mib=96)
        runtime = staging / "application-runtime"
        for name in ("bin", "sbin", "dev", "proc", "sys", "run", "tmp", "app", "state"):
            (runtime / name).mkdir(parents=True)
            (runtime / name).chmod(0o755)
        for source, name in [
            (sources["busybox"], "bin/busybox"),
            (sources["agent"], "sbin/capsid-agent"),
            (sources["runtime_init"], "init"),
        ]:
            shutil.copyfile(source, runtime / name)
            (runtime / name).chmod(0o755)
        (runtime / "bin/sh").symlink_to("busybox")
        # Every guest can mount workspaces: the agent offers them when it finds
        # `/sbin/workspace-sshfs`.
        for source in sshfs_closure(sshfs):
            destination = runtime / source.relative_to("/")
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(source, destination, symlinks=True)
            for directory, _, _ in os.walk(destination):
                Path(directory).chmod(0o755)
        (runtime / "sbin/workspace-sshfs").symlink_to(sshfs / "bin/sshfs")
        make_disk(staging / "runtime.ext4", runtime, size_mib=256)
        program = staging / ISOLATE_PROGRAM
        shutil.copyfile(sources["isolate"], program)
        subprocess.run(["strip", str(program)], check=True)
        isolate_archive(program, staging / ISOLATE_ARCHIVE)
        shutil.copyfile(sources["kernel"], staging / "vmlinux")
        shutil.copyfile(sources["agent"], staging / "capsid-agent")
        (staging / "capsid-agent").chmod(0o755)
        artifacts = {}
        for name in (
            "vmlinux",
            "builder.ext4",
            "runtime.ext4",
            "capsid-agent",
            ISOLATE_ARCHIVE,
        ):
            path = staging / name
            checksum = digest(path)
            immutable = f"{checksum}-{name}"
            path.chmod(0o555 if name == "capsid-agent" else 0o444)
            with path.open("rb") as source:
                os.fsync(source.fileno())
            try:
                os.link(path, output / immutable)
            except FileExistsError:
                assert digest(output / immutable) == checksum
            artifacts[name] = {
                "path": immutable,
                "digest": f"sha256:{checksum}",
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
