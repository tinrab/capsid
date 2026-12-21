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

# The image that builds run: BuildKit, runc, and CA certificates from Nix, with
# busybox for the wrapper's shell. The daemon imports it into no project.
BUILDKIT_ARCHIVE = "buildkit.oci.tar"
BUILDKIT_DIRECTORIES = (
    "bin",
    "dev",
    "proc",
    "sys",
    "run",
    "etc",
    "var",
    "var/lib",
    "var/lib/buildkit",
    "context",
    "out",
)
BUSYBOX_APPLETS = ("sh", "cat", "kill", "mkdir", "sleep", "ls", "mount", "rm")

# Starts buildkitd, runs one `buildctl build` with the wrapper's arguments, and
# stops the daemon; the overlay snapshotter can't stack on the guest's overlay
# root, so BuildKit copies layers instead.
BUILD_WRAPPER = """#!/bin/sh
set -eu
socket=unix:///run/buildkit/buildkitd.sock
mkdir -p /run/buildkit
# runc puts each step in a cgroup.
if [ ! -e /sys/fs/cgroup/cgroup.controllers ]; then
  mount -t cgroup2 cgroup2 /sys/fs/cgroup
fi
buildkitd --addr "$socket" --root /var/lib/buildkit \\
  --oci-worker-snapshotter=native >/tmp/buildkitd.log 2>&1 &
daemon=$!
tries=0
until buildctl --addr "$socket" debug workers >/dev/null 2>&1; do
  tries=$((tries + 1))
  if [ "$tries" -gt 300 ] || ! kill -0 "$daemon" 2>/dev/null; then
    cat /tmp/buildkitd.log >&2
    exit 1
  fi
  sleep 0.1
done
status=0
buildctl --addr "$socket" build "$@" || status=$?
kill "$daemon"
wait "$daemon" || true
exit "$status"
"""


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def directories(layer, names, mode=0o755):
    for name in names:
        entry = tarfile.TarInfo(name)
        entry.type, entry.mode, entry.mtime = tarfile.DIRTYPE, mode, 0
        layer.addfile(entry)


def file_entry(layer, name, data, mode=0o755):
    entry = tarfile.TarInfo(name)
    entry.size, entry.mode, entry.mtime = len(data), mode, 0
    layer.addfile(entry, io.BytesIO(data))


def isolate_archive(program, destination):
    """Pack `program` as a one-layer OCI archive with stable bytes."""
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as layer:
        directories(layer, ISOLATE_DIRECTORIES)
        directories(layer, ["tmp"], 0o1777)
        file_entry(layer, ISOLATE_PROGRAM, program.read_bytes())
    oci_archive(
        stream.getvalue(),
        {
            "Cmd": [f"/{ISOLATE_PROGRAM}", "serve"],
            "Env": ["PATH=/"],
            "WorkingDir": "/",
            "User": "0",
            "StopSignal": "SIGTERM",
        },
        destination,
    )


def normalized(entry):
    """A Nix store entry with fixed owners and times, for stable bytes."""
    entry.uid = entry.gid = 0
    entry.uname = entry.gname = ""
    entry.mtime = 0
    return entry


def buildkit_archive(busybox, buildkit, runc, cacert, destination):
    """Pack BuildKit, runc, and their Nix closures with busybox and the
    `capsid-build` wrapper as a one-layer OCI archive with stable bytes."""
    closure = subprocess.run(
        ["nix-store", "--query", "--requisites", str(buildkit), str(runc), str(cacert)],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    ).stdout.split()
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.PAX_FORMAT) as layer:
        directories(layer, [*BUILDKIT_DIRECTORIES, "nix", "nix/store"])
        directories(layer, ["tmp"], 0o1777)
        file_entry(layer, "bin/busybox", busybox.read_bytes())
        for applet in BUSYBOX_APPLETS:
            entry = tarfile.TarInfo(f"bin/{applet}")
            entry.type, entry.linkname, entry.mtime = tarfile.SYMTYPE, "busybox", 0
            layer.addfile(entry)
        file_entry(layer, "bin/capsid-build", BUILD_WRAPPER.encode())
        for path in sorted(closure):
            layer.add(path, arcname=path.lstrip("/"), filter=normalized)
    oci_archive(
        stream.getvalue(),
        {
            "Cmd": ["/bin/sleep", "infinity"],
            "Env": [
                f"PATH=/bin:{buildkit}/bin:{runc}/bin",
                f"SSL_CERT_FILE={cacert}/etc/ssl/certs/ca-bundle.crt",
            ],
            "WorkingDir": "/",
            "User": "0",
            "StopSignal": "SIGTERM",
        },
        destination,
    )


def oci_archive(raw, process, destination):
    """Write the layer `raw` with the process settings `process` as an OCI
    archive with stable bytes."""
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
                "config": process,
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
        "CAPSID_GUEST_BUILDKIT",
        "CAPSID_GUEST_RUNC",
        "CAPSID_GUEST_CACERT",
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
        "buildkitd": Path(os.environ["CAPSID_GUEST_BUILDKIT"]) / "bin/buildkitd",
        "runc": Path(os.environ["CAPSID_GUEST_RUNC"]) / "bin/runc",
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
            "etc",
        ):
            (runtime / name).mkdir(parents=True)
            (runtime / name).chmod(0o755)
        for source, name in [
            (sources["busybox"], "bin/busybox"),
            (sources["agent"], "sbin/capsid-agent"),
            (sources["mke2fs"], "sbin/mke2fs"),
            (sources["runtime_init"], "init"),
        ]:
            shutil.copyfile(source, runtime / name)
            (runtime / name).chmod(0o755)
        (runtime / "bin/sh").symlink_to("busybox")
        # The agent formats encrypted volumes with the same settings.
        shutil.copyfile(TRUSTED_DISK_CONFIG, runtime / "etc/mke2fs.conf")
        (runtime / "etc/mke2fs.conf").chmod(0o644)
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
        buildkit_archive(
            sources["busybox"],
            Path(os.environ["CAPSID_GUEST_BUILDKIT"]),
            Path(os.environ["CAPSID_GUEST_RUNC"]),
            Path(os.environ["CAPSID_GUEST_CACERT"]),
            staging / BUILDKIT_ARCHIVE,
        )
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
            BUILDKIT_ARCHIVE,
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
