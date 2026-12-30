#!/usr/bin/env python3
"""Build the guest asset bundle: the kernel, the disks of the builder VM and of every
guest, and the images of script hosts and of `capsid build`."""

import argparse
import io
import json
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

from guest_images import (
    BUILDER_BUNDLE_SCHEMA,
    BUILDER_PREPARER,
    BUILDER_PROTOCOL_VERSION,
    PROTOCOL_VERSION,
    REPO,
    TRUSTED_DISK_CONFIG,
    artifact,
    build_guest_packages,
    guest_tree,
    make_disk,
    oci_archive,
    oci_files,
)

# The pinned guest tools that `nix develop` selects.
TOOLS = (
    "CAPSID_GUEST_KERNEL",
    "CAPSID_GUEST_BUSYBOX",
    "CAPSID_GUEST_UMOCI",
    "CAPSID_GUEST_MKE2FS",
    "CAPSID_GUEST_SSHFS",
    "CAPSID_GUEST_BUILDKIT",
    "CAPSID_GUEST_RUNC",
    "CAPSID_GUEST_CACERT",
)

# The image that script hosts run: `capsid-isolate` and the directories that a
# runtime mounts over, and no shell. The daemon imports it into no project.
ISOLATE_ARCHIVE = "capsid-isolate.oci.tar"
ISOLATE_PROGRAM = "capsid-isolate"
ISOLATE_DIRECTORIES = ("dev", "proc", "sys", "run", "etc", "var", "var/lib")

# The image that builds run: BuildKit, runc, and CA certificates, with busybox
# for the wrapper's shell. The daemon imports it into no project.
BUILDKIT_ARCHIVE = "buildkit.oci.tar"
BUILDKIT_DIRECTORIES = (
    "bin",
    "dev",
    "proc",
    "sys",
    "run",
    "etc",
    "etc/ssl",
    "etc/ssl/certs",
    "var",
    "var/lib",
    "context",
    "out",
)
CERTIFICATES = "etc/ssl/certs/ca-certificates.crt"
BUSYBOX_APPLETS = (
    "sh",
    "base64",
    "cat",
    "cp",
    "df",
    "kill",
    "ls",
    "mkdir",
    "mkfifo",
    "rm",
    "sleep",
    "tail",
    "tee",
)

# Runs one `buildctl build` with the wrapper's arguments on a buildkitd of its own.
# A sandbox with a volume at /cache keeps BuildKit's files there, and otherwise
# where one with `containers` keeps those; /cache-in and /cache-out have the
# exported cache of the build before and after this one. BUILD_LOGINS says which
# secret file has the password of which registry and user. A Dockerfile that
# doesn't build isn't a failure of the sandbox, whose datasets would be dropped: it
# leaves the end of BuildKit's output in place of the image, and the exported cache
# as it was.
BUILD_WRAPPER = """#!/bin/sh
set -eu
socket=unix:///run/buildkit/buildkitd.sock
mkdir -p /run/buildkit/docker

stop() {
  kill "$daemon" 2>/dev/null || true
  wait "$daemon" || true
}

start() {
  buildkitd --addr "$socket" --root "$1" \\
    --oci-worker-snapshotter=overlayfs >/tmp/buildkitd.log 2>&1 &
  daemon=$!
  tries=0
  until buildctl --addr "$socket" debug workers >/dev/null 2>&1; do
    tries=$((tries + 1))
    if [ "$tries" -gt 300 ] || ! kill -0 "$daemon" 2>/dev/null; then
      stop
      return 1
    fi
    sleep 0.1
  done
}

start_cached() {
  start /cache/buildkit || return 1
  # BuildKit updates its copy of the last context, whatever image that was for, and
  # takes a file for unchanged if its size and time are. All files of a dataset or a
  # bundle have the same time, so every build has to start without a copy.
  buildctl --addr "$socket" prune --filter type==source.local >/dev/null || return 1
  # BuildKit makes room itself only a while after a build.
  size=$(df -Pm /cache | { read -r _; read -r _ size _; echo "$size"; })
  buildctl --addr "$socket" prune \\
    --keep-storage $((size * 3 / 4)) --free-storage $((size / 5)) >/dev/null || return 1
}

if [ -d /cache ]; then
  if ! start_cached; then
    echo "BuildKit can't use its cache, which starts over" >&2
    stop
    rm -rf /cache/buildkit
    start_cached || { cat /tmp/buildkitd.log >&2; exit 1; }
  fi
else
  start /var/lib/containers/buildkit || { cat /tmp/buildkitd.log >&2; exit 1; }
fi

logins=
while read -r file registry user; do
  [ -n "$file" ] || continue
  [ "$registry" != docker.io ] || registry=https://index.docker.io/v1/
  auth=$({ printf '%s:' "$user"; cat "/run/capsid/secrets/$file"; } | base64 -w 0)
  logins="$logins${logins:+,}\\"$registry\\":{\\"auth\\":\\"$auth\\"}"
done <<LOGINS
${BUILD_LOGINS:-}
LOGINS
echo "{\\"auths\\":{$logins}}" >/run/buildkit/docker/config.json

[ ! -f /cache-in/index.json ] || set -- "$@" --import-cache type=local,src=/cache-in
[ ! -d /cache-out ] || set -- "$@" \\
  --export-cache type=local,dest=/cache-out,mode=max,ignore-error=true

mkfifo /tmp/output
tee /tmp/build.log </tmp/output >&2 &
tee=$!
DOCKER_CONFIG=/run/buildkit/docker \\
  buildctl --addr "$socket" build "$@" 2>/tmp/output &
build=$!
stopped=
trap 'stopped=1; kill "$build"' TERM
status=0
wait "$build" || status=$?
trap '' TERM
wait "$tee"
stop
[ -z "$stopped" ] || exit "$status"

if [ "$status" != 0 ]; then
  rm -f /out/image.tar
  tail -n 40 /tmp/build.log | tail -c 8192 >/out/failure.txt
  if [ -d /cache-in ]; then
    rm -rf /cache-out/*
    cp -a /cache-in/. /cache-out/
  fi
fi
"""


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
    process = {
        "Cmd": [f"/{ISOLATE_PROGRAM}", "serve"],
        "Env": ["PATH=/"],
        "WorkingDir": "/",
        "User": "0",
        "StopSignal": "SIGTERM",
    }
    oci_archive(oci_files([stream.getvalue()], process), destination)


def buildkit_archive(busybox, buildkit, runc, cacert, destination):
    """Pack BuildKit and runc with busybox and the `capsid-build` wrapper as a
    one-layer OCI archive with stable bytes."""
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.PAX_FORMAT) as layer:
        directories(layer, BUILDKIT_DIRECTORIES)
        directories(layer, ["tmp"], 0o1777)
        file_entry(layer, "bin/busybox", busybox.read_bytes())
        for applet in BUSYBOX_APPLETS:
            entry = tarfile.TarInfo(f"bin/{applet}")
            entry.type, entry.linkname, entry.mtime = tarfile.SYMTYPE, "busybox", 0
            layer.addfile(entry)
        for program in ("buildkitd", "buildctl"):
            file_entry(layer, f"bin/{program}", (buildkit / program).read_bytes())
        file_entry(layer, "bin/runc", runc.read_bytes())
        file_entry(layer, "bin/capsid-build", BUILD_WRAPPER.encode())
        file_entry(layer, CERTIFICATES, cacert.read_bytes(), 0o644)
    process = {
        "Cmd": ["/bin/sleep", "infinity"],
        "Env": ["PATH=/bin", f"SSL_CERT_FILE=/{CERTIFICATES}"],
        "WorkingDir": "/",
        "User": "0",
        "StopSignal": "SIGTERM",
    }
    oci_archive(oci_files([stream.getvalue()], process), destination)


def disk(output, name, directories, programs, size_mib):
    """Build the disk `name` from a tree that also has BusyBox, an init, and the
    trusted disks' settings, with which the builder formats application disks
    and the agent formats encrypted volumes."""
    tree = output / "tree"
    guest_tree(tree, directories, programs, ["sh"])
    shutil.copyfile(TRUSTED_DISK_CONFIG, tree / "etc/mke2fs.conf")
    (tree / "etc/mke2fs.conf").chmod(0o644)
    make_disk(output / name, tree, size_mib=size_mib)
    shutil.rmtree(tree)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not all(os.environ.get(tool) for tool in TOOLS):
        parser.error("enter nix develop to select the pinned guest tools")
    kernel, busybox, umoci, mke2fs, sshfs, buildkit, runc, cacert = (
        Path(os.environ[tool]) for tool in TOOLS
    )
    binaries = build_guest_packages(["capsid-builder", "capsid-agent"])
    # Built alone, so that its features don't change the other programs'.
    isolate = build_guest_packages(["capsid-isolate"]) / ISOLATE_PROGRAM
    output = args.output.resolve()
    output.mkdir(parents=True)
    disk(
        output,
        "builder.ext4",
        "bin sbin dev proc sys input work tmp run etc".split(),
        {
            "bin/busybox": busybox,
            "sbin/umoci": umoci,
            "sbin/mke2fs": mke2fs,
            "sbin/capsid-builder": binaries / "capsid-builder",
            "init": REPO / "guest/builder-init",
        },
        size_mib=96,
    )
    disk(
        output,
        "runtime.ext4",
        "bin sbin dev proc sys run tmp app state etc".split(),
        {
            "bin/busybox": busybox,
            "sbin/capsid-agent": binaries / "capsid-agent",
            "sbin/mke2fs": mke2fs,
            # Every guest can mount workspaces: the agent offers them when it
            # finds this program.
            "sbin/workspace-sshfs": sshfs,
            "init": REPO / "guest/init",
        },
        size_mib=64,
    )
    program = output / ISOLATE_PROGRAM
    shutil.copyfile(isolate, program)
    subprocess.run(["strip", str(program)], check=True)
    isolate_archive(program, output / ISOLATE_ARCHIVE)
    program.unlink()
    buildkit_archive(busybox, buildkit, runc, cacert, output / BUILDKIT_ARCHIVE)
    shutil.copyfile(kernel, output / "vmlinux")
    shutil.copyfile(binaries / "capsid-agent", output / "capsid-agent")
    manifest = {
        "schema_version": BUILDER_BUNDLE_SCHEMA,
        "preparer": BUILDER_PREPARER,
        "builder_protocol_version": BUILDER_PROTOCOL_VERSION,
        "guest_protocol_version": PROTOCOL_VERSION,
        "architecture": "x86_64",
        "firecracker_version": "1.17.0",
        "artifacts": {
            name: artifact(
                output / name, mode=0o555 if name == "capsid-agent" else 0o444
            )
            for name in (
                "vmlinux",
                "builder.ext4",
                "runtime.ext4",
                "capsid-agent",
                ISOLATE_ARCHIVE,
                BUILDKIT_ARCHIVE,
            )
        },
    }
    (output / "builder.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(output / "builder.json")


if __name__ == "__main__":
    main()
