"""Verify release file identities and unpack a bounded, regular-file-only node archive."""

import hashlib
import json
import os
import shutil
import struct
import tarfile
from pathlib import Path

MAX_ARCHIVE_BYTES = 2 * 1024 * 1024 * 1024


def digest(path):
    with Path(path).open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def state_versions(value):
    """Parse the two database formats declared by the packaged executable."""
    if (
        not isinstance(value, dict)
        or set(value) != {"controller", "worker"}
        or any(
            type(version) is not int or not 1 <= version <= 2147483647
            for version in value.values()
        )
    ):
        raise ValueError("invalid release state versions")
    return value


def secret_service_version(value):
    """Zero means the release predates explicit controller key configuration."""
    if type(value) is not int or value not in {0, 1}:
        raise ValueError("unsupported managed secret service version")
    return value


def static_elf(path):
    """Reject foreign machines, ELF interpreters, and dynamic shared dependencies."""
    with path.open("rb") as source:
        header = source.read(64)
        if len(header) != 64 or header[:7] != b"\x7fELF\x02\x01\x01":
            raise ValueError(f"expected a Linux x86-64 ELF executable: {path}")
        fields = struct.unpack("<16sHHIQQQIHHHHHH", header)
        if (
            fields[1] not in (2, 3)
            or fields[2] != 62
            or fields[9] != 56
            or not 0 < fields[10] <= 4096
        ):
            raise ValueError(f"unsupported ELF executable: {path}")
        size = os.fstat(source.fileno()).st_size
        for index in range(fields[10]):
            source.seek(fields[5] + index * 56)
            data = source.read(56)
            if len(data) != 56:
                raise ValueError(f"truncated ELF program headers: {path}")
            segment = struct.unpack("<IIQQQQQQ", data)
            if segment[0] == 3:
                raise ValueError(f"executable needs a host ELF interpreter: {path}")
            if segment[0] == 2:
                if segment[5] > 1024 * 1024 or segment[2] + segment[5] > size:
                    raise ValueError(f"invalid ELF dynamic segment: {path}")
                source.seek(segment[2])
                dynamic = source.read(segment[5])
                if len(dynamic) % 16 or any(
                    tag == 1 for tag, _ in struct.iter_unpack("<qQ", dynamic)
                ):
                    raise ValueError(f"executable needs shared libraries: {path}")


def verify(root):
    root = root.resolve(strict=True)
    path = root / "release.json"
    if path.is_symlink() or path.stat().st_size > 64 * 1024:
        raise ValueError("invalid release manifest")
    manifest = json.loads(path.read_bytes())
    if manifest.get("schema_version") != 1 or manifest.get("platform") != "linux/amd64":
        raise ValueError("unsupported release manifest")
    if manifest.get("service_roles", ["controller"]) not in (
        ["controller"],
        ["controller", "worker"],
    ):
        raise ValueError("unsupported release service roles")
    options = manifest.get("worker_service_options_version", 0)
    if type(options) is not int or options not in {0, 1}:
        raise ValueError("unsupported worker service options version")
    if "state_versions" in manifest:
        state_versions(manifest["state_versions"])
    secret_service_version(manifest.get("managed_secret_service_version", 0))
    files = manifest.get("files")
    if not isinstance(files, dict) or not 1 <= len(files) <= 64:
        raise ValueError("invalid release file list")
    actual = set()
    for path in root.rglob("*"):
        if path.is_symlink() or not (path.is_dir() or path.is_file()):
            raise ValueError(f"unsupported release entry: {path}")
        if path.is_file() and path != root / "release.json":
            actual.add(path.relative_to(root).as_posix())
    if actual != set(files):
        raise ValueError("release files differ from manifest")
    for relative, record in files.items():
        path = root / relative
        if (
            path.stat().st_size != record["size_bytes"]
            or digest(path) != record["sha256"]
            or path.stat().st_mode & 0o777 != record["mode"]
        ):
            raise ValueError(f"release file identity mismatch: {relative}")
    for name in ("cell", "firecracker", "jailer", "mkfs.ext4"):
        static_elf(root / "bin" / name)
    return manifest


def unpack(archive_path, root):
    """Only a new destination is accepted; no links, devices, or partial publication."""
    root.mkdir(mode=0o700)
    total, names = 0, set()
    try:
        with tarfile.open(archive_path, "r:gz") as archive:
            for entry in archive:
                relative = Path(entry.name)
                if (
                    relative.is_absolute()
                    or ".." in relative.parts
                    or entry.name in names
                ):
                    raise ValueError("invalid or duplicate release archive path")
                names.add(entry.name)
                if (
                    len(names) > 128
                    or not (entry.isdir() or entry.isreg())
                    or entry.mode & 0o7000
                ):
                    raise ValueError("unsupported release archive entry")
                total += entry.size
                if total > MAX_ARCHIVE_BYTES:
                    raise ValueError("release archive exceeds expanded byte limit")
                destination = root / relative
                if entry.isdir():
                    destination.mkdir(parents=True, exist_ok=True)
                else:
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    with (
                        archive.extractfile(entry) as source,
                        destination.open("xb") as target,
                    ):
                        shutil.copyfileobj(source, target)
                    destination.chmod(entry.mode & 0o777)
        return verify(root)
    except BaseException:
        shutil.rmtree(root)
        raise
