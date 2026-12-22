#!/usr/bin/env python3
"""Build a release: a static `capsid`, Firecracker and the jailer, and the guest
assets, with `release.json`, packed as `dist/capsid-VERSION-x86_64-linux.tar.zst`
beside `dist/SHA256SUMS`. Run it in `nix develop`."""

import argparse
import json
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

import scratch
from compression import zstd
from guest_images import build_guest_packages, digest

REPO = Path(__file__).resolve().parent.parent
TARGET = "x86_64-unknown-linux-musl"
ARCHITECTURE = "x86_64"
RELEASE_SCHEMA = 1
# Starting value: the host's cores, less two for the rest of the machine.
JOBS = os.environ.get("CARGO_BUILD_JOBS") or max(1, (os.cpu_count() or 4) - 2)
FIRECRACKER_FILES = {
    "bin/firecracker": "bin/firecracker",
    "bin/jailer": "bin/jailer",
    "share/doc/firecracker/LICENSE": "share/firecracker/LICENSE",
    "share/doc/firecracker/NOTICE": "share/firecracker/NOTICE",
    "share/doc/firecracker/THIRD-PARTY": "share/firecracker/THIRD-PARTY",
}


def archive_name(version):
    return f"capsid-{version}-{ARCHITECTURE}-linux.tar.zst"


def firecracker():
    built = subprocess.run(
        ["nix", "build", f"{REPO}#firecracker", "--no-link", "--print-out-paths"],
        check=True,
        capture_output=True,
        text=True,
    )
    return Path(built.stdout.strip())


def manifest(root, version, formats):
    files = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            files[path.relative_to(root).as_posix()] = {
                "digest": f"sha256:{digest(path)}",
                "size_bytes": path.stat().st_size,
                "executable": bool(path.stat().st_mode & 0o111),
            }
    return {
        "schema_version": RELEASE_SCHEMA,
        "version": version,
        "architecture": ARCHITECTURE,
        "formats": formats,
        "files": files,
    }


def change_assets(guest, version):
    """Give the runtime disk another digest, as nearly every release does."""
    manifest = guest / "builder.json"
    assets = json.loads(manifest.read_text())
    runtime = assets["artifacts"]["runtime.ext4"]
    disk = guest / runtime["path"]
    disk.chmod(0o644)
    subprocess.run(["tune2fs", "-L", version[:16], str(disk)], check=True)
    changed = digest(disk)
    runtime["path"] = f"{changed}-runtime.ext4"
    runtime["digest"] = f"sha256:{changed}"
    disk.rename(guest / runtime["path"])
    manifest.write_text(json.dumps(assets, indent=2) + "\n")


def pack(root, top, destination):
    """A tar with sorted entries, owner 0, and time 0, so the same files give
    the same archive."""

    def plain(entry):
        entry.uid = entry.gid = 0
        entry.uname = entry.gname = ""
        entry.mtime = 0
        entry.mode = 0o755 if entry.isdir() or entry.mode & 0o111 else 0o644
        return entry

    with zstd.open(destination, "wb") as compressed:
        with tarfile.open(
            fileobj=compressed, mode="w|", format=tarfile.PAX_FORMAT
        ) as archive:
            for path in [root, *sorted(root.rglob("*"))]:
                name = top if path == root else f"{top}/{path.relative_to(root)}"
                archive.add(path, arcname=name, recursive=False, filter=plain)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=REPO / "dist")
    parser.add_argument(
        "--version",
        help="Build a release of this version with other guest assets, for suites that upgrade",
    )
    args = parser.parse_args()
    if args.version:
        os.environ["CAPSID_RELEASE_VERSION"] = args.version
    if not os.environ.get("CC_x86_64_unknown_linux_musl"):
        parser.error("enter nix develop to select the musl compiler")

    built = build_guest_packages(REPO, ["capsid"], TARGET, jobs=JOBS) / "capsid"
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    with scratch.TemporaryDirectory(prefix=".release-", dir=output) as temporary:
        root = Path(temporary) / "release"
        (root / "bin").mkdir(parents=True)
        shutil.copyfile(built, root / "bin/capsid")
        subprocess.run(["strip", str(root / "bin/capsid")], check=True)
        (root / "bin/capsid").chmod(0o755)
        report = json.loads(
            subprocess.run(
                [str(root / "bin/capsid"), "--json", "version"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
        )
        version = report["version"]
        source = firecracker()
        for name, destination in FIRECRACKER_FILES.items():
            (root / destination).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / name, root / destination)
            (root / destination).chmod(0o755 if name.startswith("bin/") else 0o644)
        subprocess.run(
            [
                "python3",
                str(REPO / "scripts/build_builder.py"),
                "--output",
                str(root / "guest"),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        if args.version:
            change_assets(root / "guest", args.version)
        release = manifest(root, version, report["formats"])
        (root / "release.json").write_text(json.dumps(release, indent=2) + "\n")
        name = archive_name(version)
        partial = Path(temporary) / name
        pack(root, f"capsid-{version}", partial)
        os.replace(partial, output / name)
    sums = [
        f"{digest(archive)}  {archive.name}\n"
        for archive in sorted(output.glob(f"capsid-*-{ARCHITECTURE}-linux.tar.zst"))
    ]
    (output / "SHA256SUMS").write_text("".join(sums))
    print(output / name)


if __name__ == "__main__":
    main()
