#!/usr/bin/env python3
"""Build a release in `dist/VERSION/`, in `nix develop`:

- `capsid-VERSION-x86_64-linux.tar.gz`: what a server runs, a static `capsid`,
  Firecracker and the jailer, and the guest assets, with `release.json`;
- `capsid-command-VERSION-x86_64-linux.tar.gz`: `capsid` alone;
- `capsid-VERSION-sources.tar.gz`, with `--sources`: this commit, and the sources
  of the programs that others wrote;
- `install.sh`, which installs one of the first two, and `SHA256SUMS`.
"""

import argparse
import gzip
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tomllib
from pathlib import Path

import scratch
from build_builder import TOOLS
from guest_images import build_guest_packages, digest, rust_sysroot
from repository import REPO

ARCHITECTURE = "x86_64"
RELEASE_SCHEMA = 1
# Starting value: the host's cores, less two for the rest of the machine.
JOBS = os.environ.get("CARGO_BUILD_JOBS") or max(1, (os.cpu_count() or 4) - 2)
FIRECRACKER_PROGRAMS = ("firecracker", "jailer")
# What is linked into `capsid` itself.
COMMAND_LICENSES = (
    "README.md",
    "capsid.txt",
    "crates.html",
    "musl.txt",
    "novnc.txt",
    "rust.html",
)
LICENSES_README = """\
# Licenses

Capsid is under the Apache License 2.0, which is in `capsid.txt`.
Its programs also contain the crates in `crates.html`, Rust's standard library, whose licenses are in `rust.html`, musl, and noVNC.
Every other file here has the licenses of one program that comes with Capsid, and of the libraries linked into it.

The sources of these programs are in `capsid-{version}-sources.tar.gz`, beside the archive that this file came in, at <https://github.com/tinrab/capsid/releases/tag/v{version}>.
"""


def archive_name(top):
    """The file that holds the directory `top`, such as `capsid-VERSION`."""
    return f"{top}-{ARCHITECTURE}-linux.tar.gz"


def workspace_version():
    manifest = tomllib.loads((REPO / "crates/capsid/Cargo.toml").read_text())
    return manifest["package"]["version"]


def built_release(version):
    """The archive for servers, where a build of `version` leaves it."""
    return REPO / "dist" / version / archive_name(f"capsid-{version}")


def output(*command):
    return subprocess.check_output(command, cwd=REPO, text=True).strip()


def nix_build(package):
    return Path(
        output("nix", "build", f"{REPO}#{package}", "--no-link", "--print-out-paths")
    )


def copy(source, destination, mode=0o644):
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    destination.chmod(mode)


def write_licenses(directory, version):
    """The licenses of all that is in a release, one file for each program."""
    for source in sorted(nix_build("third-party-licenses").iterdir()):
        copy(source, directory / source.name)
    copy(REPO / "LICENSE", directory / "capsid.txt")
    copy(REPO / "crates/capsid-screen/src/viewer.licenses.txt", directory / "novnc.txt")
    rust = rust_sysroot() / "share/doc/rust/COPYRIGHT-library.html"
    copy(rust, directory / "rust.html")
    crates = directory / "crates.html"
    # Offline, `cargo about` asks no other service about a license, and needs
    # the crates of every platform.
    subprocess.run(["cargo", "fetch", "--locked"], cwd=REPO, check=True)
    subprocess.run(
        ["cargo", "about", "generate", "--workspace", "--locked", "--offline"]
        + ["--fail", "about.hbs", "--output-file", str(crates)],
        cwd=REPO,
        check=True,
    )
    (directory / "README.md").write_text(LICENSES_README.format(version=version))
    guest_tools = [tool.removeprefix("CAPSID_GUEST_").lower() for tool in TOOLS]
    for program in ("firecracker", "v8", *guest_tools):
        if not (directory / f"{program}.txt").is_file():
            raise SystemExit(f"nix/third-party.nix has no licenses for {program}")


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
    bundle = guest / "builder.json"
    assets = json.loads(bundle.read_text())
    runtime = assets["artifacts"]["runtime.ext4"]
    disk = guest / runtime["path"]
    disk.chmod(0o644)
    subprocess.run(["tune2fs", "-L", version[:16], str(disk)], check=True)
    changed = digest(disk)
    runtime["path"] = f"{changed}-runtime.ext4"
    runtime["digest"] = f"sha256:{changed}"
    disk.rename(guest / runtime["path"])
    bundle.write_text(json.dumps(assets, indent=2) + "\n")


def pack(destination, entries):
    """A tar of files and directories under the names in `entries`, sorted, with
    owner 0 and time 0, so the same files give the same archive."""

    def plain(entry):
        entry.uid = entry.gid = 0
        entry.uname = entry.gname = ""
        entry.mtime = 0
        entry.mode = 0o755 if entry.isdir() or entry.mode & 0o111 else 0o644
        return entry

    with (
        destination.open("wb") as file,
        gzip.GzipFile("", "wb", compresslevel=6, fileobj=file, mtime=0) as compressed,
        tarfile.open(
            fileobj=compressed, mode="w|", format=tarfile.PAX_FORMAT
        ) as archive,
    ):
        for name, source in sorted(entries.items()):
            for path in [source, *sorted(source.rglob("*"))]:
                # Equal files in the Nix store can be one file with several
                # links, which would become links in the archive.
                archive.inodes.clear()
                archive.add(
                    path,
                    arcname=Path(name, path.relative_to(source)).as_posix(),
                    recursive=False,
                    filter=plain,
                )


def pack_sources(destination, top, temporary):
    """This commit and the sources of others, under the names that `nix-store
    --add-fixed` needs."""
    checkout = temporary / "checkout"
    checkout.mkdir()
    archive = subprocess.check_output(["git", "archive", "HEAD"], cwd=REPO)
    subprocess.run(["tar", "-x", "-C", checkout], input=archive, check=True)
    third_party = nix_build("third-party-sources")
    entries = {
        f"{top}/{link.relative_to(third_party)}": link.resolve(strict=True)
        for link in third_party.rglob("*")
        if link.is_symlink()
    }
    entries[f"{top}/capsid"] = checkout
    entries[f"{top}/README.md"] = REPO / "nix/SOURCES.md"
    pack(destination, entries)


def install_script(version, release, command):
    values = {
        "@VERSION@": version,
        "@RELEASE_SHA256@": digest(release),
        "@COMMAND_SHA256@": digest(command),
    }
    script = (REPO / "scripts/install.sh.in").read_text()
    for name, value in values.items():
        script = script.replace(name, value)
    return script


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--output", type=Path, default=REPO / "dist")
    parser.add_argument(
        "--version",
        help="Build a release of this version with other guest assets, for suites that upgrade",
    )
    parser.add_argument(
        "--sources",
        action="store_true",
        help="Also pack the sources, which a published release needs; the checkout must be clean",
    )
    args = parser.parse_args()
    if args.version:
        os.environ["CAPSID_RELEASE_VERSION"] = args.version
    if not os.environ.get("CC_x86_64_unknown_linux_musl"):
        parser.error("enter nix develop to select the musl compiler")
    if args.sources and output("git", "status", "--porcelain"):
        parser.error("commit or remove the changes: the sources are those of HEAD")

    built = build_guest_packages(["capsid"], jobs=JOBS) / "capsid"
    releases = args.output.resolve()
    releases.mkdir(parents=True, exist_ok=True)
    with scratch.TemporaryDirectory(prefix=".release-", dir=releases) as directory:
        temporary = Path(directory)
        root = temporary / "release"
        copy(built, root / "bin/capsid", 0o755)
        subprocess.run(["strip", str(root / "bin/capsid")], check=True)
        report = json.loads(output(root / "bin/capsid", "--json", "version"))
        version = report["version"]
        firecracker = nix_build("firecracker")
        for program in FIRECRACKER_PROGRAMS:
            copy(firecracker / "bin" / program, root / "bin" / program, 0o755)
        write_licenses(root / "share/licenses", version)
        subprocess.run(
            [
                sys.executable,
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

        files = temporary / version
        files.mkdir()
        top = f"capsid-{version}"
        archive = files / archive_name(top)
        pack(archive, {top: root})
        top = f"capsid-command-{version}"
        command = files / archive_name(top)
        parts = ["bin/capsid", *(f"share/licenses/{name}" for name in COMMAND_LICENSES)]
        pack(command, {f"{top}/{part}": root / part for part in parts})
        if args.sources:
            top = f"capsid-{version}-sources"
            pack_sources(files / f"{top}.tar.gz", top, temporary)
        (files / "install.sh").write_text(install_script(version, archive, command))
        sums = [f"{digest(path)}  {path.name}\n" for path in sorted(files.iterdir())]
        (files / "SHA256SUMS").write_text("".join(sums))

        destination = releases / version
        if destination.exists():
            shutil.rmtree(destination)
        files.rename(destination)
    print(destination)


if __name__ == "__main__":
    main()
