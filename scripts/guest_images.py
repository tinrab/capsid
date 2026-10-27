"""Image helpers for trusted development fixtures. Never mount images on the host."""

import hashlib
import os
import re
import shlex
import shutil
import subprocess
import tarfile
import uuid
from pathlib import Path

import scratch

CONTROLLER_SCHEMA_VERSION = int(
    re.search(
        r"pub const CONTROLLER_SCHEMA_VERSION: u32 = (\d+);",
        (Path(__file__).resolve().parent.parent / "cell/src/store.rs").read_text(),
    )[1]
)
PROTOCOL_VERSION = int(
    re.search(
        r"pub const VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/lib.rs"
        ).read_text(),
    )[1]
)
EGRESS_VERSION = int(
    re.search(
        r"pub const EGRESS_VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/lib.rs"
        ).read_text(),
    )[1]
)
PRIVATE_NETWORK_VERSION = int(
    re.search(
        r"pub const PRIVATE_NETWORK_VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/lib.rs"
        ).read_text(),
    )[1]
)


FILESYSTEM_TEMPLATE_VERSION = int(
    re.search(
        r"pub const FILESYSTEM_TEMPLATE_VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/lib.rs"
        ).read_text(),
    )[1]
)

TCP_FORWARDING_VERSION = int(
    re.search(
        r"pub const VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/forwarding.rs"
        ).read_text(),
    )[1]
)
VOLUME_MOUNT_VERSION = int(
    re.search(
        r"pub const VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/volume.rs"
        ).read_text(),
    )[1]
)
BUILDER_PROTOCOL_VERSION = int(
    re.search(
        r"pub const BUILDER_PROTOCOL_VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-image/src/builder.rs"
        ).read_text(),
    )[1]
)
BUILDER_BUNDLE_SCHEMA = int(
    re.search(
        r"pub const BUNDLE_SCHEMA_VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-image/src/builder.rs"
        ).read_text(),
    )[1]
)
BUILDER_PREPARER = re.search(
    r'pub const PREPARER: &str = "([^"]+)";',
    (Path(__file__).resolve().parent.parent / "cell-image/src/builder.rs").read_text(),
)[1]

READINESS_VERSION = int(
    re.search(
        r"pub const VERSION: u32 = (\d+);",
        (
            Path(__file__).resolve().parent.parent / "cell-protocol/src/readiness.rs"
        ).read_text(),
    )[1]
)

FIXTURE_PROCESS = {
    "user": "0",
    "working_directory": "/",
    "stop_signal": 15,
    "readiness": {"kind": "file", "path": "/ready"},
}

TRUSTED_DISK_CONFIG = Path(__file__).with_name("trusted-mke2fs.conf")
TRUSTED_DISK_EPOCH = 1_700_000_000


def trusted_formatter():
    selected = shutil.which("mkfs.ext4")
    if selected is None:
        raise FileNotFoundError("missing mkfs.ext4; enter nix develop")
    return Path(selected).resolve()


def build_guest_packages(repo, packages, target="x86_64-unknown-linux-musl"):
    """Build with the host Rust toolchain without embedding checkout/cache paths."""
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", repo / "target"))
    if not target_dir.is_absolute():
        target_dir = repo / target_dir
    target_dir = target_dir.resolve()
    cargo_home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")).resolve()
    flags = (
        os.environ["CARGO_ENCODED_RUSTFLAGS"].split("\x1f")
        if os.environ.get("CARGO_ENCODED_RUSTFLAGS")
        else shlex.split(os.environ.get("RUSTFLAGS", ""))
    )
    flags += [
        f"--remap-path-prefix={cargo_home}=/cargo",
        f"--remap-path-prefix={repo}=/cell",
        f"--remap-path-prefix={target_dir}=/cell/target",
    ]
    command = [
        "cargo",
        "build",
        "--release",
        "--locked",
        "--jobs",
        "2",
        "--target",
        target,
    ]
    for package in packages:
        command.extend(["-p", package])
    subprocess.run(
        command,
        cwd=repo,
        check=True,
        env=dict(
            os.environ,
            CARGO_ENCODED_RUSTFLAGS="\x1f".join(flags),
            CARGO_INCREMENTAL="0",
        ),
    )
    return target_dir / target / "release"


def trusted_archive(source, destination):
    """Pack initial managed files with stable ordering, owners, and timestamps."""
    source = source.resolve()
    with tarfile.open(destination, "w", format=tarfile.PAX_FORMAT) as archive:
        nodes = [
            source,
            *sorted(
                source.rglob("*"), key=lambda path: path.relative_to(source).as_posix()
            ),
        ]
        for path in nodes:
            name = "." if path == source else path.relative_to(source).as_posix()
            entry = archive.gettarinfo(str(path), arcname=name)
            if not (entry.isdir() or entry.isfile() or entry.issym() or entry.islnk()):
                raise ValueError(f"unsupported trusted fixture entry: {name}")
            entry.uid = entry.gid = 0
            entry.uname = entry.gname = ""
            entry.mtime = TRUSTED_DISK_EPOCH
            entry.pax_headers = {}
            if path == source:
                entry.mode = 0o755
            if entry.isfile():
                with path.open("rb") as payload:
                    archive.addfile(entry, payload)
            else:
                archive.addfile(entry)


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def make_disk(path, source=None, size_mib=32):
    """Create an initial trusted disk; never use this on guest-modified data."""
    with scratch.TemporaryDirectory(
        prefix=".trusted-disk-", dir=path.parent
    ) as temporary:
        archive = Path(temporary) / "source.tar"
        if source is not None:
            trusted_archive(source, archive)
        identity = uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"cell-trusted-ext4-v1:{size_mib}:{digest(TRUSTED_DISK_CONFIG)}:{digest(archive) if source is not None else 'empty'}",
        )
        capacity = size_mib * 1024 * 1024
        with path.open("xb") as output:
            os.posix_fallocate(output.fileno(), 0, capacity)
        args = [
            str(trusted_formatter()),
            "-q",
            "-F",
            "-b",
            "4096",
            "-I",
            "256",
            "-m",
            "0",
            "-o",
            "Linux",
            "-T",
            "cell_trusted",
            "-U",
            str(identity),
            "-E",
            f"root_owner=0:0,lazy_itable_init=0,lazy_journal_init=0,nodiscard,hash_seed={identity}",
        ]
        if source is not None:
            args += ["-d", str(archive)]
        subprocess.run(
            [*args, str(path)],
            check=True,
            timeout=60,
            env=dict(
                os.environ,
                MKE2FS_CONFIG=str(TRUSTED_DISK_CONFIG),
                E2FSPROGS_FAKE_TIME=str(TRUSTED_DISK_EPOCH),
                SOURCE_DATE_EPOCH=str(TRUSTED_DISK_EPOCH),
                MKE2FS_DEVICE_SECTSIZE="512",
                MKE2FS_DEVICE_PHYS_SECTSIZE="512",
            ),
        )
        with path.open("r+b") as output:
            os.posix_fallocate(output.fileno(), 0, capacity)
            os.fsync(output.fileno())
        if path.stat().st_blocks * 512 < capacity:
            raise RuntimeError("trusted disk did not retain its physical allocation")
