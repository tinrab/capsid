"""Image helpers for trusted development fixtures. Never mount images on the host."""

import base64
import gzip
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import subprocess
import tarfile
import uuid
from pathlib import Path

import scratch
from repository import REPO


def rust_constant(path, name):
    """The value of a Rust constant, a number or a string, in a file of the
    repository."""
    text = (REPO / path).read_text()
    return json.loads(re.search(rf"pub const {name}: [^=]+ = ([^;]+);", text)[1])


STATE_RECORD_VERSION = rust_constant("capsid-model/src/versions.rs", "STATE_RECORD")
PREPARED_IMAGE_VERSION = rust_constant("capsid-model/src/versions.rs", "PREPARED_IMAGE")
PROTOCOL_VERSION = rust_constant("capsid-protocol/src/lib.rs", "VERSION")
BUILDER_PROTOCOL_VERSION = rust_constant("capsid-protocol/src/builder.rs", "VERSION")
BUILDER_BUNDLE_SCHEMA = rust_constant(
    "capsid-protocol/src/builder.rs", "BUNDLE_SCHEMA_VERSION"
)
BUILDER_PREPARER = rust_constant("capsid-protocol/src/builder.rs", "PREPARER")


# The musl target that guest programs build for.
TARGET = "x86_64-unknown-linux-musl"


def boot_argument(attempt, *, network="isolated", tcp_ports=()):
    """The kernel argument that configures a VM guest agent, as unpadded URL-safe base64."""
    config = {
        "attempt": attempt,
        "platform": "vm",
        "purpose": "application",
        "network": network,
        "tcp_ports": list(tcp_ports),
    }
    encoded = base64.urlsafe_b64encode(
        json.dumps(config, separators=(",", ":")).encode()
    )
    return "capsid.boot=" + encoded.decode().rstrip("=")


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


def build_guest_packages(packages, examples=(), jobs=2):
    """Build with the host Rust toolchain without embedding checkout/cache paths."""
    target_dir = (REPO / os.environ.get("CARGO_TARGET_DIR", "target")).resolve()
    cargo_home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")).resolve()
    flags = (
        os.environ["CARGO_ENCODED_RUSTFLAGS"].split("\x1f")
        if os.environ.get("CARGO_ENCODED_RUSTFLAGS")
        else shlex.split(os.environ.get("RUSTFLAGS", ""))
    )
    flags += [
        f"--remap-path-prefix={cargo_home}=/cargo",
        f"--remap-path-prefix={REPO}=/capsid",
        f"--remap-path-prefix={target_dir}=/capsid/target",
    ]
    command = [
        "cargo",
        "build",
        "--release",
        "--locked",
        "--jobs",
        str(jobs),
        "--target",
        TARGET,
    ]
    for package in packages:
        command.extend(["-p", package])
    for example in examples:
        command.extend(["--example", example])
    subprocess.run(
        command,
        cwd=REPO,
        check=True,
        env=dict(
            os.environ,
            CARGO_ENCODED_RUSTFLAGS="\x1f".join(flags),
            CARGO_INCREMENTAL="0",
        ),
    )
    return target_dir / TARGET / "release"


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
    with Path(path).open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def holds_text(directory, text, *, except_in=None):
    """Whether a file under `directory` has `text` in it, apart from the files in a
    directory with the name `except_in`."""
    needle = text.encode()
    for path in sorted(directory.rglob("*")):
        if not path.is_file() or path.is_symlink() or except_in in path.parts:
            continue
        with path.open("rb") as file:
            tail = b""
            while chunk := file.read(1 << 24):
                if needle in tail + chunk:
                    return True
                tail = chunk[-len(needle) :]
    return False


def guest_tree(root, directories, programs, applets=()):
    """Create the `directories` under `root`, copy each of the `programs`, a map
    of paths to source files, and link the `applets` to BusyBox."""
    for name in directories:
        (root / name).mkdir(parents=True, exist_ok=True)
        (root / name).chmod(0o755)
    for name, source in programs.items():
        shutil.copyfile(source, root / name)
        (root / name).chmod(0o755)
    for name in applets:
        (root / "bin" / name).symlink_to("busybox")


def closure(*packages):
    """The Nix store paths that `packages` need at run time, themselves included."""
    return sorted(
        subprocess.run(
            ["nix-store", "--query", "--requisites", *map(str, packages)],
            check=True,
            capture_output=True,
            text=True,
            timeout=60,
        ).stdout.split()
    )


def copy_closure(root, *packages):
    """Copy the closure of `packages` into the tree at `root`."""
    for source in closure(*packages):
        destination = root / source.lstrip("/")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, destination, symlinks=True)
        for directory, _, _ in os.walk(destination):
            Path(directory).chmod(0o755)


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def oci_files(layers, process, name=None):
    """The files of an OCI layout with stable bytes, by path: one image of the
    tar archives `layers` with the process settings `process`, and `name` as its
    reference."""
    blobs = {}

    def blob(data, media):
        checksum = hashlib.sha256(data).hexdigest()
        blobs[f"blobs/sha256/{checksum}"] = data
        return {
            "mediaType": f"application/vnd.oci.image.{media}",
            "digest": f"sha256:{checksum}",
            "size": len(data),
        }

    config = {
        "architecture": "amd64",
        "os": "linux",
        "config": process,
        "rootfs": {
            "type": "layers",
            "diff_ids": [
                f"sha256:{hashlib.sha256(layer).hexdigest()}" for layer in layers
            ],
        },
    }
    manifest = blob(
        encode(
            {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "config": blob(encode(config), "config.v1+json"),
                "layers": [
                    blob(gzip.compress(layer, mtime=0), "layer.v1.tar+gzip")
                    for layer in layers
                ],
            }
        ),
        "manifest.v1+json",
    )
    manifest["platform"] = {"os": "linux", "architecture": "amd64"}
    if name is not None:
        manifest["annotations"] = {"org.opencontainers.image.ref.name": name}
    return {
        "oci-layout": encode({"imageLayoutVersion": "1.0.0"}),
        "index.json": encode({"schemaVersion": 2, "manifests": [manifest]}),
        **blobs,
    }


def oci_archive(files, destination):
    """Write the files of an OCI layout as an archive with stable bytes."""
    with tarfile.open(destination, "w", format=tarfile.USTAR_FORMAT) as archive:
        for name in sorted(files):
            entry = tarfile.TarInfo(name)
            entry.size, entry.mode, entry.mtime = len(files[name]), 0o444, 0
            archive.addfile(entry, io.BytesIO(files[name]))


def artifact(path, mode=0o444):
    """Name a finished file by its digest, and return its entry in a manifest."""
    checksum = digest(path)
    named = path.with_name(f"{checksum}-{path.name}")
    path.chmod(mode)
    path.rename(named)
    return {
        "path": named.name,
        "digest": f"sha256:{checksum}",
        "size_bytes": named.stat().st_size,
    }


def prepared_application(output):
    """Write `prepared.json` for the disk `application.ext4` in `output`, with
    the kernel and the runtime disk of the guest asset bundle in `fixtures/`, the
    only ones a worker boots."""
    assets = REPO / "fixtures/builder/builder.json"
    bundle = json.loads(assets.read_text())["artifacts"]
    for name in ("vmlinux", "runtime.ext4"):
        shutil.copyfile(assets.parent / bundle[name]["path"], output / name)
    manifest = {
        "schema_version": PREPARED_IMAGE_VERSION,
        "architecture": "x86_64",
        "guest_protocol_version": PROTOCOL_VERSION,
        "kernel": artifact(output / "vmlinux"),
        "runtime": artifact(output / "runtime.ext4"),
        "application": artifact(output / "application.ext4"),
        "argv": ["/app/hello", "long"],
        "env": {},
        "process": FIXTURE_PROCESS,
    }
    (output / "prepared.json").write_text(json.dumps(manifest, indent=2) + "\n")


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
            f"capsid-trusted-ext4-v1:{size_mib}:{digest(TRUSTED_DISK_CONFIG)}:{digest(archive) if source is not None else 'empty'}",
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
            "capsid_trusted",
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
