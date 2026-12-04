#!/usr/bin/env python3
"""Build deterministic, layered OCI test inputs without a Docker daemon."""

import argparse
import gzip
import hashlib
import io
import json
import os
import subprocess
import tarfile
import tempfile
from pathlib import Path

import scratch

REPO = Path(__file__).resolve().parent.parent


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def layer(entries):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        for name, kind, data, mode, uid, gid in entries:
            header = tarfile.TarInfo(name)
            header.mode, header.uid, header.gid, header.mtime = mode, uid, gid, 0
            if kind == "directory":
                header.type = tarfile.DIRTYPE
            elif kind in ("symlink", "hardlink"):
                header.type = tarfile.SYMTYPE if kind == "symlink" else tarfile.LNKTYPE
                header.linkname = data
            else:
                header.size = len(data)
            archive.addfile(header, io.BytesIO(data) if kind == "file" else None)
    return stream.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument(
        "--mode",
        choices=(
            "hello",
            "long",
            "nonroot",
            "identity",
            "shellless",
            "dns",
            "network",
            "private-network",
        ),
        default="hello",
    )
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to select the pinned static BusyBox")
    output = args.output.resolve()
    blobs = output / "blobs/sha256"
    blobs.mkdir(parents=True, exist_ok=True)

    def blob(data, media):
        checksum = hashlib.sha256(data).hexdigest()
        path = blobs / checksum
        try:
            with path.open("xb") as target:
                target.write(data)
                target.flush()
                os.fsync(target.fileno())
            path.chmod(0o444)
        except FileExistsError:
            assert path.read_bytes() == data, f"corrupt existing fixture blob: {path}"
        return {"mediaType": media, "digest": f"sha256:{checksum}", "size": len(data)}

    first = [
        (path, "directory", b"", 0o755, 0, 0)
        for path in (
            "bin",
            "app",
            "state",
            "state/opaque",
            "dev",
            "proc",
            "sys",
            "tmp",
            "run",
        )
    ]
    first += [
        ("workspace", "directory", b"", 0o775, 1001, 1002),
        (
            "bin/busybox",
            "file",
            Path(os.environ["CAPSID_GUEST_BUSYBOX"]).read_bytes(),
            0o755,
            0,
            0,
        ),
    ]
    first += [
        (f"bin/{name}", "symlink", "busybox", 0o777, 0, 0)
        for name in (
            "sh",
            "echo",
            "cat",
            "touch",
            "sleep",
            "mkdir",
            "id",
            "pwd",
            "rm",
            "ls",
            "test",
        )
    ]
    first += [
        ("app/hello", "file", (REPO / "guest/hello").read_bytes(), 0o755, 0, 0),
        ("state/deleted", "file", b"removed", 0o644, 0, 0),
        ("state/opaque/old", "file", b"hidden", 0o644, 0, 0),
    ]
    if args.mode in ("dns", "network", "private-network"):
        probe = {
            "dns": "dnsprobe",
            "network": "netlimits",
            "private-network": "private-network",
        }[args.mode]
        with scratch.TemporaryDirectory(prefix=f"capsid-{probe}-") as temporary:
            binary = Path(temporary) / probe
            subprocess.run(
                [
                    "rustc",
                    "--edition=2024",
                    "--target=x86_64-unknown-linux-musl",
                    "-Copt-level=s",
                    "-Cpanic=abort",
                    str(REPO / f"guest/{probe}.rs"),
                    "-o",
                    str(binary),
                ],
                check=True,
                timeout=60,
            )
            first.append((f"app/{probe}", "file", binary.read_bytes(), 0o755, 0, 0))
    if args.mode == "identity":
        first += [
            ("etc", "directory", b"", 0o755, 0, 0),
            (
                "accounts",
                "file",
                b"alice:x:1001:1002::/workspace:/bin/sh\n",
                0o644,
                0,
                0,
            ),
            ("etc/passwd", "symlink", "/accounts", 0o777, 0, 0),
            ("etc/group", "file", b"app:x:1002:\nextra:x:1003:alice\n", 0o644, 0, 0),
            ("extra-only", "file", b"supplementary-access\n", 0o640, 0, 1003),
            ("ready", "file", b"image-owned-readiness-file\n", 0o644, 0, 0),
            ("private-root", "directory", b"", 0o700, 0, 0),
        ]
    second = [
        ("state/.wh.deleted", "file", b"", 0o000, 0, 0),
        ("state/opaque/.wh..wh..opq", "file", b"", 0o000, 0, 0),
        ("state/opaque/new", "file", b"visible\n", 0o640, 1001, 1002),
        ("state/hard-source", "file", b"linked\n", 0o644, 0, 0),
        ("state/hard-copy", "hardlink", "state/hard-source", 0o644, 0, 0),
        ("state/symlink", "symlink", "hard-source", 0o777, 0, 0),
    ]
    if args.mode == "shellless":
        with scratch.TemporaryDirectory(prefix="capsid-echo-") as temporary:
            binary = Path(temporary) / "echo"
            subprocess.run(
                [
                    "rustc",
                    "--edition=2024",
                    "--target=x86_64-unknown-linux-musl",
                    "-Copt-level=s",
                    "-Cpanic=abort",
                    str(REPO / "guest/echo.rs"),
                    "-o",
                    str(binary),
                ],
                check=True,
                timeout=60,
            )
            first = [("echo", "file", binary.read_bytes(), 0o755, 0, 0)]
        second = []
    layers, diff_ids = [], []
    for entries in (first, second):
        raw = layer(entries)
        diff_ids.append(f"sha256:{hashlib.sha256(raw).hexdigest()}")
        layers.append(
            blob(
                gzip.compress(raw, mtime=0),
                "application/vnd.oci.image.layer.v1.tar+gzip",
            )
        )
    defaults = {
        "Entrypoint": ["/bin/echo"],
        "Cmd": ["works"],
        "Env": ["PATH=/bin:/usr/bin"],
        "WorkingDir": "/",
        "User": "0",
        "StopSignal": "SIGTERM",
    }
    if args.mode == "long":
        defaults.update(Entrypoint=["/app/hello"], Cmd=["long"])
    elif args.mode == "nonroot":
        defaults.update(
            Entrypoint=["/bin/sh"],
            Cmd=["-c", "id -u; id -g; pwd; echo writable > owned"],
            User="1001:1002",
            WorkingDir="/workspace",
            StopSignal="SIGUSR1",
        )
    elif args.mode == "identity":
        defaults.update(
            Entrypoint=["/bin/sh"],
            Cmd=[
                "-c",
                "trap 'echo CUSTOM_STOP; exit 23' USR1; echo IDENTITY_STARTED; while :; do sleep 1; done",
            ],
            User="alice",
            WorkingDir="/workspace",
            StopSignal="SIGUSR1",
            Env=[
                "PATH=/bin:/usr/bin",
                "VALUE=image",
                "EMPTY=",
                "DUPLICATE=first",
                "DUPLICATE=last",
            ],
        )
    elif args.mode == "shellless":
        defaults.update(Entrypoint=["/echo"], Cmd=[], Env=[])
    config = blob(
        encode(
            {
                "architecture": "amd64",
                "os": "linux",
                "config": defaults,
                "rootfs": {"type": "layers", "diff_ids": diff_ids},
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
                "layers": layers,
            }
        ),
        "application/vnd.oci.image.manifest.v1+json",
    )
    manifest["annotations"] = {"org.opencontainers.image.ref.name": args.mode}
    manifest["platform"] = {"os": "linux", "architecture": "amd64"}
    metadata = {
        "oci-layout": encode({"imageLayoutVersion": "1.0.0"}),
        "index.json": encode({"schemaVersion": 2, "manifests": [manifest]}),
    }
    for name, data in metadata.items():
        with tempfile.NamedTemporaryFile(dir=output, delete=False) as target:
            target.write(data)
            target.flush()
            os.fsync(target.fileno())
        os.replace(target.name, output / name)
    archive_path = output.with_suffix(".oci.tar")
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as target:
        with tarfile.open(
            fileobj=target, mode="w", format=tarfile.USTAR_FORMAT
        ) as archive:
            paths = [output / name for name in metadata]
            paths += [
                blobs / item["digest"].split(":", 1)[1]
                for item in [*layers, config, manifest]
            ]
            for path in sorted(paths):
                data = path.read_bytes()
                header = tarfile.TarInfo(str(path.relative_to(output)))
                header.size, header.mode, header.mtime = len(data), 0o444, 0
                archive.addfile(header, io.BytesIO(data))
        target.flush()
        os.fsync(target.fileno())
    os.replace(target.name, archive_path)
    print(
        json.dumps(
            {
                "layout": str(output),
                "archive": str(archive_path),
                "manifest": manifest["digest"],
                "defaults": defaults,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
