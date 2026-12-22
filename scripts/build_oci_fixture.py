#!/usr/bin/env python3
"""Build deterministic, layered OCI test inputs without a Docker daemon."""

import argparse
import io
import os
import subprocess
import tarfile
from pathlib import Path

import scratch
from guest_images import REPO, TARGET, oci_archive, oci_files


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
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--mode",
        choices=("hello", "app", "identity", "private-network"),
        default="hello",
    )
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to select the pinned static BusyBox")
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
    if args.mode == "private-network":
        probe = "private-network"
        with scratch.TemporaryDirectory(prefix=f"capsid-{probe}-") as temporary:
            binary = Path(temporary) / probe
            subprocess.run(
                [
                    "rustc",
                    "--edition=2024",
                    f"--target={TARGET}",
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
    defaults = {
        "Entrypoint": ["/bin/echo"],
        "Cmd": ["works"],
        "Env": ["PATH=/bin:/usr/bin"],
        "WorkingDir": "/",
        "User": "0",
        "StopSignal": "SIGTERM",
    }
    if args.mode == "app":
        # The long-running fixture application, whose command a run replaces
        # whole, as suites pass it after `--`.
        del defaults["Entrypoint"]
        defaults["Cmd"] = ["/app/hello", "long"]
    if args.mode == "identity":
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
    files = oci_files([layer(first), layer(second)], defaults, args.mode)
    output = args.output.resolve()
    for name, data in files.items():
        (output / name).parent.mkdir(parents=True, exist_ok=True)
        (output / name).write_bytes(data)
    oci_archive(files, output.with_suffix(".oci.tar"))
    print(output)


if __name__ == "__main__":
    main()
