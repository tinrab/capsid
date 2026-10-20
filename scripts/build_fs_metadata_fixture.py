#!/usr/bin/env python3
"""Build a deterministic OCI metadata fixture without setting host ACLs or file capabilities."""

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import struct
import subprocess
import tarfile
from pathlib import Path

from release_bundle import digest, static_elf

REPO = Path(__file__).resolve().parent.parent
MTIME = "1500000000.123456789"


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def acl(owner, named, mask):
    return struct.pack("<I", 2) + b"".join(
        struct.pack("<HHI", tag, permissions, identifier)
        for tag, permissions, identifier in [
            (1, owner, 0xFFFFFFFF),
            (2, named, 1001),
            (4, 0, 0xFFFFFFFF),
            (16, mask, 0xFFFFFFFF),
            (32, 0, 0xFFFFFFFF),
        ]
    )


def build(output, compiler):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    probe = output / "probe"
    environment = dict(os.environ)
    for key in ("NIX_CFLAGS_COMPILE", "NIX_LDFLAGS", "CFLAGS", "CPPFLAGS", "LDFLAGS"):
        environment.pop(key, None)
    subprocess.run(
        [
            compiler,
            "-static",
            "-std=c11",
            "-O2",
            "-s",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-Wl,--build-id=none",
            str(REPO / "guest/fs-metadata.c"),
            "-o",
            str(probe),
        ],
        env=environment,
        check=True,
        timeout=60,
    )
    static_elf(probe)
    layout = output / "layout"
    shutil.copytree(REPO / "fixtures/oci/hello", layout)
    binary = probe.read_bytes()
    attributes = {
        "text": {
            "user.cell": b"preserved",
            "user.binary": b"\0\1\n\xffvalue",
            "user.line\nbreak": b"newline-name",
        },
        "acl-file": {"system.posix_acl_access": acl(6, 4, 4)},
        "default": {
            "system.posix_acl_access": acl(7, 5, 5),
            "system.posix_acl_default": acl(7, 4, 4),
        },
        "cap-probe": {
            "security.capability": struct.pack("<IIIII", 0x02000001, 1 << 2, 0, 0, 0)
        },
    }
    stream = io.BytesIO()
    with tarfile.open(
        fileobj=stream,
        mode="w",
        format=tarfile.PAX_FORMAT,
        encoding="utf-8",
        errors="surrogateescape",
    ) as archive:

        def add(
            name,
            *,
            mode=0o644,
            uid=0,
            gid=0,
            data=b"",
            kind=tarfile.REGTYPE,
            target="",
            attrs=None,
            mtime=MTIME,
        ):
            member = tarfile.TarInfo("meta" + ("/" + name if name else ""))
            member.type, member.mode, member.uid, member.gid = kind, mode, uid, gid
            member.mtime, member.pax_headers = 1500000000, {"mtime": mtime}
            member.linkname = target
            member.devmajor, member.devminor = {
                tarfile.CHRTYPE: (1, 5),
                tarfile.BLKTYPE: (7, 0),
            }.get(kind, (0, 0))
            if kind == tarfile.REGTYPE:
                member.size = len(data)
            for key, value in (attrs or {}).items():
                member.pax_headers["SCHILY.xattr." + key] = value.decode(
                    "utf-8", "surrogateescape"
                )
            archive.addfile(
                member, io.BytesIO(data) if kind == tarfile.REGTYPE else None
            )

        add("", mode=0o755, kind=tarfile.DIRTYPE)
        add(
            "text",
            mode=0o640,
            uid=1001,
            gid=1002,
            data=b"payload\n",
            attrs=attributes["text"],
        )
        add(
            "hard-copy",
            mode=0o640,
            uid=1001,
            gid=1002,
            kind=tarfile.LNKTYPE,
            target="meta/text",
            attrs=attributes["text"],
        )
        add(
            "symlink",
            mode=0o777,
            uid=1001,
            gid=1002,
            kind=tarfile.SYMTYPE,
            target="text",
        )
        add(
            "acl-file", mode=0o640, data=b"acl-readable\n", attrs=attributes["acl-file"]
        )
        add("default", mode=0o750, kind=tarfile.DIRTYPE, attrs=attributes["default"])
        add("root-only", mode=0o600, data=b"cap-readable\n")
        add("probe", mode=0o755, data=binary)
        add("cap-probe", mode=0o755, data=binary, attrs=attributes["cap-probe"])
        add("suid-probe", mode=0o4755, data=binary)
        add("sgid-probe", mode=0o2755, data=binary)
        add("fifo", mode=0o600, kind=tarfile.FIFOTYPE)
        add("zero", mode=0o666, kind=tarfile.CHRTYPE)
        add("block", mode=0o600, kind=tarfile.BLKTYPE)
        add("post-2038", data=b"future\n", mtime="2200000000.987654321")
        add("before-epoch", data=b"past\n", mtime="-1.500000000")
        add("negative-zero", data=b"past\n", mtime="-0.500000000")
        add("earliest", data=b"earliest\n", mtime="-2147483648")
        add("latest", data=b"latest\n", mtime="9223372036.854775807")
    raw = stream.getvalue()
    layer = gzip.compress(raw, mtime=0)

    def put(data):
        checksum = hashlib.sha256(data).hexdigest()
        (layout / "blobs/sha256" / checksum).write_bytes(data)
        return "sha256:" + checksum, len(data)

    index = json.loads((layout / "index.json").read_bytes())
    descriptor = index["manifests"][0]
    manifest = json.loads(
        (layout / "blobs/sha256" / descriptor["digest"].split(":")[1]).read_bytes()
    )
    config = json.loads(
        (
            layout / "blobs/sha256" / manifest["config"]["digest"].split(":")[1]
        ).read_bytes()
    )
    checksum, length = put(layer)
    manifest["layers"].append(
        {
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": checksum,
            "size": length,
        }
    )
    config["rootfs"]["diff_ids"].append("sha256:" + hashlib.sha256(raw).hexdigest())
    config["config"]["Entrypoint"], config["config"]["Cmd"] = (
        ["/bin/sh"],
        ["-c", "sleep 300"],
    )
    manifest["config"]["digest"], manifest["config"]["size"] = put(encoded(config))
    descriptor["digest"], descriptor["size"] = put(encoded(manifest))
    (layout / "index.json").write_bytes(encoded(index))
    receipt = {
        "manifest": descriptor["digest"],
        "probe_sha256": digest(probe),
        "probe_source_sha256": digest(REPO / "guest/fs-metadata.c"),
        "timestamps": {
            "text": [1500000000, 123456789],
            "symlink": [1500000000, 123456789],
            "post-2038": [2200000000, 987654321],
            "before-epoch": [-2, 500000000],
            "negative-zero": [-1, 500000000],
            "earliest": [-2147483648, 0],
            "latest": [9223372036, 854775807],
        },
        "builder_sha256": digest(Path(__file__)),
        "compiler": subprocess.check_output(
            [compiler, "--version"], text=True
        ).splitlines()[0],
        "attributes": {
            name: {key: value.hex() for key, value in attrs.items()}
            for name, attrs in attributes.items()
        },
    }
    (output / "fixture.json").write_bytes(encoded(receipt) + b"\n")
    (output / "recipe.py").write_bytes(Path(__file__).read_bytes())
    (output / "probe.c").write_bytes((REPO / "guest/fs-metadata.c").read_bytes())
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cc", default=os.environ.get("CELL_RELEASE_CC"))
    args = parser.parse_args()
    if not args.cc:
        parser.error(
            "--cc or the development environment's CELL_RELEASE_CC is required"
        )
    print(json.dumps(build(args.output, args.cc)))
