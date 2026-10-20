#!/usr/bin/env python3
"""Build pinned compatibility OCI fixtures without extracting base layers on the host.

Use --fetch once to acquire missing bases. Later builds verify the cached blobs
and run without registry access. Only this repository's C probe runs through the
host compiler; application-image files are never executed or unpacked here.
"""

import argparse
import copy
import errno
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
from pathlib import Path

import scratch
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent
LIMIT = 512 * 1024 * 1024


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def blob(root, data, media):
    identity = hashlib.sha256(data).hexdigest()
    path = root / "blobs/sha256" / identity
    try:
        with path.open("xb") as output:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
        path.chmod(0o444)
    except FileExistsError:
        assert path.read_bytes() == data, f"corrupt fixture blob: {path}"
    return {"mediaType": media, "size": len(data), "digest": "sha256:" + identity}


def document(root, identity):
    assert re.fullmatch(r"sha256:[a-f0-9]{64}", identity), identity
    path = root / "blobs/sha256" / identity.split(":", 1)[1]
    assert path.stat().st_size <= 1024 * 1024, path
    assert digest(path) == identity.split(":", 1)[1], path
    return json.loads(path.read_bytes())


def verify_layout(root, selected, source_root=None):
    assert json.loads((root / "oci-layout").read_bytes()) == {
        "imageLayoutVersion": "1.0.0"
    }
    index = json.loads((root / "index.json").read_bytes())
    assert len(index["manifests"]) == 1 and index["manifests"][0]["digest"] == selected
    total = 0
    for path in (root / "blobs/sha256").iterdir():
        assert (
            not path.is_symlink()
            and path.is_file()
            and re.fullmatch(r"[a-f0-9]{64}", path.name)
        ), path
        total += path.stat().st_size
        assert total <= LIMIT and digest(path) == path.name, path
    if source_root:
        document(root, source_root)
    manifest = document(root, selected)
    config = document(root, manifest["config"]["digest"])
    assert config["architecture"] == "amd64" and config["os"] == "linux"
    assert len(manifest["layers"]) == len(config["rootfs"]["diff_ids"])
    for descriptor in [manifest["config"], *manifest["layers"]]:
        path = root / "blobs/sha256" / descriptor["digest"].split(":", 1)[1]
        assert path.stat().st_size == descriptor["size"]
    return manifest, config


def compile_probe(directory):
    target = directory / "cell-probe"
    compiler = shlex.split(os.environ.get("CC", "cc"))
    subprocess.run(
        [
            *compiler,
            "-std=c11",
            "-O2",
            "-s",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-Wl,--build-id=none",
            "-Wl,--dynamic-linker=/lib64/ld-linux-x86-64.so.2",
            str(REPO / "guest/compat.c"),
            "-o",
            str(target),
        ],
        check=True,
        timeout=60,
    )
    subprocess.run(["patchelf", "--remove-rpath", str(target)], check=True, timeout=10)
    interpreter = subprocess.check_output(
        ["patchelf", "--print-interpreter", str(target)], text=True
    ).strip()
    assert interpreter == "/lib64/ld-linux-x86-64.so.2", interpreter
    assert (
        subprocess.check_output(
            ["patchelf", "--print-rpath", str(target)], text=True
        ).strip()
        == ""
    )
    needed = subprocess.check_output(
        ["patchelf", "--print-needed", str(target)], text=True
    ).splitlines()
    assert needed == ["libc.so.6"], needed
    versions = subprocess.check_output(
        ["readelf", "--version-info", str(target)], text=True
    )
    required = sorted(set(re.findall(r"Name: GLIBC_([0-9.]+)", versions)))
    assert required and all(
        tuple(map(int, version.split("."))) <= (2, 41) for version in required
    ), required
    return target.read_bytes(), {
        "sha256": digest(target),
        "source_sha256": digest(REPO / "guest/compat.c"),
        "compiler": subprocess.check_output(
            [*compiler, "--version"], text=True
        ).splitlines()[0],
        "interpreter": interpreter,
        "needed": needed,
        "glibc_versions": required,
    }


def probe_layer(binary):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.PAX_FORMAT) as archive:
        header = tarfile.TarInfo("cell-probe")
        header.size, header.mode, header.mtime = len(binary), 0o755, 0
        archive.addfile(header, io.BytesIO(binary))
        header = tarfile.TarInfo("cell-compat-metadata")
        data = b"metadata\n"
        header.size, header.mode, header.mtime, header.uid, header.gid = (
            len(data),
            0o644,
            0,
            1001,
            1002,
        )
        header.pax_headers = {"SCHILY.xattr.user.cell": "preserved"}
        archive.addfile(header, io.BytesIO(data))
        header = tarfile.TarInfo("cell-compat-hardlink")
        header.type, header.linkname = tarfile.LNKTYPE, "cell-compat-metadata"
        header.mode, header.mtime, header.uid, header.gid = 0o644, 0, 1001, 1002
        header.pax_headers = {"SCHILY.xattr.user.cell": "preserved"}
        archive.addfile(header)
        header = tarfile.TarInfo("cell-compat-symlink")
        header.type, header.linkname = tarfile.SYMTYPE, "/cell-compat-metadata"
        archive.addfile(header)
    return stream.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lock", type=Path, default=REPO / "compatibility.json")
    parser.add_argument(
        "--sources", type=Path, default=REPO / "fixtures/oci/compat-sources"
    )
    parser.add_argument(
        "--output", type=Path, default=REPO / "fixtures/oci/compatibility"
    )
    parser.add_argument(
        "--reader", type=Path, default=REPO / "target/debug/examples/fetch"
    )
    parser.add_argument("--fetch", action="store_true")
    args = parser.parse_args()
    lock = json.loads(args.lock.read_bytes())
    assert lock["schema_version"] == 1 and lock["platform"] == "linux/amd64"
    args.sources.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    with scratch.TemporaryDirectory(prefix="cell-compat-") as temporary:
        binary, probe = compile_probe(Path(temporary))
        raw = probe_layer(binary)
        for item in lock["images"]:
            assert re.fullmatch(r"[a-z0-9-]+", item["name"])
            pinned = item["reference"].split("@", 1)[1]
            source = args.sources / item["name"]
            if not source.exists():
                if not args.fetch:
                    raise RuntimeError(
                        f"missing pinned base {item['name']}; run with --fetch once"
                    )
                with scratch.TemporaryDirectory(
                    prefix=".fetch-", dir=args.sources
                ) as staging:
                    layout = Path(staging) / "layout"
                    completed = subprocess.run(
                        [str(args.reader), item["reference"], "--layout", str(layout)],
                        capture_output=True,
                        text=True,
                        timeout=200,
                    )
                    if completed.returncode:
                        raise RuntimeError(completed.stderr)
                    result = json.loads(completed.stdout)
                    assert (
                        result["root"]["digest"] == pinned
                        and result["manifest"]["digest"] == item["manifest"]
                    )
                    verify_layout(layout, item["manifest"], pinned)
                    layout.rename(source)
            original, config = verify_layout(source, item["manifest"], pinned)
            target = args.output / item["name"]
            with scratch.TemporaryDirectory(
                prefix=".build-", dir=args.output
            ) as staging:
                root = Path(staging) / "layout"
                (root / "blobs/sha256").mkdir(parents=True)
                for path in (source / "blobs/sha256").iterdir():
                    destination = root / "blobs/sha256" / path.name
                    try:
                        os.link(path, destination)
                    except OSError as error:
                        if error.errno != errno.EXDEV:
                            raise
                        shutil.copyfile(path, destination)
                        destination.chmod(0o444)
                manifest = copy.deepcopy(original)
                if item["probe"]:
                    config = copy.deepcopy(config)
                    defaults = config.setdefault("config", {})
                    defaults.update(
                        Entrypoint=["/cell-probe"],
                        Cmd=["finite"],
                        WorkingDir="/tmp",
                        StopSignal="SIGTERM",
                    )
                    config["rootfs"]["diff_ids"].append(
                        "sha256:" + hashlib.sha256(raw).hexdigest()
                    )
                    manifest["layers"].append(
                        blob(
                            root,
                            gzip.compress(raw, mtime=0),
                            "application/vnd.oci.image.layer.v1.tar+gzip",
                        )
                    )
                    manifest["config"] = blob(
                        root, encode(config), "application/vnd.oci.image.config.v1+json"
                    )
                descriptor = (
                    blob(
                        root,
                        encode(manifest),
                        "application/vnd.oci.image.manifest.v1+json",
                    )
                    if item["probe"]
                    else {
                        "digest": item["manifest"],
                        "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "size": len(
                            (
                                root
                                / "blobs/sha256"
                                / item["manifest"].split(":", 1)[1]
                            ).read_bytes()
                        ),
                    }
                )
                descriptor["platform"] = {"os": "linux", "architecture": "amd64"}
                (root / "oci-layout").write_bytes(
                    encode({"imageLayoutVersion": "1.0.0"})
                )
                (root / "index.json").write_bytes(
                    encode({"schemaVersion": 2, "manifests": [descriptor]})
                )
                verify_layout(root, descriptor["digest"])
                receipt = {
                    "schema_version": 1,
                    "base": item,
                    "manifest": descriptor["digest"],
                    "probe": probe if item["probe"] else None,
                }
                receipt_path = args.output / (item["name"] + ".json")
                if target.exists():
                    verify_layout(target, descriptor["digest"])
                    if receipt_path.exists():
                        assert json.loads(receipt_path.read_bytes()) == receipt, (
                            f"fixture inputs changed; select a new output directory: {target}"
                        )
                else:
                    root.rename(target)
                # A prior build may have stopped between layout and receipt publication.
                # Verify the expected content above before repairing its missing receipt.
                staged_receipt = Path(staging) / "receipt.json"
                with staged_receipt.open("xb") as output:
                    output.write(encode(receipt) + b"\n")
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(staged_receipt, receipt_path)
                print(json.dumps(receipt))


if __name__ == "__main__":
    main()
