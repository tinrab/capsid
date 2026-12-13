#!/usr/bin/env python3
"""Build the workspace fixtures' application disks without mounting disks on the host.

Their kernel and runtime disk are the guest asset bundle's; the runtime disk
already holds sshfs for the agent's workspace mounts.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

from guest_images import (
    FIXTURE_PROCESS,
    PROTOCOL_VERSION,
    build_guest_packages,
    digest,
    make_disk,
    trusted_archive,
)

REPO = Path(__file__).resolve().parent.parent


def oci_archive(tree, output):
    """Package the trusted source tree for ordinary CLI job image acquisition."""
    layout = output / "oci"
    blobs = layout / "blobs/sha256"
    blobs.mkdir(parents=True)
    layer = output / "layer.tar"
    trusted_archive(tree, layer)
    checksum = digest(layer)
    layers = [
        {
            "mediaType": "application/vnd.oci.image.layer.v1.tar",
            "digest": f"sha256:{checksum}",
            "size": layer.stat().st_size,
        }
    ]
    layer.rename(blobs / checksum)

    def blob(value, media):
        data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        checksum = hashlib.sha256(data).hexdigest()
        (blobs / checksum).write_bytes(data)
        return {"mediaType": media, "digest": f"sha256:{checksum}", "size": len(data)}

    config = blob(
        {
            "architecture": "amd64",
            "os": "linux",
            "config": {
                "Cmd": ["/app/hello", "long"],
                "Env": ["PATH=/bin"],
                "User": "0",
                "WorkingDir": "/",
            },
            "rootfs": {"type": "layers", "diff_ids": [layers[0]["digest"]]},
        },
        "application/vnd.oci.image.config.v1+json",
    )
    manifest = blob(
        {
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": config,
            "layers": layers,
        },
        "application/vnd.oci.image.manifest.v1+json",
    )
    manifest["annotations"] = {"org.opencontainers.image.ref.name": "workspace"}
    manifest["platform"] = {"architecture": "amd64", "os": "linux"}
    (layout / "oci-layout").write_text(json.dumps({"imageLayoutVersion": "1.0.0"}))
    (layout / "index.json").write_text(
        json.dumps({"schemaVersion": 2, "manifests": [manifest]})
    )
    trusted_archive(layout, output / "application.oci.tar")
    shutil.rmtree(layout)


def package(name):
    result = subprocess.run(
        ["nix", "build", "--no-link", "--print-out-paths", f".#workspace-{name}^out"],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
        timeout=600,
    )
    return Path(result.stdout.strip())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--with-nfs", action="store_true")
    parser.add_argument(
        "--sshfs",
        action="store_true",
        help="put sshfs and its closure in the application disk",
    )
    parser.add_argument(
        "--image",
        action="store_true",
        help="also write the application tree as an OCI archive for the daemon",
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    sftp = package("sftp")
    extra = (
        {name: package(name) for name in ("nfs", "transport")} if args.with_nfs else {}
    )
    binaries = build_guest_packages(REPO, ["capsid-workspace"])
    build_guest_packages(REPO, ["capsid-workspace"], examples=["workspace-sftp-probe"])
    probe = binaries / "examples/workspace-sftp-probe"
    service = binaries / "capsid-workspace"
    sshfs = Path(os.environ["CAPSID_GUEST_SSHFS"]) if args.sshfs else None
    closure = subprocess.run(
        [
            "nix-store",
            "--query",
            "--requisites",
            *([str(sshfs)] if sshfs else []),
            *map(str, extra.values()),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout.splitlines()
    tree = args.output / "application-tree"
    tree.mkdir()
    inputs = {}
    for source in map(Path, closure):
        destination = tree / source.relative_to("/")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, destination, symlinks=True)
        for directory, _, _ in os.walk(destination):
            Path(directory).chmod(0o755)
        inputs[str(source)] = "pinned Nix runtime closure"
    busybox = Path(os.environ["CAPSID_GUEST_BUSYBOX"])
    for directory in ("bin", "app", "dev", "proc", "sys", "tmp", "state", "etc"):
        (tree / directory).mkdir(exist_ok=True)
    for source, name in (
        (busybox, "busybox"),
        (REPO / "guest/hello", "hello"),
        (sftp / "libexec/sftp-server", "sftp-server"),
        (probe, "workspace-probe"),
        (service, "capsid-workspace"),
    ):
        target = tree / ("app" if name == "hello" else "bin") / name
        shutil.copyfile(source, target)
        target.chmod(0o755)
        inputs[name] = digest(source)
    for name in ("sh", "echo", "sleep", "mkdir", "cat", "touch"):
        (tree / "bin" / name).symlink_to("busybox")
    if sshfs:
        (tree / "bin/sshfs").symlink_to(sshfs / "bin/sshfs")
    for package_name, name in (("nfs", "ganesha.nfsd"), ("transport", "socat")):
        if package_name in extra:
            (tree / "bin" / name).symlink_to(extra[package_name] / "bin" / name)
    (tree / "etc/passwd").write_text(
        "root:x:0:0:root:/:/bin/sh\nnobody:x:65534:65534:nobody:/data:/bin/false\n"
    )
    (tree / "etc/group").write_text("root:x:0:\nnogroup:x:65534:\n")
    make_disk(
        args.output / "application.ext4", tree, size_mib=256 if closure else 32
    )
    if args.image:
        oci_archive(tree, args.output)
    shutil.rmtree(tree)
    bundle = json.loads(args.assets.read_text())
    manifest = {
        "schema_version": 3,
        "architecture": "x86_64",
        "guest_protocol_version": PROTOCOL_VERSION,
        "firecracker_version": "1.17.0",
        "argv": ["/app/hello", "long"],
        "env": {},
        "process": FIXTURE_PROCESS,
    }
    for key, name in (("kernel", "vmlinux"), ("runtime", "runtime.ext4")):
        source = (args.assets.parent / bundle["artifacts"][name]["path"]).resolve(
            strict=True
        )
        shutil.copyfile(source, args.output / name)
        manifest[key] = {**bundle["artifacts"][name], "path": name}
    application = args.output / "application.ext4"
    manifest["application"] = {
        "path": "application.ext4",
        "digest": f"sha256:{digest(application)}",
        "size_bytes": application.stat().st_size,
    }
    inputs["guest_assets"] = digest(args.assets)
    (args.output / "prepared.json").write_text(json.dumps(manifest, indent=2) + "\n")
    (args.output / "inputs.json").write_text(json.dumps(inputs, indent=2) + "\n")
    print(args.output / "prepared.json")


if __name__ == "__main__":
    main()
