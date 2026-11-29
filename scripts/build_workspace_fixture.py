#!/usr/bin/env python3
"""Build trusted SSHFS/SFTP feasibility assets without mounting disks on the host."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

from guest_images import digest, make_disk, trusted_archive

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
    parser.add_argument("--kernel", type=Path)
    parser.add_argument("--agent-mounts", action="store_true")
    parser.add_argument(
        "--builder-assets",
        type=Path,
        help="also build OCI job input and a workspace-capable builder manifest",
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    args = parser.parse_args()
    if args.builder_assets and not args.agent_mounts:
        parser.error("--builder-assets requires --agent-mounts")
    args.output.mkdir(parents=True, exist_ok=False)
    sshfs, sftp = package("sshfs"), package("sftp")
    extra = (
        {name: package(name) for name in ("nfs", "transport")} if args.with_nfs else {}
    )
    probe = (
        REPO / "target/x86_64-unknown-linux-musl/release/examples/workspace-sftp-probe"
    )
    if not probe.is_file():
        parser.error(
            "build the cell-workspace workspace-sftp-probe example for musl first"
        )
    service = REPO / "target/x86_64-unknown-linux-musl/release/cell-workspace"
    if not service.is_file():
        parser.error("build cell-workspace for musl first")
    closure = subprocess.run(
        ["nix-store", "--query", "--requisites", str(sshfs), *map(str, extra.values())],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout.splitlines()
    tree = args.output / "application-tree"
    tree.mkdir()
    inputs = {}
    for source in map(Path, [] if args.agent_mounts else closure):
        destination = tree / source.relative_to("/")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, destination, symlinks=True)
        for directory, _, _ in os.walk(destination):
            Path(directory).chmod(0o755)
        inputs[str(source)] = "pinned Nix runtime closure"
    manifest = json.loads(args.prepared.read_text())
    # Only extract the known source tree we construct here. Existing application
    # disks remain opaque and are never inspected with a host filesystem parser.
    busybox = Path(os.environ["CELL_GUEST_BUSYBOX"])
    for directory in ("bin", "app", "dev", "proc", "sys", "tmp", "state", "etc"):
        (tree / directory).mkdir(exist_ok=True)
    for source, name in (
        (busybox, "busybox"),
        (REPO / "guest/hello", "hello"),
        (sftp / "libexec/sftp-server", "sftp-server"),
        (probe, "workspace-probe"),
        (service, "cell-workspace"),
    ):
        target = tree / ("app" if name == "hello" else "bin") / name
        shutil.copyfile(source, target)
        target.chmod(0o755)
        inputs[name] = digest(source)
    for name in ("sh", "echo", "sleep", "mkdir", "cat", "touch"):
        (tree / "bin" / name).symlink_to("busybox")
    if not args.agent_mounts:
        (tree / "bin/sshfs").symlink_to(sshfs / "bin/sshfs")
    for package_name, name in (("nfs", "ganesha.nfsd"), ("transport", "socat")):
        if package_name in extra:
            (tree / "bin" / name).symlink_to(extra[package_name] / "bin" / name)
    (tree / "etc/passwd").write_text(
        "root:x:0:0:root:/:/bin/sh\nnobody:x:65534:65534:nobody:/data:/bin/false\n"
    )
    (tree / "etc/group").write_text("root:x:0:\nnogroup:x:65534:\n")
    make_disk(
        args.output / "application.ext4",
        tree,
        size_mib=32 if args.agent_mounts else 256,
    )
    if args.builder_assets:
        oci_archive(tree, args.output)
    shutil.rmtree(tree)
    for key in ("kernel", "runtime"):
        if key == "runtime" and args.agent_mounts:
            agent = REPO / "target/x86_64-unknown-linux-musl/release/cell-agent"
            if not agent.is_file():
                parser.error("build cell-agent for musl before --agent-mounts")
            runtime = args.output / "runtime-tree"
            for directory in ("bin", "sbin", "dev", "proc", "sys", "run", "tmp"):
                (runtime / directory).mkdir(parents=True)
            for source in map(Path, closure):
                inputs[str(source)] = "pinned trusted runtime closure"
                destination = runtime / source.relative_to("/")
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copytree(source, destination, symlinks=True)
                for directory, _, _ in os.walk(destination):
                    Path(directory).chmod(0o755)
            for source, name in (
                (busybox, "bin/busybox"),
                (agent, "sbin/cell-agent"),
                (REPO / "guest/init", "init"),
            ):
                shutil.copyfile(source, runtime / name)
                (runtime / name).chmod(0o755)
                inputs[name] = digest(source)
            (runtime / "sbin/workspace-sshfs").symlink_to(sshfs / "bin/sshfs")
            (runtime / "bin/sh").symlink_to("busybox")
            make_disk(args.output / "runtime.ext4", runtime, size_mib=256)
            shutil.rmtree(runtime)
            manifest[key].update(
                path="runtime.ext4",
                digest=f"sha256:{digest(args.output / 'runtime.ext4')}",
                size_bytes=(args.output / "runtime.ext4").stat().st_size,
            )
            continue
        source = (
            args.kernel
            if key == "kernel" and args.kernel
            else args.prepared.parent / manifest[key]["path"]
        )
        if key == "kernel" and args.kernel:
            manifest[key].update(
                digest=f"sha256:{digest(source)}", size_bytes=source.stat().st_size
            )
        else:
            assert f"sha256:{digest(source)}" == manifest[key]["digest"]
        name = "vmlinux" if key == "kernel" else "runtime.ext4"
        shutil.copyfile(source, args.output / name)
        manifest[key]["path"] = name
    manifest["application"].update(
        path="application.ext4",
        digest=f"sha256:{digest(args.output / 'application.ext4')}",
        size_bytes=(args.output / "application.ext4").stat().st_size,
    )
    (args.output / "prepared.json").write_text(json.dumps(manifest, indent=2) + "\n")
    if args.builder_assets:
        bundle = json.loads(args.builder_assets.read_text())
        copied = {}
        for name in ("builder.ext4", "cell-agent"):
            artifact = bundle["artifacts"][name]
            source = (args.builder_assets.parent / artifact["path"]).resolve(
                strict=True
            )
            assert (
                source.stat().st_size == artifact["size_bytes"]
                and f"sha256:{digest(source)}" == artifact["digest"]
            )
            shutil.copyfile(source, args.output / name)
            copied[name] = {**artifact, "path": name}
        bundle["artifacts"] = copied
        for name, key in (("vmlinux", "kernel"), ("runtime.ext4", "runtime")):
            value = manifest[key]
            bundle["artifacts"][name] = value.copy()
        bundle["inputs"]["workspace_runtime_manifest"] = digest(
            args.output / "prepared.json"
        )
        bundle["inputs"]["base_builder_manifest"] = digest(args.builder_assets)
        (args.output / "workspace-builder.json").write_text(
            json.dumps(bundle, indent=2) + "\n"
        )
    (args.output / "inputs.json").write_text(json.dumps(inputs, indent=2) + "\n")
    print(args.output / "prepared.json")


if __name__ == "__main__":
    main()
