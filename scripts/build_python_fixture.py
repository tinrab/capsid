#!/usr/bin/env python3
"""Build a trusted Python application disk from the development Nix closure."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import scratch
from guest_images import TRUSTED_DISK_CONFIG, digest, make_disk, trusted_formatter

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    python = Path(sys.executable).resolve(strict=True)
    prefix = python.parent.parent
    if prefix.parent != Path("/nix/store"):
        parser.error("use nix develop and uv run --no-project --no-managed-python")
    closure = sorted(
        Path(line)
        for line in subprocess.check_output(
            ["nix-store", "--query", "--requisites", prefix], text=True
        ).splitlines()
    )
    if any(path.parent != Path("/nix/store") for path in closure):
        raise ValueError("Python closure contains a path outside the Nix store")
    hashes = subprocess.check_output(
        ["nix-store", "--query", "--hash", *closure], text=True
    ).splitlines()
    if len(hashes) != len(closure):
        raise ValueError("incomplete Python closure identity")
    base_path = args.base.resolve(strict=True)
    base = json.loads(base_path.read_text())
    busybox = Path(os.environ["CELL_GUEST_BUSYBOX"])
    program = REPO / "scripts/guest_restricted_agent.py"
    fingerprint = {
        "python": str(python),
        "closure": dict(zip(map(str, closure), hashes, strict=True)),
        "base": digest(base_path),
        "busybox": digest(busybox),
        "program": digest(program),
        "recipe": digest(Path(__file__)),
        "image_helpers": digest(REPO / "scripts/guest_images.py"),
        "disk_config": digest(TRUSTED_DISK_CONFIG),
        "formatter": digest(trusted_formatter()),
    }
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    published = output / "prepared.json"
    if (output / "build.json").exists() and published.exists():
        previous = json.loads(published.read_text())
        if json.loads((output / "build.json").read_text()) == fingerprint:
            for key in ("kernel", "runtime", "application"):
                artifact = previous[key]
                if digest(output / artifact["path"]) != artifact["sha256"]:
                    raise ValueError(f"corrupt published {key}")
            print(published)
            return
    with scratch.TemporaryDirectory(prefix=".python-fixture-", dir=output) as temporary:
        staging = Path(temporary)
        tree = staging / "application"
        for name in (
            "bin",
            "dev",
            "proc",
            "sys",
            "run",
            "tmp",
            "app",
            "state",
            "nix/store",
        ):
            (tree / name).mkdir(parents=True, exist_ok=True)
        for path in closure:
            shutil.copytree(path, tree / "nix/store" / path.name, symlinks=True)
        shutil.copyfile(busybox, tree / "bin/busybox")
        (tree / "bin/busybox").chmod(0o755)
        for name in ("sh", "echo", "sleep", "mkdir", "cat", "touch"):
            (tree / "bin" / name).symlink_to("busybox")
        (tree / "bin/python3").symlink_to(python)
        shutil.copyfile(program, tree / "app/restricted_agent.py")
        # Store dependencies are read-only guest inputs; execution has a separate
        # 128 MiB writable disk and the usual 512 MiB memory reservation.
        application = staging / "application.ext4"
        make_disk(application, tree, size_mib=320)
        manifest = dict(base)
        for key in ("kernel", "runtime"):
            artifact = base[key]
            source = base_path.parent / artifact["path"]
            if digest(source) != artifact["sha256"]:
                raise ValueError(f"corrupt base {key}")
            destination = output / artifact["path"]
            if not destination.exists():
                shutil.copyfile(source, destination)
                destination.chmod(0o444)
            if digest(destination) != artifact["sha256"]:
                raise ValueError(f"corrupt retained {key}")
        checksum = digest(application)
        name = f"{checksum}-application.ext4"
        destination = output / name
        if destination.exists():
            if digest(destination) != checksum:
                raise ValueError("corrupt retained application disk")
        else:
            application.chmod(0o444)
            application.rename(destination)
        manifest["application"] = {
            "path": name,
            "sha256": checksum,
            "size_bytes": destination.stat().st_size,
        }
        manifest["argv"] = ["/bin/python3", "-B", "-u", "/app/restricted_agent.py"]
        if fingerprint["program"] != digest(program) or fingerprint["recipe"] != digest(
            Path(__file__)
        ):
            raise RuntimeError(
                "Python fixture sources changed during preparation; rerun the build"
            )
        (staging / "prepared.json").write_text(json.dumps(manifest, indent=2) + "\n")
        (staging / "build.json").write_text(json.dumps(fingerprint, indent=2) + "\n")
        os.replace(staging / "prepared.json", published)
        os.replace(staging / "build.json", output / "build.json")
    print(published)


if __name__ == "__main__":
    main()
