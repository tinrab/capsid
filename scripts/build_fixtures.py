#!/usr/bin/env python3
"""Build every fixture the acceptance suites read, rebuilding only those whose inputs changed.

Each fixture keeps a stamp beside it with the digest of its inputs: the builder
scripts, the guest programs it carries, the fixtures it derives from, and pinned
tools and references. Run inside nix develop.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import build_builder
import example_models
from guest_images import REPO, build_guest_packages, digest

FIXTURES = REPO / "fixtures"
PYTHON = [sys.executable]
POSTGRES = "docker.io/library/postgres@sha256:aa90e97ee862e558111d34cfb8b2c4bec768c2b039fb791341686928560263b3"
PYTHON_IMAGE = "docker.io/library/python@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7"
LLAMA = "ghcr.io/ggml-org/llama.cpp@sha256:9dcc280118c4cf888cf9cdcf9c6ddfbcab19ef53593d5da451ee5f83c3b2437a"
WHEEL = "six==1.17.0"
WHEEL_NAME = "six-1.17.0-py2.py3-none-any.whl"
WHEEL_SHA256 = "4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274"
# Pure Python, so a sandbox of any Python 3 image imports it from a dataset.
S3_CLIENTS = "boto3==1.44.23"


def tree_digest(*roots):
    """Digest every regular file under the roots, or a root that is a file,
    by path and content."""
    hasher = hashlib.sha256()
    for root in map(Path, roots):
        paths = [root] if root.is_file() else root.rglob("*")
        for path in sorted(p for p in paths if p.is_file()):
            if {"__pycache__", "node_modules"} & set(path.parts):
                continue
            hasher.update(str(path.relative_to(REPO)).encode() + b"\0")
            hasher.update(digest(path).encode())
    return hasher.hexdigest()


def script(name):
    """The digests of a builder and of the module that every builder shares."""
    return [digest(REPO / "scripts" / each) for each in (name, "guest_images.py")]


class Fixture:
    def __init__(self, name, output, inputs, build, large=False):
        self.name, self.output, self.inputs, self.build = name, output, inputs, build
        self.large = large

    @property
    def stamp(self):
        return self.output.with_name(self.output.name + ".stamp.json")

    def current(self, inputs):
        try:
            return (
                self.output.exists()
                and json.loads(self.stamp.read_bytes())["inputs"] == inputs
            )
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            return False


def run(command, **kwargs):
    print("+", " ".join(map(str, command)), flush=True)
    subprocess.run(list(map(str, command)), cwd=REPO, check=True, **kwargs)


def replace(output, build):
    """Build into a fresh sibling directory, then swap it into place."""
    staging = output.with_name(output.name + ".new")
    shutil.rmtree(staging, ignore_errors=True)
    staging.unlink(missing_ok=True)
    build(staging)
    if output.is_dir():
        shutil.rmtree(output)
    else:
        output.unlink(missing_ok=True)
    staging.rename(output)


def fixtures():
    # Cargo rebuilds only what changed, and the fixtures follow the programs it
    # produced.
    binaries = build_guest_packages(["capsid-agent", "capsid-builder"])
    build_guest_packages(["capsid-isolate"])
    build_guest_packages(["capsid-workspace"])
    build_guest_packages(["capsid-workspace"], examples=["workspace-probe"])

    def programs(*names):
        return {name: digest(binaries / name) for name in names}

    tools = {name: os.environ.get(name) for name in build_builder.TOOLS}
    builder = FIXTURES / "builder/builder.json"

    def oci(mode):
        def build(staging):
            # The builder writes its archive beside the layout as `<mode>.oci.tar`,
            # since it replaces the `.new` suffix.
            run(
                [
                    *PYTHON,
                    "scripts/build_oci_fixture.py",
                    "--mode",
                    mode,
                    "--output",
                    staging,
                ]
            )

        return Fixture(
            f"oci-{mode}",
            FIXTURES / "oci" / mode,
            # The images carry programs built from `guest/`, such as the
            # private network probe.
            lambda: {
                "script": script("build_oci_fixture.py"),
                "mode": mode,
                "guest": tree_digest(REPO / "guest"),
                "busybox": tools["CAPSID_GUEST_BUSYBOX"],
            },
            build,
        )

    def fetched(name, reference, large=False):
        return Fixture(
            name,
            FIXTURES / "oci" / name,
            lambda: {"reference": reference},
            lambda staging: run(
                [
                    "cargo",
                    "run",
                    "--quiet",
                    "--locked",
                    "-p",
                    "capsid-registry",
                    "--example",
                    "fetch",
                    "--",
                    reference,
                    "--layout",
                    staging,
                ]
            ),
            large,
        )

    def workspace(name, *flags):
        return Fixture(
            name,
            FIXTURES / name,
            lambda: {
                "script": script("build_workspace_fixture.py"),
                "hello": digest(REPO / "guest/hello"),
                "builder": digest(builder),
                "programs": programs("capsid-workspace", "examples/workspace-probe"),
                "flags": list(map(str, flags)),
            },
            lambda staging: run(
                [
                    *PYTHON,
                    "scripts/build_workspace_fixture.py",
                    "--output",
                    staging,
                    *flags,
                ]
            ),
        )

    def image(name, source, *sdks):
        output = FIXTURES / "oci" / f"{name}.oci.tar"
        return Fixture(
            f"{name}-image",
            output,
            lambda: {"tree": tree_digest(REPO / "examples" / source, *sdks)},
            lambda staging: run(["just", f"build-{name}-image", staging]),
        )

    def s3_clients(staging):
        staging.mkdir(parents=True)
        (staging / "bin").mkdir()
        shutil.copy(os.environ["CAPSID_LITESTREAM"], staging / "bin/litestream")
        run(
            [
                "uv",
                "pip",
                "install",
                "--quiet",
                "--python",
                sys.executable,
                "--target",
                staging,
                S3_CLIENTS,
            ]
        )

    def wheel(staging):
        staging.mkdir(parents=True)
        run(
            [
                "uv",
                "run",
                "--no-project",
                "--with",
                "pip",
                "python",
                "-m",
                "pip",
                "download",
                "--no-deps",
                "--only-binary",
                ":all:",
                "--dest",
                staging,
                WHEEL,
            ]
        )
        if digest(staging / WHEEL_NAME) != WHEEL_SHA256:
            raise RuntimeError(f"{WHEEL_NAME} does not match its pinned digest")

    return [
        Fixture(
            "builder",
            FIXTURES / "builder",
            lambda: {
                "script": script("build_builder.py"),
                "programs": programs(
                    "capsid-agent", "capsid-builder", "capsid-isolate"
                ),
                "init": tree_digest(REPO / "guest/init", REPO / "guest/builder-init"),
                "tools": tools,
            },
            lambda staging: run(
                [*PYTHON, "scripts/build_builder.py", "--output", staging]
            ),
        ),
        Fixture(
            "hello",
            FIXTURES / "hello",
            lambda: {
                "script": script("build_fixture.py"),
                "hello": digest(REPO / "guest/hello"),
                "builder": digest(builder),
            },
            lambda staging: run(
                [*PYTHON, "scripts/build_fixture.py", "--output", staging]
            ),
        ),
        oci("hello"),
        oci("app"),
        oci("identity"),
        oci("private-network"),
        fetched("postgres", POSTGRES),
        fetched("python", PYTHON_IMAGE),
        fetched("llama", LLAMA, large=True),
        workspace("workspace", "--image"),
        workspace("workspace-sshfs", "--sshfs"),
        image("ledger", "ledgers", REPO / "sdk/python"),
        image(
            "database",
            "databases",
            REPO / "sdk/python",
            REPO / "sdk/typescript/sdk/src",
            REPO / "sdk/typescript/sdk/package.json",
        ),
        image("crawler", "crawler"),
        image("batch", "batch"),
        Fixture(
            "models",
            FIXTURES / "models",
            lambda: {"script": script("example_models.py")},
            example_models.fetch,
        ),
        Fixture(
            "s3-clients",
            FIXTURES / "s3-clients",
            lambda: {
                "requirement": S3_CLIENTS,
                "litestream": os.environ["CAPSID_LITESTREAM"],
            },
            s3_clients,
        ),
        Fixture(
            "wheel",
            FIXTURES / "wheels",
            lambda: {"wheel": WHEEL, "sha256": WHEEL_SHA256},
            wheel,
        ),
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--force", action="append", default=[], help="rebuild this fixture by name"
    )
    parser.add_argument(
        "--large", action="store_true", help="also fetch what takes several GB"
    )
    parser.add_argument("--list", action="store_true", help="list fixture names")
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to select the pinned guest tools")
    every = fixtures()
    names = {fixture.name for fixture in every}
    if args.list:
        print("\n".join(sorted(names)))
        return 0
    if unknown := set(args.force) - names:
        parser.error(f"unknown fixtures: {', '.join(sorted(unknown))}")
    for fixture in every:
        if fixture.large and not args.large:
            continue
        inputs = fixture.inputs()
        if fixture.name not in args.force and fixture.current(inputs):
            print(f"current: {fixture.name}", flush=True)
            continue
        print(f"building: {fixture.name}", flush=True)
        fixture.output.parent.mkdir(parents=True, exist_ok=True)
        replace(fixture.output, fixture.build)
        fixture.stamp.write_text(json.dumps({"inputs": inputs}, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
