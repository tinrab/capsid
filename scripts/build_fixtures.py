#!/usr/bin/env python3
"""Build every fixture the acceptance suites read, rebuilding only those whose inputs changed.

Each fixture keeps a stamp beside it with the digest of its inputs: the builder
script, the guest agent for fixtures that carry one, the fixtures it derives
from, and pinned references. Run inside nix develop.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from guest_images import build_guest_packages, digest

REPO = Path(__file__).resolve().parent.parent
FIXTURES = REPO / "fixtures"
PYTHON = [sys.executable]
POSTGRES = "docker.io/library/postgres@sha256:aa90e97ee862e558111d34cfb8b2c4bec768c2b039fb791341686928560263b3"
WHEEL = "six==1.17.0"
WHEEL_NAME = "six-1.17.0-py2.py3-none-any.whl"
WHEEL_SHA256 = "4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274"


def tree_digest(*roots):
    """Digest every regular file under the roots by path and content."""
    hasher = hashlib.sha256()
    for root in roots:
        for path in sorted(p for p in Path(root).rglob("*") if p.is_file()):
            if "__pycache__" in path.parts:
                continue
            hasher.update(str(path.relative_to(REPO)).encode() + b"\0")
            hasher.update(digest(path).encode())
    return hasher.hexdigest()


def script(name):
    return digest(REPO / "scripts" / name)


class Fixture:
    def __init__(self, name, output, inputs, build):
        self.name, self.output, self.inputs, self.build = name, output, inputs, build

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


def fixtures(capsid):
    agent = digest(
        build_guest_packages(REPO, ["capsid-agent", "capsid-builder"]) / "capsid-agent"
    )
    builder = FIXTURES / "builder/builder.json"
    hello = FIXTURES / "hello/prepared.json"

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
            lambda: {"script": script("build_oci_fixture.py"), "mode": mode},
            build,
        )

    def workspace(name, *flags):
        return Fixture(
            name,
            FIXTURES / name,
            lambda: {
                "script": script("build_workspace_fixture.py"),
                "agent": agent,
                "hello": digest(hello),
                "builder": digest(builder),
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

    def image(name, source):
        output = FIXTURES / "oci" / f"{name}.oci.tar"
        return Fixture(
            f"{name}-image",
            output,
            lambda: {
                "tree": tree_digest(REPO / "examples" / source, REPO / "sdk/python")
            },
            lambda staging: run(["just", f"build-{name}-image", staging]),
        )

    def isolate():
        # Cargo rebuilds only when the isolate's sources changed, and the
        # stamp follows the binary it produced.
        binary = build_guest_packages(REPO, ["capsid-isolate"]) / "capsid-isolate"

        def build(staging):
            staging.mkdir(parents=True)
            shutil.copy2(binary, staging / "capsid-isolate")
            run(["strip", staging / "capsid-isolate"])

        return Fixture(
            "isolate", FIXTURES / "isolate", lambda: {"binary": digest(binary)}, build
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
            lambda: {"script": script("build_builder.py"), "agent": agent},
            lambda staging: run(
                [*PYTHON, "scripts/build_builder.py", "--output", staging]
            ),
        ),
        Fixture(
            "hello",
            FIXTURES / "hello",
            lambda: {"script": script("build_fixture.py"), "agent": agent},
            lambda staging: run(
                [*PYTHON, "scripts/build_fixture.py", "--output", staging]
            ),
        ),
        oci("hello"),
        oci("identity"),
        oci("private-network"),
        Fixture(
            "postgres",
            FIXTURES / "oci/postgres",
            lambda: {"reference": POSTGRES},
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
                    POSTGRES,
                    "--layout",
                    staging,
                ]
            ),
        ),
        Fixture(
            "python",
            FIXTURES / "python",
            lambda: {
                "script": script("build_python_fixture.py"),
                "builder": digest(builder),
            },
            lambda staging: run(
                [
                    *PYTHON,
                    "scripts/build_python_fixture.py",
                    "--capsid",
                    capsid,
                    "--assets",
                    builder,
                    "--output",
                    staging,
                    "--diagnostic-unjailed",
                ]
            ),
        ),
        workspace("workspace", "--agent-mounts", "--builder-assets", builder),
        workspace("workspace-sshfs"),
        image("ledger", "ledgers"),
        image("crawler", "crawler"),
        isolate(),
        Fixture(
            "wheel",
            FIXTURES / "wheels",
            lambda: {"wheel": WHEEL, "sha256": WHEEL_SHA256},
            wheel,
        ),
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, default=REPO / "target/debug/capsid")
    parser.add_argument(
        "--force", action="append", default=[], help="rebuild this fixture by name"
    )
    parser.add_argument("--list", action="store_true", help="list fixture names")
    args = parser.parse_args()
    if not os.environ.get("CAPSID_GUEST_BUSYBOX"):
        parser.error("enter nix develop to select the pinned guest tools")
    if not args.capsid.is_file():
        parser.error(f"{args.capsid} is missing; run just build first")
    every = fixtures(args.capsid.resolve())
    names = {fixture.name for fixture in every}
    if args.list:
        print("\n".join(sorted(names)))
        return 0
    if unknown := set(args.force) - names:
        parser.error(f"unknown fixtures: {', '.join(sorted(unknown))}")
    for fixture in every:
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
