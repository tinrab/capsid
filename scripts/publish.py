"""Lists the workspace crates whose version crates.io does not have, and publishes them with --publish.

--dry-run packages and builds them as crates.io would, without uploading; it catches files a crate's
`include` leaves out and calls into dependency versions that crates.io lacks.
"""

import argparse
import json
import subprocess
import sys
import urllib.error
import urllib.request


def index_path(name):
    if len(name) <= 2:
        return f"{len(name)}/{name}"
    if len(name) == 3:
        return f"3/{name[0]}/{name}"
    return f"{name[:2]}/{name[2:4]}/{name}"


def published_versions(name):
    request = urllib.request.Request(
        f"https://index.crates.io/{index_path(name.lower())}",
        headers={"User-Agent": "capsid-publish"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            lines = response.read().decode().splitlines()
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    return {json.loads(line)["vers"] for line in lines if line.strip()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--publish", action="store_true", help="run cargo publish")
    mode.add_argument(
        "--dry-run", action="store_true", help="run cargo publish --dry-run"
    )
    arguments = parser.parse_args()

    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    pending = []
    # `publish = false` is an empty list of registries.
    for package in sorted(metadata["packages"], key=lambda package: package["name"]):
        if package["publish"] == []:
            continue
        name, version = package["name"], package["version"]
        versions = published_versions(name)
        if versions is None:
            print(f"publish {name} {version} (new crate)")
            pending.append(name)
        elif version in versions:
            print(f"skip {name} {version}")
        else:
            print(f"publish {name} {version}")
            pending.append(name)

    if not pending or not (arguments.publish or arguments.dry_run):
        return
    # Cargo builds every package before it uploads any, then uploads them in
    # dependency order.
    command = [
        "cargo",
        "publish",
        "--locked",
        *(["--dry-run"] if arguments.dry_run else []),
        *(f"--package={name}" for name in pending),
    ]
    sys.exit(subprocess.run(command, check=False).returncode)


if __name__ == "__main__":
    main()
