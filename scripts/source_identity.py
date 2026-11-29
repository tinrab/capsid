"""Digest the checked-out sources a qualification report was produced from."""

import subprocess
from pathlib import Path

from guest_images import digest

REPO = Path(__file__).resolve().parent.parent
SUFFIXES = {".rs", ".py", ".toml", ".lock", ".nix"}
FILES = {"justfile", "guest/init", "guest/builder-init"}


def source_identity():
    listed = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=REPO,
        capture_output=True,
        check=True,
    ).stdout.decode()
    return {
        name: digest(REPO / name)
        for name in sorted(listed.split("\0"))
        if name
        and (REPO / name).is_file()
        and (Path(name).suffix in SUFFIXES or name in FILES)
        and Path(name).parts[0] != ".artifacts"
    }
