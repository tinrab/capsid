"""The checkout that the scripts run from."""

import hashlib
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

SUFFIXES = {".js", ".lock", ".nft", ".nix", ".py", ".rs", ".sql", ".toml", ".ts"}
FILES = {"justfile", "guest/init", "guest/builder-init"}


def source_digest():
    """The SHA-256 over the names and contents of the source files, new ones
    included, or None where Git doesn't read the checkout."""
    listed = subprocess.run(
        [
            # In the test VM the checkout belongs to another user.
            *("git", "-c", "safe.directory=*", "ls-files", "-z"),
            *("--cached", "--others", "--exclude-standard"),
        ],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    )
    if listed.returncode != 0:
        return None
    combined = hashlib.sha256()
    for name in sorted(filter(None, listed.stdout.split("\0"))):
        path = REPO / name
        if (path.suffix in SUFFIXES or name in FILES) and path.is_file():
            content = hashlib.sha256(path.read_bytes()).hexdigest()
            combined.update(f"{content} {name}\n".encode())
    return combined.hexdigest()
