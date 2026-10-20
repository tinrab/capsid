"""Read capabilities from the executable being exercised, never the checkout."""

import hashlib
import json
import subprocess
from pathlib import Path


def describe(binary, *, env=None):
    binary = Path(binary).resolve(strict=True)
    with binary.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    result = subprocess.run(
        [str(binary), "version", "--json"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
        env=env,
    )
    capabilities = json.loads(result.stdout)
    versions = capabilities.get("state_versions")
    if not isinstance(versions, dict) or set(versions) != {"controller", "worker"}:
        raise ValueError("executable did not declare its supported state formats")
    if any(type(value) is not int or value < 1 for value in versions.values()):
        raise ValueError("executable declared invalid state formats")
    return {"sha256": digest, "capabilities": capabilities}
