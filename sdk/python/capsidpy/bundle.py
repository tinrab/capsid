"""Collect a function's source tree into a directory that `capsid bundle import` uploads."""

import sys
import warnings
from pathlib import Path

from capsidpy.constants import MAX_BUNDLE_BYTES, MAX_BUNDLE_ENTRIES
from capsidpy.errors import InvalidInput

# Larger files are usually data or build output, which belong in a dataset.
MAX_FILE_BYTES = 4 * 1024 * 1024
SKIPPED = {"__pycache__", "node_modules", "venv", "build", "dist"}
SDK = ".capsid-sdk"


class BundleError(InvalidInput):
    """Source that cannot become a bundle."""


def reference(function):
    """The function's import root and `module:qualname`, or `path.py:qualname` for a script."""
    qualname = function.__qualname__
    if "<locals>" in qualname:
        raise BundleError(
            f"{qualname} is defined inside a function; define remote functions at module level"
        )
    module = sys.modules[function.__module__]
    path = getattr(module, "__file__", None)
    if path is None:
        raise BundleError(
            f"{function.__module__} has no source file; define remote functions in a file"
        )
    path = Path(path).resolve()
    if function.__module__ == "__main__":
        return path.parent, f"{path.name}:{qualname}"
    depth = function.__module__.count(".") + (path.name == "__init__.py")
    return path.parents[depth], f"{function.__module__}:{qualname}"


def stage(root, target):
    """Copy the code under `root` and this SDK into `target`, and return the byte count."""
    root, target = Path(root), Path(target)
    target.chmod(0o755)
    counted = Counter()
    for source in sorted(root.rglob("*")):
        relative = source.relative_to(root)
        if any(part.startswith(".") or part in SKIPPED for part in relative.parts):
            continue
        if source.is_symlink() or not (source.is_file() or source.is_dir()):
            continue
        if source.is_file() and source.stat().st_size > MAX_FILE_BYTES:
            warnings.warn(
                f"skipping {relative}: files above {MAX_FILE_BYTES >> 20} MiB stay out of "
                "code bundles; put data in a dataset",
                stacklevel=3,
            )
            continue
        copy(source, target / relative, counted)

    sdk = Path(__file__).resolve().parent
    for directory in (target / SDK, target / SDK / "capsidpy"):
        directory.mkdir()
        directory.chmod(0o755)
    for source in sorted(sdk.rglob("*")):
        relative = source.relative_to(sdk)
        if "__pycache__" in relative.parts:
            continue
        copy(source, target / SDK / "capsidpy" / relative, counted)
    return counted.bytes


class Counter:
    def __init__(self):
        self.bytes = 0
        self.entries = 0


def copy(source, destination, counted):
    counted.entries += 1
    if counted.entries > MAX_BUNDLE_ENTRIES:
        raise BundleError(
            f"code holds more than {MAX_BUNDLE_ENTRIES} files and directories; "
            "move the functions into a smaller directory"
        )
    if source.is_dir():
        destination.mkdir(parents=True, exist_ok=True)
        destination.chmod(0o755)
        return
    counted.bytes += source.stat().st_size
    if counted.bytes > MAX_BUNDLE_BYTES:
        raise BundleError(
            f"code is larger than {MAX_BUNDLE_BYTES >> 20} MiB; put data in a dataset"
        )
    import shutil

    shutil.copyfile(source, destination)
    # Only the executable bit carries meaning in the bundle's identity.
    destination.chmod(0o755 if source.stat().st_mode & 0o111 else 0o644)
