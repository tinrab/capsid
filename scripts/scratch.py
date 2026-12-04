"""Private scratch storage. Explicit directories take precedence over shared defaults."""

import os
import tempfile
from pathlib import Path


def _directory(directory, root, default_dir):
    if directory is not None and root is not None:
        raise ValueError("select either dir or root, not both")
    selected = directory if directory is not None else root
    if selected is None:
        selected = os.environ.get("CAPSID_TEST_SCRATCH_ROOT", default_dir)
    if selected is not None:
        selected = Path(selected).resolve(strict=True)
        if not selected.is_dir():
            raise ValueError("scratch root must be an existing directory")
    return selected


def mkdtemp(*args, dir=None, root=None, default_dir=None, **kwargs):
    return tempfile.mkdtemp(*args, dir=_directory(dir, root, default_dir), **kwargs)


class TemporaryDirectory(tempfile.TemporaryDirectory):
    def __init__(self, *args, dir=None, root=None, default_dir=None, **kwargs):
        super().__init__(*args, dir=_directory(dir, root, default_dir), **kwargs)
