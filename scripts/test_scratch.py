#!/usr/bin/env python3
"""Verify that configurable workspace roots cannot relocate atomic staging paths."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import scratch


class ScratchPlacement(unittest.TestCase):
    def test_explicit_staging_stays_on_its_publication_filesystem(self):
        with (
            tempfile.TemporaryDirectory(prefix="capsid-stage-") as selected,
            tempfile.TemporaryDirectory(
                prefix="capsid-other-", dir="/dev/shm"
            ) as shared,
            patch.dict(os.environ, CAPSID_TEST_SCRATCH_ROOT=shared),
            scratch.TemporaryDirectory(dir=selected) as stage,
        ):
            self.assertEqual(Path(stage).parent, Path(selected).resolve())
            source = Path(stage) / "archive"
            source.write_bytes(b"complete archive")
            published = Path(selected) / "published"
            os.link(source, published)
            self.assertEqual(published.read_bytes(), b"complete archive")

    def test_shared_setting_overrides_a_workspace_default(self):
        with (
            tempfile.TemporaryDirectory(prefix="capsid-selected-") as selected,
            tempfile.TemporaryDirectory(prefix="capsid-default-") as fallback,
            patch.dict(os.environ, CAPSID_TEST_SCRATCH_ROOT=selected),
        ):
            created = Path(scratch.mkdtemp(default_dir=fallback))
            try:
                self.assertEqual(created.parent, Path(selected).resolve())
            finally:
                created.rmdir()

    def test_explicit_test_root_overrides_the_shared_setting(self):
        with (
            tempfile.TemporaryDirectory(prefix="capsid-selected-") as selected,
            tempfile.TemporaryDirectory(prefix="capsid-shared-") as shared,
            patch.dict(os.environ, CAPSID_TEST_SCRATCH_ROOT=shared),
            scratch.TemporaryDirectory(root=selected) as created,
        ):
            self.assertEqual(Path(created).parent, Path(selected).resolve())


if __name__ == "__main__":
    unittest.main()
