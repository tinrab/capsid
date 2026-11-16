#!/usr/bin/env python3
"""Check portable installer imports and defaults without installing a service."""

import hashlib
import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path

import scratch

REPO = Path(__file__).resolve().parent.parent


class InstallerBootstrap(unittest.TestCase):
    def setUp(self):
        self.temporary = scratch.TemporaryDirectory(prefix="ci-", default_dir="/tmp")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.helper = self.root / "libexec"
        self.helper.mkdir()
        for name in ("install.py", "release_bundle.py"):
            shutil.copyfile(REPO / "scripts" / name, self.helper / name)
        self.environment = dict(os.environ, HOME=str(self.root / "home"))
        self.environment.pop("PYTHONPATH", None)
        self.archive = self.root / "selected.tar.gz"
        self.archive.write_bytes(b"unit rendering does not unpack archives")
        self.sha = hashlib.sha256(self.archive.read_bytes()).hexdigest()

    def run_installer(self, *arguments):
        return subprocess.run(
            [sys.executable, str(self.helper / "install.py"), *arguments],
            cwd=self.root,
            env=self.environment,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def preview(self, *arguments):
        return self.run_installer(
            "--archive",
            str(self.archive),
            "--sha256",
            self.sha,
            "--user",
            "--print-unit",
            *arguments,
        )

    def test_portable_help_has_no_checkout_dependency_or_bytecode_writes(self):
        result = self.run_installer("--help")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            sorted(path.name for path in self.helper.iterdir()),
            ["install.py", "release_bundle.py"],
        )

    def test_user_defaults_render_without_creating_state(self):
        result = self.preview("--diagnostic-unjailed")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(str(self.root / "home/.local/lib/cell/releases"), result.stdout)
        self.assertIn(str(self.root / "home/.cell/api.sock"), result.stdout)
        self.assertFalse((self.root / "home").exists())

    def test_diagnostic_execution_is_always_explicit(self):
        result = self.preview()
        self.assertEqual(result.returncode, 1)
        self.assertIn("explicit --diagnostic-unjailed", result.stderr)

    def test_custom_paths_override_defaults(self):
        result = self.preview(
            "--diagnostic-unjailed",
            "--prefix",
            str(self.root / "custom"),
            "--state-dir",
            str(self.root / "state"),
            "--socket",
            str(self.root / "custom.sock"),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(str(self.root / "custom.sock"), result.stdout)
        self.assertNotIn("home/.cell/api.sock", result.stdout)

    def test_worker_defaults_have_no_controller_socket(self):
        result = self.preview("--diagnostic-unjailed", "--role", "worker")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            str(self.root / "home/.local/lib/cell-worker/releases"), result.stdout
        )
        self.assertIn(str(self.root / "home/.cell-worker"), result.stdout)
        self.assertNotIn("--socket", result.stdout)


if __name__ == "__main__":
    unittest.main()
