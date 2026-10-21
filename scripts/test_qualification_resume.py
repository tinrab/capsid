#!/usr/bin/env python3
"""Check qualification retries without overwriting or losing earlier reports."""

import tempfile
import unittest
from pathlib import Path

from qualify_private_network import runtime_directory


class QualificationResume(unittest.TestCase):
    def test_first_run_uses_the_named_directory(self):
        output = Path("/tmp/qualification")
        self.assertEqual(runtime_directory(output, "workers", None), output / "workers")

    def test_passed_retry_reuses_its_actual_report_directory(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root)
            retry = output / "workers-retry-2"
            retry.mkdir()
            report = retry / "report.json"
            report.write_text('{"result": "diagnostic_pass"}')
            previous = {
                "command": ["python", "driver.py", "--report-dir", str(retry)],
                "result": "pass",
            }
            selected = runtime_directory(output, "workers", previous)
            self.assertEqual(selected / "report.json", report)
            self.assertEqual(report.read_text(), '{"result": "diagnostic_pass"}')

    def test_failed_retry_preserves_existing_reports(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root)
            for name in ("workers", "workers-retry-1", "workers-retry-2"):
                directory = output / name
                directory.mkdir()
                (directory / "report.json").write_text('{"result": "failed"}')
            previous = {
                "command": [
                    "python",
                    "driver.py",
                    "--report-dir",
                    str(output / "workers-retry-2"),
                ],
                "result": "failed",
            }
            selected = runtime_directory(output, "workers", previous)
            self.assertEqual(selected, output / "workers-retry-3")
            self.assertFalse(selected.exists())
            self.assertEqual(len(list(output.glob("*/report.json"))), 3)

    def test_failure_before_directory_creation_reuses_the_selected_path(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root)
            directory = output / "workers-retry-1"
            previous = {
                "command": ["python", "driver.py", "--report-dir", str(directory)],
                "result": "failed",
            }
            self.assertEqual(runtime_directory(output, "workers", previous), directory)


if __name__ == "__main__":
    unittest.main()
