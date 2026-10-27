#!/usr/bin/env python3
"""Check resource accounting across real process exit without reaping its PID."""

import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from acceptance_process import identity, process, resources, terminate_owned


class ProcessResources(unittest.TestCase):
    def test_owned_termination_confirms_real_process_death(self):
        with subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"]
        ) as child:
            try:
                owned = identity(child.pid)
                forced, live = terminate_owned([owned], timeout=5)
                self.assertEqual(forced, [owned])
                self.assertEqual(live, [])
                self.assertEqual(child.wait(timeout=5), -9)
            finally:
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=5)

    def test_changed_start_identity_never_signals_the_process(self):
        with subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"]
        ) as child:
            try:
                owned = identity(child.pid)
                changed = {**owned, "start_ticks": owned["start_ticks"] + 1}
                forced, live = terminate_owned([changed], timeout=0.1)
                self.assertEqual((forced, live), ([], []))
                self.assertIsNone(child.poll())
            finally:
                child.terminate()
                child.wait(timeout=5)

    def test_already_reaped_process_requires_no_signal(self):
        with subprocess.Popen([sys.executable, "-c", "pass"]) as child:
            owned = identity(child.pid)
            child.wait(timeout=5)
            self.assertEqual(terminate_owned([owned], timeout=0.1), ([], []))

    def test_live_process_retains_memory_and_identity(self):
        sample = resources(os.getpid())
        self.assertEqual(sample["start_ticks"], identity(os.getpid())["start_ticks"])
        self.assertGreater(sample["rss_kib"], 0)
        self.assertGreaterEqual(sample["peak_rss_kib"], sample["rss_kib"])
        self.assertGreater(sample["descriptors"], 0)

    def test_address_space_can_disappear_between_stat_and_status(self):
        with subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import sys; data = bytearray(8 * 1024**2); "
                "print('ready', flush=True); sys.stdin.read()",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as child:
            self.assertEqual(child.stdout.readline(), "ready\n")
            owned = identity(child.pid)
            read_text = Path.read_text
            interrupted = False

            def read_and_exit(path, *args, **kwargs):
                nonlocal interrupted
                text = read_text(path, *args, **kwargs)
                if path == Path(f"/proc/{child.pid}/stat") and not interrupted:
                    interrupted = True
                    child.kill()
                    os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
                return text

            with patch.object(Path, "read_text", read_and_exit):
                sample = resources(child.pid)
            self.assertTrue(interrupted)
            self.assertEqual(sample["start_ticks"], owned["start_ticks"])
            self.assertEqual(sample["rss_kib"], 0)
            self.assertEqual(sample["peak_rss_kib"], 0)
            self.assertFalse(process(owned))


if __name__ == "__main__":
    unittest.main()
