#!/usr/bin/env python3
"""Install the `capsid` command with `install.sh` from a web server on loopback, as a
user without root and into a home of its own."""

import functools
import http.server
import os
import subprocess
import threading
import unittest
from pathlib import Path

import scratch
from release import ARCHITECTURE, install_script, pack

VERSION = "1.2.3"
TOP = f"capsid-command-{VERSION}"


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


@unittest.skipIf(os.geteuid() == 0, "as root the script sets up a server")
class InstallScriptTest(unittest.TestCase):
    def setUp(self):
        directory = scratch.TemporaryDirectory(prefix="capsid-install-script-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.home = self.root / "home"
        self.files = self.root / "files"
        self.files.mkdir()
        program = self.root / "capsid"
        program.write_text(f"#!/bin/sh\necho capsid {VERSION}\n")
        program.chmod(0o755)
        license_text = self.root / "capsid.txt"
        license_text.write_text("a license\n")
        self.archive = self.files / f"{TOP}-{ARCHITECTURE}-linux.tar.gz"
        entries = {
            f"{TOP}/bin/capsid": program,
            f"{TOP}/share/licenses/capsid.txt": license_text,
        }
        pack(self.archive, entries)
        self.script = install_script(VERSION, self.archive, self.archive)
        handler = functools.partial(QuietHandler, directory=self.files)
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def install(self):
        address = f"http://127.0.0.1:{self.server.server_port}"
        return subprocess.run(
            ["sh"],
            input=self.script,
            env={
                "HOME": str(self.home),
                "PATH": os.environ["PATH"],
                "CAPSID_DOWNLOAD_URL": address,
            },
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_puts_the_command_in_the_home(self):
        program = self.home / ".local/bin/capsid"
        for _ in range(2):
            done = self.install()
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn(f"Add {program.parent} to your PATH.", done.stdout)
            self.assertEqual(os.listdir(program.parent), ["capsid"])
            version = subprocess.check_output([program, "version"], text=True)
            self.assertEqual(version, f"capsid {VERSION}\n")
            licenses = self.home / ".local/share/licenses/capsid"
            self.assertEqual(os.listdir(licenses), ["capsid.txt"])

        program.write_text("#!/bin/sh\necho another program\n")
        self.assertIn("is another program", self.install().stderr)
        self.assertIn("another program", program.read_text())

    def test_refuses_an_archive_with_a_changed_byte(self):
        content = bytearray(self.archive.read_bytes())
        content[-1] ^= 1
        self.archive.write_bytes(content)
        done = self.install()
        self.assertEqual(done.returncode, 1)
        self.assertIn("has the wrong SHA-256", done.stderr)
        self.assertEqual(os.listdir(self.home / ".local/bin"), [])


if __name__ == "__main__":
    unittest.main()
