"""A project of Python programs that use the SDK from the checkout against a suite's
daemon."""

import json
import os
import subprocess
import sys

from repository import REPO

# How long a program may take, the images it builds included.
PROGRAM_TIMEOUT = 1200


class SdkProject:
    """A directory of programs, which find the daemon and the image to run in
    `TEST_CAPSID_SOCKET` and `TEST_IMAGE`."""

    def __init__(self, report, session, image, files):
        self.report = report
        self.root = report.root / "project"
        self.root.mkdir()
        for name, text in files.items():
            self.write(name, text)
        self.environment = {
            **os.environ,
            "CAPSID": str(session.capsid),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "TEST_CAPSID_SOCKET": str(session.socket_path),
            "TEST_IMAGE": image,
        }

    def write(self, name, text):
        (self.root / name).write_text(text)

    def run(self, program, *argv, **environment):
        """Run a program, append what it wrote to its log, and return its output."""
        result = subprocess.run(
            [sys.executable, program, *argv],
            cwd=self.root,
            env={**self.environment, **environment},
            capture_output=True,
            text=True,
            timeout=PROGRAM_TIMEOUT,
            check=False,
        )
        with (self.report.directory / f"{program}.log").open("a") as log:
            log.write(result.stdout + result.stderr)
        assert result.returncode == 0, result.stderr[-4000:]
        return result.stdout

    def json(self, program, *argv, **environment):
        """Run a program, and return the JSON in the last line of its output."""
        output = self.run(program, *argv, **environment)
        return json.loads(output.strip().splitlines()[-1])
