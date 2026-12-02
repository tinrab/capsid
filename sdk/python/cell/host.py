"""Drive a Cell daemon from the host through the `cell` command line.

Every call runs one `cell` process with `--json`, so the SDK depends only on
the CLI's documented output, and `--context` selects a remote daemon over SSH
as it does for the CLI.
"""

import json
import os

# `subprocess` and `shutil` are imported where they are used: sandboxes import
# this module through `cell.app` and never run the CLI.


class CliError(Exception):
    """A `cell` command that exited with a failure status."""

    def __init__(self, argv, status, stderr):
        message = stderr.strip().removeprefix("cell: ") or f"exit status {status}"
        super().__init__(f"cell {' '.join(argv)}: {message}")
        self.argv = argv
        self.status = status
        self.stderr = stderr


class Cli:
    """One `cell` binary and the daemon it reaches."""

    def __init__(self, binary=None, socket=None, context=None):
        import shutil

        self.binary = binary or os.environ.get("CELL") or shutil.which("cell") or "cell"
        self.socket = socket
        self.context = context

    def _argv(self, argv):
        command = [self.binary, "--json"]
        if self.socket is not None:
            command += ["--socket", str(self.socket)]
        if self.context is not None:
            command += ["--context", self.context]
        return command + [str(value) for value in argv]

    def output(self, *argv, timeout=None):
        """Run a command and return its standard output as bytes."""
        import subprocess

        result = subprocess.run(
            self._argv(argv), capture_output=True, timeout=timeout, check=False
        )
        if result.returncode != 0:
            raise CliError(
                [str(value) for value in argv],
                result.returncode,
                result.stderr.decode(errors="replace"),
            )
        return result.stdout

    def json(self, *argv, timeout=None):
        """Run a command and parse its `--json` output."""
        return json.loads(self.output(*argv, timeout=timeout) or b"null")

    def stream(self, *argv, timeout=None):
        """Run a command with its standard output on this process's, and return its status.

        The application output of `cell run` and `cell logs --follow` arrives
        here; standard error is kept for the error message.
        """
        import subprocess

        result = subprocess.run(
            self._argv(argv),
            stdout=None,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
        )
        return result.returncode, result.stderr.decode(errors="replace")
