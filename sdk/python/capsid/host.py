"""Drive a Capsid daemon from the host through the `capsid` command line.

Every call runs one `capsid` process with `--json`, so the SDK depends only on
the CLI's documented output.
`context` selects a daemon as `--context` does for the CLI, and `credentials`
names a file from `capsid token create --credentials` that reaches a cluster's
network API with a token.
"""

import json
import os
from typing import Any

# `subprocess` and `shutil` are imported where they are used: sandboxes import
# this module through `capsid.app` and never run the CLI.


class CliError(Exception):
    """A `capsid` command that exited with a failure status."""

    def __init__(self, argv: list[str], status: int, stderr: str) -> None:
        message = stderr.strip().removeprefix("capsid: ") or f"exit status {status}"
        super().__init__(f"capsid {' '.join(argv)}: {message}")
        self.argv = argv
        self.status = status
        self.stderr = stderr


class Cli:
    """One `capsid` binary and the daemon it reaches."""

    def __init__(
        self,
        binary: str | None = None,
        socket: str | os.PathLike[str] | None = None,
        context: str | None = None,
        credentials: str | os.PathLike[str] | None = None,
        project: str | None = None,
    ) -> None:
        import shutil

        if credentials is not None and (socket is not None or context is not None):
            raise ValueError("credentials replace a socket or a context")
        self.binary = (
            binary or os.environ.get("CAPSID") or shutil.which("capsid") or "capsid"
        )
        self.socket = socket
        self.context = context
        self.credentials = None if credentials is None else os.path.abspath(credentials)
        self.project = project
        self._limits: dict[str, int] | None = None

    def _argv(self, argv):
        command = [self.binary, "--json"]
        if self.socket is not None:
            command += ["--socket", str(self.socket)]
        if self.context is not None:
            command += ["--context", self.context]
        if self.project is not None:
            command += ["--project", self.project]
        return command + [str(value) for value in argv]

    def _env(self):
        """The environment for a `capsid` process, or None to inherit this one."""
        if self.credentials is None:
            return None
        return {**os.environ, "CAPSID_CREDENTIALS": self.credentials}

    def output(self, *argv: object, timeout: float | None = None) -> bytes:
        """Run a command and return its standard output as bytes."""
        import subprocess

        result = subprocess.run(
            self._argv(argv),
            capture_output=True,
            timeout=timeout,
            check=False,
            env=self._env(),
        )
        if result.returncode != 0:
            raise CliError(
                [str(value) for value in argv],
                result.returncode,
                result.stderr.decode(errors="replace"),
            )
        return result.stdout

    def json(self, *argv: object, timeout: float | None = None) -> Any:
        """Run a command and parse its `--json` output."""
        return json.loads(self.output(*argv, timeout=timeout) or b"null")

    def limits(self) -> dict[str, int]:
        """The daemon's limits, such as `replicas` and `pool_members`, asked for once."""
        if self._limits is None:
            self._limits = self.json("limits")
        return self._limits

    def stream(self, *argv: object, timeout: float | None = None) -> tuple[int, str]:
        """Run a command with its standard output on this process's, and return its status.

        The application output of `capsid run` and `capsid logs --follow` arrives
        here; standard error is kept for the error message.
        """
        import subprocess

        result = subprocess.run(
            self._argv(argv),
            stdout=None,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
            env=self._env(),
        )
        return result.returncode, result.stderr.decode(errors="replace")

    def events(
        self,
        kinds: list[str] | None = None,
        after: int | None = None,
        name: str | None = None,
    ) -> list[dict[str, Any]]:
        """The project's events kept now, after `after` when given, oldest first.

        Each event's `sequence` is the `after` that resumes past it.
        """
        argv: list[object] = ["events"]
        for kind in kinds or []:
            argv += ["--kind", kind]
        if after is not None:
            argv += ["--after", after]
        if name is not None:
            argv += ["--name", name]
        return self.json(*argv)
