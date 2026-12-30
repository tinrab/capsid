"""Drive a Capsid daemon from the host through the `capsid` command line.

Most operations run one `capsid` process with `--json`, so the SDK depends only
on the CLI's documented output. Functions, objects, and events go over HTTP
instead, through one `capsid api` process that holds the connections to the
daemon, or inside a sandbox through its guest API, as the sandbox's workload.
`context` selects a daemon as `--context` does for the CLI, and `credentials`
names a file from `capsid token create --credentials` that reaches a cluster's
network API with a token.
"""

import json
import os
import threading
from typing import Any, ClassVar

from capsidpy.errors import CapsidError, Internal, TimedOut, from_body
from capsidpy.guest import API, Client, in_sandbox

# `subprocess` and `shutil` are imported where they are used: sandboxes import
# this module through `capsidpy.app` and never run the CLI.


def cli_failure(stderr: str, status: int) -> CapsidError:
    """The failure of a `capsid --json` command: the JSON line it ends stderr with."""
    lines = stderr.strip().splitlines()
    if lines:
        line = lines[-1].encode()
        if line.startswith(b"{"):
            return from_body(line)
    return Internal(stderr.strip() or f"capsid exited with status {status}")


class Cli:
    """One `capsid` binary and the daemon it reaches."""

    _default: "ClassVar[Cli | None]" = None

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
        self._api: Any = None
        self._client: Client | None = None
        self._lock = threading.Lock()

    @classmethod
    def default(cls) -> "Cli":
        """The `Cli` of everything that names none, with the active context."""
        if Cli._default is None:
            Cli._default = cls()
        return Cli._default

    def client(self) -> Client:
        """An HTTP client for the daemon's API, through one `capsid api` process.

        The process ends with this one, which holds its standard input open.
        Inside a sandbox, a `Cli` that names no daemon uses the guest API.
        """
        import subprocess

        named = (self.socket, self.context, self.credentials) != (None, None, None)
        with self._lock:
            if self._client is None and not named and in_sandbox():
                self._client = Client(prefix=API)
            if self._client is None or (
                self._api is not None and self._api.poll() is not None
            ):
                api = subprocess.Popen(
                    self._argv(["api"]),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    env=self._env(),
                    # An interrupt is for the caller, which may still cancel its calls.
                    start_new_session=True,
                )
                path = api.stdout.readline().decode().strip()
                if not path:
                    raise Internal(
                        f"capsid api exited with {api.wait()} before it served"
                    )
                self._api = api
                self._client = Client(path)
            return self._client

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

    def _run(self, argv, timeout, **streams):
        import subprocess

        try:
            return subprocess.run(
                self._argv(argv),
                timeout=timeout,
                check=False,
                env=self._env(),
                **streams,
            )
        except subprocess.TimeoutExpired as error:
            raise TimedOut(f"`capsid {argv[0]}` took over {timeout:g} s") from error

    def output(self, *argv: object, timeout: float | None = None) -> bytes:
        """Run a command and return its standard output as bytes.

        A failure raises the `CapsidError` of its category.
        """
        result = self._run(argv, timeout, capture_output=True)
        if result.returncode != 0:
            raise cli_failure(result.stderr.decode(errors="replace"), result.returncode)
        return result.stdout

    def json(self, *argv: object, timeout: float | None = None) -> Any:
        """Run a command and parse its `--json` output."""
        return json.loads(self.output(*argv, timeout=timeout) or b"null")

    def follow(self, *argv: object) -> Any:
        """Run a command and parse its `--json` output, with its standard error on this process's."""
        import subprocess
        import sys

        failure = ""
        with subprocess.Popen(
            self._argv(argv),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self._env(),
        ) as process:
            for line in process.stderr:
                text = line.decode(errors="replace")
                if text.startswith('{"failure"'):
                    failure = text
                else:
                    sys.stderr.write(text)
                    sys.stderr.flush()
            output = process.stdout.read()
        if process.returncode != 0:
            raise cli_failure(failure, process.returncode)
        return json.loads(output or b"null")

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

        result = self._run(argv, timeout, stderr=subprocess.PIPE)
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
        query: dict[str, Any] = {}
        if kinds:
            query["kinds"] = ",".join(kinds)
        if name is not None:
            query["name"] = name
        events: list[dict[str, Any]] = []
        while True:
            if after is not None:
                query["after"] = after
            page = self.client().call("GET", "/events", query)
            if not page["events"]:
                return events
            events += page["events"]
            after = page["next"]
