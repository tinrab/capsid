"""Long-lived sandboxes driven from the host: commands, files, and forks.

A `Sandbox` is one Capsid instance whose main process only waits, so commands
run in it one after another, or side by side, and share its files. Every
operation runs the `capsid` command line, as `capsidpy.App` does.
"""

import base64
import contextlib
import json
import os
import posixpath
import signal
import sys
import time
import uuid
from collections.abc import Iterable, Mapping
from typing import Any, Literal, Self

from capsidpy.constants import MAX_FILE_PIECE_BYTES
from capsidpy.dataset import Dataset
from capsidpy.errors import CapsidError, Internal, NotFound, TimedOut
from capsidpy.forward import Forward
from capsidpy.guest import _milliseconds, _segment
from capsidpy.host import Cli, cli_failure
from capsidpy.image import Image, build

# The main process waits until it is stopped, with any image's /bin/sh.
IDLE = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done"

START_TIMEOUT = 300

STOP_TIMEOUT = 60

CHECKPOINT_TIMEOUT = 300

# The CLI waits for the sandbox's layer.
COMMIT_TIMEOUT = 2400

EXPORT_TIMEOUT = 660

# Match the CLI's waits for forks and moves, plus the time the command takes to start.
FORK_TIMEOUT = 660

MOVE_TIMEOUT = 660

POLL_INTERVAL = 0.2


class Files:
    """The files of a running sandbox, one operation at a time.

    Relative paths start at the sandbox's `workdir`. Every operation is safe to
    send again: a write lands the same bytes at the same place, and `parents`
    and `missing_ok` accept a directory that is there or a path that is gone.
    A failure raises the `CapsidError` of its category, such as `NotFound`.
    """

    def __init__(self, sandbox: "Sandbox") -> None:
        self.sandbox = sandbox

    def _call(self, operation: dict[str, Any]) -> Any:
        path = f"/instances/{_segment(self.sandbox.name)}/fs"
        client = self.sandbox.cli.client()
        return client.call("POST", path, body={"operation": operation})

    def stat(self, path: str, follow: bool = False) -> dict[str, Any]:
        """The entry at `path`: `name`, `kind`, `size`, `mode`, `uid`, `gid`,
        `modified_at`, and a symlink's `target`. A symlink there is described
        itself unless `follow`."""
        operation = {"op": "stat", "path": self.sandbox._path(path), "follow": follow}
        return self._call(operation)["entry"]

    def chmod(self, path: str, mode: int) -> None:
        """Set the file's permission bits, such as `0o640`, following a symlink."""
        self._call({"op": "set", "path": self.sandbox._path(path), "mode": mode})

    def list(self, path: str = ".") -> list[dict[str, Any]]:
        """The entries of a directory in name order, as `stat` describes them."""
        entries: list[dict[str, Any]] = []
        operation = {"op": "list", "path": self.sandbox._path(path)}
        while True:
            reply = self._call(operation)
            entries += reply["entries"]
            if reply.get("next") is None:
                return entries
            operation["after"] = reply["next"]

    def read(self, path: str, offset: int = 0, length: int | None = None) -> bytes:
        """The file's bytes from `offset`, all of them or at most `length`."""
        path = self.sandbox._path(path)
        data = b""
        while length is None or len(data) < length:
            wanted = MAX_FILE_PIECE_BYTES if length is None else length - len(data)
            reply = self._call(
                {
                    "op": "read",
                    "path": path,
                    "offset": offset + len(data),
                    "length": min(wanted, MAX_FILE_PIECE_BYTES),
                }
            )
            part = base64.b64decode(reply["data"])
            data += part
            if reply["end"] or not part:
                break
        return data

    def write(
        self,
        path: str,
        data: bytes | str,
        append: bool = False,
        mode: int | None = None,
    ) -> None:
        """Write bytes or text to the file, replacing what it held unless
        `append`, or making it with the permission bits `mode`."""
        path = self.sandbox._path(path)
        data = data.encode() if isinstance(data, str) else bytes(data)
        offset = 0
        if append:
            try:
                offset = self.stat(path, follow=True)["size"]
            except NotFound:
                pass
        start = 0
        while True:
            part = data[start : start + MAX_FILE_PIECE_BYTES]
            self._call(
                {
                    "op": "write",
                    "path": path,
                    "offset": offset + start,
                    "data": base64.b64encode(part).decode(),
                    "create": True,
                    "truncate": start == 0 and not append,
                    "mode": mode,
                }
            )
            start += len(part)
            if start >= len(data):
                return

    def mkdir(self, path: str, parents: bool = False) -> None:
        """Make a directory; with `parents`, its missing parents too."""
        self._call(
            {"op": "mkdir", "path": self.sandbox._path(path), "parents": parents}
        )

    def remove(
        self, path: str, recursive: bool = False, missing_ok: bool = False
    ) -> None:
        """Remove a file, a symlink, or an empty directory; with `recursive`,
        a directory and everything in it."""
        self._call(
            {
                "op": "remove",
                "path": self.sandbox._path(path),
                "recursive": recursive,
                "missing_ok": missing_ok,
            }
        )

    def rename(self, source: str, target: str) -> None:
        """Rename a file or directory, replacing a file at `target`."""
        self._call(
            {
                "op": "rename",
                "from": self.sandbox._path(source),
                "to": self.sandbox._path(target),
            }
        )


class SandboxError(Internal):
    """A sandbox that did not start, or that no longer runs."""


class ExecError(Internal):
    """A command that exited with a failure status when `check=True`."""

    def __init__(self, process: "Process") -> None:
        super().__init__(
            f"{' '.join(process.argv)} exited with {process.returncode}: "
            f"{process.stderr.decode(errors='replace')[-2000:]}"
        )
        self.process = process


class Process:
    """A command in a sandbox: finished when `exec` returns, running after `spawn`."""

    def __init__(self, sandbox: "Sandbox", argv: Iterable[str], request: str) -> None:
        self.sandbox = sandbox
        self.argv = list(argv)
        self.request = request
        self.stdout = b""
        self.stderr = b""
        self.returncode: int | None = None
        self.signal: int | None = None
        self.timed_out = False
        self.gaps = 0

    @property
    def text(self) -> str:
        """Standard output as text."""
        return self.stdout.decode(errors="replace")

    def wait(self, stream: bool = False) -> int | None:
        """Wait for a spawned command, collect its output, and return its status.

        Raises `TimedOut` if the command's own `timeout` ended it.
        """
        if self.returncode is None:
            self.sandbox._run_exec(self, self._attached(), None, stream)
        return self.returncode

    def kill(self, number: int = signal.SIGTERM) -> int | None:
        """Send the command a signal and wait for it to exit."""
        if self.returncode is None:
            arguments = [*self._attached(), "--signal", int(number)]
            self.sandbox._run_exec(self, arguments, None, False)
        return self.returncode

    def _attached(self):
        return [self.sandbox.name, "--attach", self.request]

    def _record(self, event, stream):
        kind = event["kind"]
        if kind in ("stdout", "stderr"):
            data = base64.b64decode(event["data"])
            if kind == "stdout":
                self.stdout += data
            else:
                self.stderr += data
            if stream:
                _echo(sys.stdout if kind == "stdout" else sys.stderr, data)
        elif kind == "gap":
            self.gaps += 1
        elif kind == "exit":
            outcome = event["outcome"]
            if outcome["kind"] == "code":
                self.returncode = outcome["value"]
            else:
                self.signal = outcome["value"]
                self.returncode = 128 + outcome["value"]
            self.timed_out = event.get("timed_out", False)
            return True
        return False


def _fork_names(source: "Sandbox", n: int, names: Iterable[str] | None) -> list[str]:
    names = list(names or [f"{source.name}-{uuid.uuid4().hex[:8]}" for _ in range(n)])
    if len(names) != n:
        raise ValueError("pass one name per fork")
    return names


def _placement(node: str | None, spread: bool, network: str | None) -> list[str]:
    placement = []
    if node is not None:
        placement = ["--node", node]
    elif spread:
        placement = ["--anywhere"]
    if network is not None:
        placement += ["--network", network]
    return placement


class Checkpoint:
    """A captured sandbox that new sandboxes can start from."""

    def __init__(self, cli: Cli, id: str, source: "Sandbox") -> None:
        self.cli = cli
        self.id = id
        self.source = source

    def __repr__(self) -> str:
        return f"Checkpoint({self.id!r})"

    def fork(
        self,
        n: int = 1,
        *,
        names: Iterable[str] | None = None,
        node: str | None = None,
        spread: bool = False,
        network: str | None = None,
        gradually: bool = False,
    ) -> list["Sandbox"]:
        """Start `n` new sandboxes from this checkpoint and return them running.

        Every fork starts, or none is left. They start beside the checkpoint,
        where they share its memory, unless `spread=True` places them on any
        worker that can restore it or `node` names one worker. A fork of a
        sandbox on a private network calls its services there but provides
        none, unless `network` names another network for it to join in the
        source's place.

        With `gradually=True`, the forks that have room start at once and the
        others as sandboxes stop or sleep, for as long as that takes; when one
        fails, the others stay. Some may sleep again by the time this returns.
        """
        return self.source._start_forks(
            ["checkpoint", "fork", self.id],
            _fork_names(self.source, n, names),
            _placement(node, spread, network),
            gradually,
        )

    def export(self) -> None:
        """Copy the checkpoint to the controllers, so it outlives its worker."""
        self.cli.json("checkpoint", "export", self.id, timeout=EXPORT_TIMEOUT)

    def restore(self) -> None:
        """Roll the source sandbox back to this checkpoint and run it from there."""
        self.cli.json("restore", self.id, timeout=CHECKPOINT_TIMEOUT)
        self.source._wait_running()

    def remove(self) -> None:
        """Delete the checkpoint's files; sandboxes started from it keep running."""
        self.cli.json("checkpoint", "rm", self.id, timeout=CHECKPOINT_TIMEOUT)


class Link:
    """A link to a sandbox's screen or DevTools, from `Sandbox.link`.

    `url` lets whoever has it in until `expires_at`, in seconds since the epoch.
    """

    def __init__(
        self, sandbox: "Sandbox", id: str, url: str, expires_at: float
    ) -> None:
        self.sandbox = sandbox
        self.id = id
        self.url = url
        self.expires_at = expires_at

    def __repr__(self) -> str:
        return f"Link({self.id!r})"

    def remove(self) -> None:
        """End the link and the connections it opened, if its time isn't up yet."""
        path = f"/instances/{_segment(self.sandbox.name)}/links/{self.id}/remove"
        with contextlib.suppress(NotFound):
            self.sandbox.cli.client().call("POST", path)


def _give_up(cli, name, request, error):
    """Cancel a run that found no place, and say what it waited for."""
    reason = str(error)
    for waiting in cli.json("pending"):
        if waiting["request_id"] == request:
            reason = waiting["blocked"]["reason"]
            cli.output("cancel", request)
    return f"{name} didn't start: {reason}"


def _egress_flags(egress, allow_hosts, secret_hosts):
    """What a sandbox may reach, as flags."""
    flags = [] if egress is None else ["--egress", egress]
    for host in allow_hosts:
        flags += ["--allow-host", host]
    for secret in secret_hosts:
        flags += ["--secret-host", secret]
    return flags


class Sandbox:
    """One long-lived sandbox; use `Sandbox.create` or `Sandbox.attach`."""

    def __init__(self, cli: Cli, name: str, workdir: str | None = None) -> None:
        self.cli = cli
        self.name = name
        self.workdir = workdir
        self.fs = Files(self)

    @classmethod
    def create(
        cls,
        image: str | Image,
        *,
        name: str | None = None,
        cpus: int = 1,
        memory_mib: int = 512,
        memory_reserve_mib: int | None = None,
        writable_mib: int = 1024,
        gpu: str | None = None,
        datasets: "Mapping[str, str | Dataset] | None" = None,
        volumes: Mapping[str, str] | None = None,
        runtime: str | None = None,
        egress: str | None = None,
        allow_hosts: Iterable[str] = (),
        secret_hosts: Iterable[str] = (),
        env: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
        secret_files: Mapping[str, str] | None = None,
        workdir: str | None = None,
        node: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        lifetime: float | None = None,
        sleep_after: float | None = None,
        standby: str = "none",
        standby_every: float | None = None,
        page_cache: str = "auto",
        track_changes: bool = False,
        screen: bool = False,
        containers: bool = False,
        network: str | None = None,
        provide: Iterable[str] = (),
        allow: Iterable[str] = (),
        cli: Cli | None = None,
    ) -> Self:
        """Start a sandbox from an image, which an `Image` builds first, and wait until it runs.

        `secrets` maps environment names, and `secret_files` file names under
        /run/capsid/secrets, to secrets of the project by name (`NAME`, or
        `NAME@REVISION` to keep one revision). `lifetime` (seconds) stops the
        sandbox even if this process dies. After `sleep_after` (seconds) idle
        it sleeps until its next use. With `standby="asleep"` a second worker
        keeps a copy of it meanwhile, and with `"always"` also while it runs,
        saved every `standby_every` (seconds): if its worker is gone, it
        resumes from there. `page_cache` (`"auto"`, `"drop"`, or `"keep"`) says
        what its checkpoints do with the files that the guest has cached, and
        with `track_changes` a checkpoint that it runs on from pauses it for less
        time. On a worker that promises its memory more than once, it has
        `memory_reserve_mib` for sure, and the rest while there is some; it may
        sleep to make room for others. With `screen`, its image has a VNC server
        on port 5900, which a route with screens shows. With `containers`, it can
        run containers of its own, as BuildKit and Podman do. It runs on a worker that
        has every label of `labels`, or on `node`. `tags` are your own, by which
        `Sandbox.find` finds it. `gpu` takes kinds and a
        number, as in `"a100-40gb,a100-80gb:2"`. The `runtime` is Firecracker,
        or gVisor with a GPU or if no worker has KVM.
        `datasets` maps directories to datasets, and `volumes` maps directories
        to the project's volumes by name. On the private `network`, it provides
        the `provide` services and calls the `allow` ones, each as
        `SERVICE:PORT`.

        Outside, it reaches nothing, everything with `egress="public"`, or only
        `allow_hosts`, each as `HOST[:PORT]` or with `*.` in front for the hosts
        below it. `secret_hosts`, each as `[ENV=]SECRET@HOST[:PORT][:FORM]`, are
        hosts at which Capsid adds a secret of the project to each request, so
        that programs in the sandbox use it but can't read it. They go with
        `allow_hosts`, with `egress="public"`, or alone.
        """
        cli = cli or Cli.default()
        name = name or f"sandbox-{uuid.uuid4().hex[:12]}"
        request = str(uuid.uuid4())
        if isinstance(image, Image):
            image = build(image, runtime, cli)
        command: list[object] = ["run", "-d", "--name", name]
        command += ["--request-id", request]
        command += ["--entrypoint", "/bin/sh", "--pull", "missing", "--cpus", cpus]
        command += ["--memory-mib", memory_mib, "--writable-mib", writable_mib]
        if memory_reserve_mib is not None:
            command += ["--memory-reserve-mib", memory_reserve_mib]
        command += _egress_flags(egress, allow_hosts, secret_hosts)
        if runtime is not None:
            command += ["--runtime", runtime]
        if gpu is not None:
            command += ["--gpu", gpu]
        for target, dataset in (datasets or {}).items():
            command += ["--dataset", f"{dataset}={target}"]
        for target, volume in (volumes or {}).items():
            command += ["--mount", f"volume={volume},target={target}"]
        for key, value in (env or {}).items():
            command += ["--env", f"{key}={value}"]
        for key, value in (secrets or {}).items():
            command += ["--secret-env", f"{key}={value}"]
        for key, value in (secret_files or {}).items():
            command += ["--secret-file", f"{key}={value}"]
        if workdir is not None:
            command += ["--workdir", workdir]
        if node is not None:
            command += ["--node", node]
        for key, value in (labels or {}).items():
            command += ["--label", f"{key}={value}"]
        for key, value in (tags or {}).items():
            command += ["--tag", f"{key}={value}"]
        if lifetime is not None:
            command += ["--lifetime", f"{_milliseconds(lifetime)}ms"]
        if screen:
            command.append("--screen")
        if containers:
            command.append("--containers")
        if sleep_after is not None:
            command += ["--sleep-after", f"{_milliseconds(sleep_after)}ms"]
        if standby != "none":
            command += ["--standby", standby]
        if standby_every is not None:
            command += ["--standby-every", f"{_milliseconds(standby_every)}ms"]
        if page_cache != "auto":
            command += ["--page-cache", page_cache]
        if track_changes:
            command.append("--track-changes")
        if network is not None:
            command += ["--network", network]
        command += [flag for port in provide for flag in ("--private-service", port)]
        command += [flag for port in allow for flag in ("--allow-service", port)]
        command += [image, "--", "-c", IDLE]
        try:
            cli.output(*command)
        except TimedOut as error:
            raise SandboxError(_give_up(cli, name, request, error)) from error
        sandbox = cls(cli, name, workdir)
        sandbox._wait_running()
        return sandbox

    @classmethod
    def attach(
        cls, name: str, *, workdir: str | None = None, cli: Cli | None = None
    ) -> Self:
        """Reopen a running sandbox by name, from this or another process."""
        sandbox = cls(cli or Cli.default(), name, workdir)
        sandbox._wait_running(timeout=0)
        return sandbox

    @classmethod
    def find(
        cls, *, tags: Mapping[str, str] | None = None, cli: Cli | None = None
    ) -> list[dict[str, Any]]:
        """The records of the project's instances, or of those with all of `tags`."""
        flags = [
            flag
            for key, value in (tags or {}).items()
            for flag in ("--tag", f"{key}={value}")
        ]
        return (cli or Cli.default()).json("ps", *flags)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.remove()

    def __repr__(self) -> str:
        return f"Sandbox({self.name!r})"

    def inspect(self) -> dict[str, Any]:
        """The instance record: `id`, `attempt`, `worker`, `observed`, and the spec."""
        return self.cli.json("inspect", self.name)

    def update(
        self,
        *,
        lifetime: "float | Literal['never'] | None" = None,
        sleep_after: "float | Literal['never'] | None" = None,
        tags: Mapping[str, str | None] | None = None,
        egress: str | None = None,
        allow_hosts: Iterable[str] = (),
        secret_hosts: Iterable[str] = (),
        deny_hosts: Iterable[str] = (),
    ) -> None:
        """Change the sandbox, and return once it runs with the change.

        `lifetime` (seconds) counts from now, and `sleep_after` (seconds) is how
        long it idles before it sleeps; both also take `"never"`. A tag of `None`
        goes away. `allow_hosts` and `secret_hosts` add to what the sandbox
        reaches, `deny_hosts` takes hosts away with the secrets there, and
        `egress` replaces everything: `"closed"` or `"public"`. A sandbox that
        started with `egress="none"` has no network card, so its egress stays.
        """
        command = ["set", self.name]
        for flag, value in (("--lifetime", lifetime), ("--sleep-after", sleep_after)):
            if value is not None:
                text = value if value == "never" else f"{_milliseconds(value)}ms"
                command += [flag, text]
        for key, value in (tags or {}).items():
            command += ["--tag", f"{key}-" if value is None else f"{key}={value}"]
        command += _egress_flags(egress, allow_hosts, secret_hosts)
        for host in deny_hosts:
            command += ["--deny-host", host]
        self.cli.output(*command)

    def exec(
        self,
        *argv: str,
        env: Mapping[str, str] | None = None,
        workdir: str | None = None,
        user: str | None = None,
        input: bytes | str | None = None,
        timeout: float | None = None,
        stream: bool = False,
        check: bool = False,
    ) -> Process:
        """Run a command to completion and return its `Process`.

        `input` (bytes or str) is the command's standard input; `stream=True`
        writes its output here as it arrives; `check=True` raises `ExecError` on
        a failure status. After `timeout` seconds the sandbox sends the command
        SIGTERM, and SIGKILL 10 seconds later, and the call raises `TimedOut`.
        """
        if not argv:
            raise ValueError("exec needs a command")
        if isinstance(input, str):
            input = input.encode()
        process = Process(self, argv, str(uuid.uuid4()))
        flags = self._flags(env, workdir, user, timeout)
        flags += ["--request-id", process.request]
        if input is not None:
            flags.append("-i")
        self._run_exec(process, [*flags, "--", *argv], input, stream)
        if check and process.returncode != 0:
            raise ExecError(process)
        return process

    def spawn(
        self,
        *argv: str,
        env: Mapping[str, str] | None = None,
        workdir: str | None = None,
        user: str | None = None,
        timeout: float | None = None,
    ) -> Process:
        """Start a command in the background and return its `Process` at once.

        The sandbox ends the command after `timeout` seconds, even if this
        process is gone.
        """
        if not argv:
            raise ValueError("spawn needs a command")
        process = Process(self, argv, str(uuid.uuid4()))
        flags = self._flags(env, workdir, user, timeout)
        self.cli.json(
            "exec", "-d", "--request-id", process.request, *flags, "--", *argv
        )
        return process

    def forward(self, port: int) -> Forward:
        """An address of this machine that leads to a port in the sandbox.

        The program has to listen on the sandbox's loopback address. Close the
        `Forward`, or use it in a `with` block.
        """
        return Forward(self.cli.client(), self.name, port)

    def link(
        self,
        kind: Literal["view", "control", "devtools"],
        *,
        ttl: float = 3600,
        embed: Iterable[str] = (),
    ) -> Link:
        """A `Link`, whose `url` opens the sandbox's screen to whoever has it.

        It works for `ttl` seconds, up to 12 hours, or until its `remove()`. The
        holder of a `view` link only watches, and that of a `control` link uses
        the mouse and the keyboard too. A `devtools` link is the address of a
        browser for Playwright's `connect_over_cdp`. Pages of the origins in
        `embed` may show the screen in a frame. The project needs a route to its
        screens.
        """
        path = f"/instances/{_segment(self.name)}/links"
        body = {"kind": kind, "ttl_ms": _milliseconds(ttl), "embed": list(embed)}
        made = self.cli.client().call("POST", path, body=body)
        return Link(self, made["id"], made["url"], made["expires_at"] / 1000)

    def upload(self, local: str | os.PathLike[str], remote: str) -> None:
        """Copy a local file or directory into the sandbox."""
        self.cli.output("cp", local, f"{self.name}:{self._path(remote)}")

    def download(self, remote: str, local: str | os.PathLike[str]) -> None:
        """Copy a file or directory out of the sandbox to a local path that does not exist yet."""
        self.cli.output("cp", f"{self.name}:{self._path(remote)}", local)

    def commit(self, name: str) -> str:
        """Save the sandbox's file changes as a version of the image `name`, and return it,
        such as `tools@3`.

        The sandbox pauses while its changes are read, then resumes. The
        image runs the sandbox's command and keeps its base image's
        environment.
        """
        made = self.cli.json("commit", self.name, name, timeout=COMMIT_TIMEOUT)
        return f"{made['name']}@{made['number']}"

    def checkpoint(
        self,
        name: str | None = None,
        *,
        keep_running: bool = True,
        page_cache: str | None = None,
    ) -> Checkpoint:
        """Capture the running sandbox's memory, processes, and files as a `Checkpoint`.

        The sandbox pauses for the capture and resumes; with
        `keep_running=False` the capture stops it. `page_cache` is for this
        checkpoint what it is for all in `create`.
        """
        options = [] if name is None else ["--name", name]
        if keep_running:
            options.append("--keep-running")
        if page_cache is not None:
            options += ["--page-cache", page_cache]
        return self._checkpoint(*options)

    def _checkpoint(self, *options: str) -> Checkpoint:
        record = self.cli.json(
            "checkpoint", "create", self.name, *options, timeout=CHECKPOINT_TIMEOUT
        )
        return Checkpoint(self.cli, record["id"], self)

    def fork(
        self,
        n: int = 1,
        *,
        names: Iterable[str] | None = None,
        node: str | None = None,
        spread: bool = False,
        network: str | None = None,
        gradually: bool = False,
    ) -> list["Sandbox"]:
        """Start `n` new sandboxes from this one's current state, and keep this one running.

        Each fork has the processes, memory, and files this sandbox had, and
        its own name and identity; connections do not carry over. The options
        are those of `Checkpoint.fork`.
        """
        names = _fork_names(self, n, names)
        placement = _placement(node, spread, network)
        if not gradually:
            return self._start_forks(["fork", self.name], names, placement, False)
        # Forks on other workers read the sealed files.
        beside = node is None and not spread
        checkpoint = self._checkpoint(
            "--keep-running", *(["--no-wait-sealed"] if beside else [])
        )
        try:
            return self._start_forks(
                ["checkpoint", "fork", checkpoint.id], names, placement, True
            )
        finally:
            checkpoint.remove()

    def _start_forks(
        self,
        command: list[str],
        names: list[str],
        placement: list[str],
        gradually: bool,
    ) -> list["Sandbox"]:
        self.cli.json(
            *command,
            *(flag for name in names for flag in ("--name", name)),
            *placement,
            *(["--gradually"] if gradually else []),
            timeout=None if gradually else FORK_TIMEOUT,
        )
        forks = [type(self)(self.cli, name, self.workdir) for name in names]
        if not gradually:
            for fork in forks:
                fork._wait_running()
        return forks

    def move(self, node: str | None = None) -> None:
        """Move this sandbox to another cluster worker, or to `node`.

        It keeps its identity, processes, memory, files, and volumes, and
        pauses while they travel; open connections are lost. One that sleeps
        moves asleep.
        """
        command = ["move", self.name]
        if node is not None:
            command += ["--node", node]
        self.cli.output(*command, timeout=MOVE_TIMEOUT)

    def stop(self) -> None:
        """Stop the sandbox; its files stay until `remove`."""
        try:
            self.cli.output("stop", self.name, timeout=STOP_TIMEOUT)
        except CapsidError:
            ended = ("stopped", "failed", "interrupted", "removed")
            if self._observed() not in ended:
                raise

    def remove(self) -> None:
        """Stop the sandbox and remove it with its files."""
        try:
            self.cli.output("rm", "--force", self.name, timeout=STOP_TIMEOUT)
        except CapsidError:
            if self._observed() is not None:
                raise

    def _flags(self, env, workdir, user, timeout):
        flags = [self.name]
        workdir = workdir or self.workdir
        if workdir is not None:
            flags += ["--workdir", workdir]
        if user is not None:
            flags += ["--user", user]
        if timeout is not None:
            flags += ["--timeout", f"{max(1, round(timeout * 1000))}ms"]
        for key, value in (env or {}).items():
            flags += ["--env", f"{key}={value}"]
        return flags

    def _path(self, path):
        return posixpath.normpath(posixpath.join(self.workdir or "/", path))

    def _observed(self):
        try:
            return self.inspect()["observed"]["kind"]
        except NotFound:
            return None

    def _wait_running(self, timeout=START_TIMEOUT):
        deadline = time.monotonic() + timeout
        while True:
            instance = self.inspect()
            observed = instance["observed"]
            if observed["kind"] == "running":
                return instance
            if observed["kind"] in (
                "stopped",
                "failed",
                "interrupted",
                "unknown",
                "removed",
            ):
                raise SandboxError(
                    f"sandbox {self.name} is {observed['kind']}: {json.dumps(observed)}"
                )
            if time.monotonic() >= deadline:
                raise SandboxError(
                    f"sandbox {self.name} did not start: {json.dumps(observed)}"
                )
            time.sleep(POLL_INTERVAL)

    def _run_exec(self, process, arguments, input, stream):
        import subprocess

        # An attached command sends its output from the start again.
        process.stdout = process.stderr = b""
        process.gaps = 0
        child = subprocess.Popen(
            self.cli._argv(["exec", *arguments]),
            stdin=subprocess.PIPE if input is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.cli._env(),
        )
        if input is not None:
            import threading

            def feed():
                try:
                    child.stdin.write(input)
                finally:
                    child.stdin.close()

            threading.Thread(target=feed, daemon=True).start()
        exited = False
        for line in child.stdout:
            try:
                event = json.loads(line)
            except ValueError:
                continue
            exited = process._record(event, stream) or exited
        stderr = child.stderr.read().decode(errors="replace")
        status = child.wait()
        if process.timed_out:
            raise TimedOut(f"{' '.join(process.argv)} ran longer than its timeout")
        if not exited:
            raise cli_failure(stderr, status)
        return process


def _echo(target, data):
    if hasattr(target, "buffer"):
        target.buffer.write(data)
    else:
        target.write(data.decode(errors="replace"))
    target.flush()
