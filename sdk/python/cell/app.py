"""Remote Python functions over Cell runs, templates, and bundles.

    import cell

    app = cell.App("example")

    @app.function(packages=["numpy==2.3.1"], memory_mib=1024)
    def norm(values):
        import numpy
        return float(numpy.linalg.norm(values))

    if __name__ == "__main__":
        with app.run():
            print(norm.remote([3, 4]))

Each call is one Cell run: a fresh sandbox from the function's image, or from a
template that holds its packages, with the caller's code delivered as a bundle.
"""

import base64
import contextlib
import functools
import hashlib
import io
import json
import pickle
import re
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

from cell import bundle
from cell.host import Cli, CliError

PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"
DEFAULT_IMAGE = f"docker.io/library/python:{PYTHON}-slim"
CODE = "/srv/cell"
ARGUMENTS = "/srv/cell-call"
# A base64 value must fit one environment value of 4096 bytes.
MAX_INLINE_ARGUMENTS = 4000
STOP_TIMEOUT = 60


class RemoteError(Exception):
    """A remote call that failed without an exception this process can rebuild."""

    def __init__(self, kind, message, remote_traceback=""):
        super().__init__(f"{kind}: {message}" if kind else message)
        self.kind = kind
        self.remote_traceback = remote_traceback


@dataclass(frozen=True)
class Options:
    image: str = DEFAULT_IMAGE
    packages: tuple = ()
    cpus: int = 1
    memory_mib: int = 512
    writable_mib: int = 2048
    timeout: float | None = None
    retries: int = 0
    egress: str = "none"
    environment: dict = field(default_factory=dict)
    secrets: dict = field(default_factory=dict)

    @property
    def source(self):
        return self.image, self.packages


class App:
    """A set of functions whose calls run in Cell sandboxes."""

    def __init__(self, name="app", *, cli=None):
        self.name = name
        self.cli = cli or Cli()
        self.functions = {}
        self._code = None
        self._sources = {}

    def function(
        self,
        *,
        image=DEFAULT_IMAGE,
        packages=(),
        cpus=1,
        memory_mib=512,
        writable_mib=2048,
        timeout=None,
        retries=0,
        egress="none",
        env=None,
        secrets=None,
    ):
        """Declare a remote function.

        `packages` are installed with pip into a template built once per image
        and package list. `retries` reruns a failed call in a new sandbox, and
        `timeout` (seconds) stops a call that runs longer. `secrets` maps
        environment names to `cell secret` references (`UUID:REVISION`).
        """
        options = Options(
            image=image,
            packages=tuple(sorted(packages)),
            cpus=cpus,
            memory_mib=memory_mib,
            writable_mib=writable_mib,
            timeout=timeout,
            retries=retries,
            egress=egress,
            environment=dict(env or {}),
            secrets=dict(secrets or {}),
        )

        def declare(function):
            declared = Function(self, function, options)
            self.functions[function.__qualname__] = declared
            return declared

        return declare

    @contextlib.contextmanager
    def run(self):
        """Push the code, build the package templates, and allow remote calls."""
        roots = {bundle.reference(f.function)[0] for f in self.functions.values()}
        if len(roots) > 1:
            raise bundle.BundleError(
                "an app's functions must share one import root, found "
                + ", ".join(sorted(map(str, roots)))
            )
        if roots:
            self._code = self._push(lambda target: bundle.stage(roots.pop(), target))
        for declared in self.functions.values():
            options = declared.options
            if options.source not in self._sources:
                self._sources[options.source] = self._source(options)
        try:
            yield self
        finally:
            self._code = None
            self._sources = {}

    def _push(self, stage):
        with tempfile.TemporaryDirectory(prefix="cell-bundle-") as directory:
            stage(Path(directory))
            return self.cli.json("bundle", "push", directory)["id"]

    def _source(self, options):
        if not options.packages:
            return [options.image]
        key = json.dumps([options.image, PYTHON, list(options.packages)])
        name = "py-" + hashlib.sha256(key.encode()).hexdigest()[:16]
        if not any(template["name"] == name for template in self._templates()):
            self._build(name, options)
        return ["--template", name]

    def _templates(self):
        return self.cli.json("template", "ls")

    def _build(self, name, options):
        builder = f"{name}-build-{uuid.uuid4().hex[:8]}"
        install = [
            "python3",
            "-m",
            "pip",
            "install",
            "--no-cache-dir",
            "--disable-pip-version-check",
            "--root-user-action=ignore",
            *options.packages,
        ]
        try:
            self.cli.output(
                "run",
                "--name",
                builder,
                options.image,
                "--egress",
                "public",
                "--memory-mib",
                max(options.memory_mib, 1024),
                "--writable-mib",
                options.writable_mib,
                "--",
                *install,
            )
            self.cli.output("template", "create", name, "--from", builder)
        except CliError as error:
            # Another process may have built the same template meanwhile.
            if not any(t["name"] == name for t in self._templates()):
                raise RemoteError(
                    "cell.TemplateBuild",
                    f"installing {' '.join(options.packages)} into {options.image} failed: "
                    f"{error}",
                ) from error
        finally:
            with contextlib.suppress(CliError):
                self.cli.output("rm", builder)


class Function:
    """A declared function: call it locally, or with `.remote`, `.spawn`, or `.map`."""

    def __init__(self, app, function, options):
        self.app = app
        self.function = function
        self.options = options
        functools.update_wrapper(self, function)

    def __call__(self, *args, **kwargs):
        return self.function(*args, **kwargs)

    def remote(self, *args, **kwargs):
        """Run one call in a new sandbox and return its value or raise its exception."""
        for attempt in range(self.options.retries + 1):
            call = self._start(args, kwargs, attached=True)
            try:
                return call.get()
            except Exception as error:
                if attempt == self.options.retries or getattr(error, "kind", None) in (
                    "cell.VersionMismatch",
                ):
                    raise
        raise AssertionError("unreachable")

    def spawn(self, *args, **kwargs):
        """Start one call and return a `Call` handle without waiting for it."""
        return self._start(args, kwargs, attached=False)

    def map(self, inputs, *, concurrency=8):
        """Call the function once per input, `concurrency` at a time, and yield results in order."""
        with ThreadPoolExecutor(max_workers=concurrency) as calls:
            yield from calls.map(self.remote, inputs)

    def _start(self, args, kwargs, *, attached):
        app = self.app
        if app._code is None:
            raise RuntimeError("remote calls run inside `with app.run():`")
        _, reference = bundle.reference(self.function)
        name = _name(app.name, self.function.__name__)
        environment = {
            **self.options.environment,
            "CELL_FUNCTION": reference,
            "CELL_PYTHON": PYTHON,
            "PYTHONPATH": f"{CODE}/{bundle.SDK}:{CODE}",
            "PYTHONUNBUFFERED": "1",
        }
        bundles = [f"{app._code}:{CODE}"]
        arguments = pickle.dumps((args, kwargs))
        encoded = base64.b64encode(arguments).decode()
        if len(encoded) <= MAX_INLINE_ARGUMENTS:
            environment["CELL_ARGUMENTS"] = encoded
        else:

            def stage(target):
                target.chmod(0o755)
                (target / "arguments.pickle").write_bytes(arguments)

            bundles.append(f"{app._push(stage)}:{ARGUMENTS}")
            environment["CELL_ARGUMENTS_FILE"] = f"{ARGUMENTS}/arguments.pickle"

        argv = ["run", "--name", name, *app._sources[self.options.source]]
        for value in bundles:
            argv += ["--bundle", value]
        for key, value in environment.items():
            argv += ["--env", f"{key}={value}"]
        for key, value in self.options.secrets.items():
            argv += ["--secret-env", f"{key}={value}"]
        argv += [
            "--egress",
            self.options.egress,
            "--cpus",
            self.options.cpus,
            "--memory-mib",
            self.options.memory_mib,
            "--writable-mib",
            self.options.writable_mib,
            "--workdir",
            CODE,
        ]
        command = ["--", "python3", "-m", "cell.runner"]
        call = Call(app.cli, name, self.options.timeout)
        if attached:
            call._attached = argv + command
        else:
            app.cli.output(*argv[:1], "--detach", *argv[1:], *command)
        return call


class Call:
    """One started call; `.get()` waits for it and removes its sandbox."""

    def __init__(self, cli, name, timeout):
        self.cli = cli
        self.name = name
        self.timeout = timeout
        self.started = time.monotonic()
        self._attached = None
        self._outcome = None

    def get(self):
        """Wait for the call, stream its output here, and return its value."""
        if self._outcome is None:
            self._outcome = self._wait()
        kind, value = self._outcome
        if kind == "error":
            raise value
        return value

    def cancel(self):
        """Stop the call and remove its sandbox."""
        self._outcome = (
            "error",
            RemoteError("cell.Cancelled", f"{self.name} was cancelled"),
        )
        self._remove(stop=True)

    def logs(self):
        """The call's output so far."""
        return self.cli.output("logs", self.name).decode(errors="replace")

    def _wait(self):
        remaining = None
        if self.timeout is not None:
            remaining = max(0.0, self.timeout - (time.monotonic() - self.started))
        try:
            if self._attached is not None:
                status, stderr = self.cli.stream(*self._attached, timeout=remaining)
            else:
                status, stderr = self.cli.stream(
                    "logs", "--follow", self.name, timeout=remaining
                )
        except subprocess.TimeoutExpired:
            self._remove(stop=True)
            return "error", TimeoutError(
                f"{self.name} ran longer than {self.timeout} s"
            )
        try:
            return _decode(self.cli.output("result", self.name))
        except CliError as error:
            reason = stderr.strip().removeprefix("cell: ") or f"exit status {status}"
            return "error", RemoteError(
                "cell.NoResult", f"{self.name} posted no result ({reason}): {error}"
            )
        finally:
            self._remove(stop=False)

    def _remove(self, *, stop):
        with contextlib.suppress(CliError):
            if stop:
                self.cli.output("stop", self.name, timeout=STOP_TIMEOUT)
            self.cli.output("rm", self.name, timeout=STOP_TIMEOUT)


class _Unpickler(pickle.Unpickler):
    def find_class(self, module, name):
        # The runner loads the caller's script under this name.
        if module == "__cell_main__":
            module = "__main__"
        return super().find_class(module, name)


def _decode(data):
    envelope = json.loads(data)
    if envelope["ok"]:
        return "ok", _Unpickler(io.BytesIO(base64.b64decode(envelope["value"]))).load()
    remote_traceback = envelope.get("traceback", "")
    if envelope.get("exception"):
        try:
            error = _Unpickler(
                io.BytesIO(base64.b64decode(envelope["exception"]))
            ).load()
        except Exception:  # noqa: BLE001 - fall back to the text the runner sent
            pass
        else:
            if remote_traceback and hasattr(error, "add_note"):
                error.add_note("remote traceback:\n" + remote_traceback)
            return "error", error
    return "error", RemoteError(envelope["type"], envelope["message"], remote_traceback)


def _name(app, function):
    stem = re.sub(r"[^a-z0-9-]+", "-", f"{app}-{function}".lower()).strip("-")[:40]
    return f"{stem or 'call'}-{uuid.uuid4().hex[:12]}"
