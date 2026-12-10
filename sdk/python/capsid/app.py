"""Python functions that run in Capsid sandboxes.

    import capsid

    app = capsid.App("example")

    @app.function(packages=["numpy==2.3.1"], memory_mib=1024)
    def norm(values):
        import numpy
        return float(numpy.linalg.norm(values))

    if __name__ == "__main__":
        with app.run():
            print(norm.remote([3, 4]))

`app.run()` deploys the app's functions for as long as the block runs, and
`app.deploy()` deploys them to stay, so that other programs call them through
`capsid.Function.lookup("example", "norm")`. The cluster starts sandboxes as
calls come, and each call gets a fresh one unless the function has `reuse=True`.
"""

import contextlib
import os
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import TYPE_CHECKING, Any

from capsid.call import in_sandbox, request
from capsid.endpoint import Endpoint
from capsid.function import Function
from capsid.options import (
    BUILD_TIMEOUT,
    CODE,
    DEFAULT_IMAGE,
    LEASE_SECONDS,
    PIP_INSTALL,
    PYTHON,
    RENEW_SECONDS,
    RUNNER,
    Options,
    Running,
    _deployed_name,
    _package_image_name,
    _published_url,
)
from capsid.remote import RemoteError

if TYPE_CHECKING:
    from capsid.host import Cli


class App:
    """A set of functions and web endpoints that share their code."""

    def __init__(
        self,
        name: str = "app",
        *,
        image: str = DEFAULT_IMAGE,
        packages: Iterable[str] = (),
        labels: Mapping[str, str] | None = None,
        calls: Iterable[Function] = (),
        cli: "Cli | None" = None,
    ) -> None:
        """Its sandboxes run only on workers that carry `labels`.

        They may call every function of the app, and of other apps those in `calls`.
        """
        self.name = name
        self.image = image
        self.packages = tuple(packages)
        self.labels = dict(labels or {})
        self.calls = tuple(calls)
        self.functions: dict[str, Function] = {}
        self.endpoints: dict[str, Endpoint] = {}
        self._cli = cli
        self._code: str | None = None
        self._ready = False
        # What the names of a temporary app end in.
        self._run: str | None = None
        # The committed image that holds each source's packages.
        self._images: dict[tuple[str, tuple[str, ...]], str] = {}

    @property
    def cli(self) -> "Cli":
        if self._cli is None:
            from capsid.host import Cli

            self._cli = Cli.default()
        return self._cli

    def function(
        self,
        *,
        image: str | None = None,
        packages: Iterable[str] = (),
        cpus: int = 1,
        memory_mib: int = 512,
        writable_mib: int = 2048,
        egress: str = "none",
        env: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
        timeout: float = 300,
        retries: int = 0,
        reuse: bool = False,
        calls_per_sandbox: int = 1,
        warm: int = 0,
        max_sandboxes: int = 32,
        keep: float | None = None,
        schedule: str | None = None,
        timezone: str | None = None,
        concurrency: str = "skip",
    ) -> Callable[[Callable[..., Any]], Function]:
        """Declare a remote function.

        `image` replaces the app's image, and `packages` add to the app's.
        Packages are installed with pip into an image committed once per
        image, Python version, and package list. `secrets` maps environment
        names to secrets of the project, by name (`NAME`, or `NAME@REVISION` to
        keep one revision).

        An attempt at a call takes at most `timeout` seconds, and a call that
        failed runs again up to `retries` times. A lost worker costs no retry.

        At most `max_sandboxes` run at the same time, and `warm` of them wait
        for calls that have yet to come. With `reuse`, a sandbox takes another
        call after its first, and `calls_per_sandbox` at the same time, each in
        its own thread.

        `keep` is how many seconds the result of `spawn` stays: a day, or up to 7.

        `schedule` is a cron pattern, with an optional leading seconds field;
        once `app.deploy()` deployed the function, the cluster calls it with no
        arguments at each slot in `timezone` (UTC by default). `concurrency`
        says what a slot does while the last scheduled call is still going:
        `skip` it, `queue` one call after it, or `replace` it.
        """
        if concurrency not in ("skip", "queue", "replace"):
            raise ValueError("concurrency takes 'skip', 'queue', or 'replace'")
        if schedule is None and (timezone or concurrency != "skip"):
            raise ValueError("timezone and concurrency apply only with a schedule")
        options = self._options(
            image, packages, cpus, memory_mib, writable_mib, egress, env, secrets
        )
        running = Running(
            timeout, retries, reuse, calls_per_sandbox, warm, max_sandboxes
        )
        scheduled = None
        if schedule is not None:
            scheduled = {"cron": schedule, "concurrency": concurrency}
            if timezone:
                scheduled["timezone"] = timezone

        def declare(function):
            declared = Function(self, function, options, running, scheduled, keep)
            self.functions[function.__qualname__] = declared
            return declared

        return declare

    def web(
        self,
        *,
        port: int = 8000,
        path: str = "/",
        replicas: int = 1,
        host_port: int | None = None,
        image: str | None = None,
        packages: Iterable[str] = (),
        cpus: int = 1,
        memory_mib: int = 512,
        writable_mib: int = 1024,
        egress: str = "none",
        env: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
    ) -> Callable[[Callable[..., Any]], Endpoint]:
        """Declare a web endpoint: a function that serves HTTP on `port` and does not return.

        `app.run()` deploys it as a service of `replicas` sandboxes behind one
        host port, ready once `path` answers, and removes it on exit;
        `app.deploy()` keeps it. `host_port` defaults to a free port on this
        host, so pass one when the daemon runs elsewhere. The endpoint calls
        the app's functions as any other program does.
        """
        if replicas < 1:
            raise ValueError("replicas takes 1 or more")
        options = self._options(
            image, packages, cpus, memory_mib, writable_mib, egress, env, secrets
        )

        def declare(function):
            endpoint = Endpoint(
                self, function, options, port, path, replicas, host_port
            )
            self.endpoints[function.__qualname__] = endpoint
            return endpoint

        return declare

    def deploy(self) -> dict[str, str]:
        """Push the code, and deploy the functions and web endpoints to stay.

        Calls that are on their way finish with the code they were sent to.
        Returns the endpoint URLs by function name.
        """
        self._prepare()
        for function in self.functions.values():
            self._deploy(function)
        self._ready = True
        for endpoint in self.endpoints.values():
            endpoint._deploy()
        return {name: endpoint.url for name, endpoint in self.endpoints.items()}

    @classmethod
    def lookup(cls, name: str, *, cli: "Cli | None" = None) -> dict[str, str]:
        """The URLs of a deployed app's web endpoints, by function name."""
        from capsid.host import Cli

        cli = cli or Cli.default()
        prefix = _deployed_name(name, "") + "-"
        urls = {}
        for workload in cli.json("workload", "ls"):
            if workload["state"]["kind"] != "active" or not workload["name"].startswith(
                prefix
            ):
                continue
            url = _published_url(cli, workload["name"])
            if url:
                urls[workload["name"][len(prefix) :]] = url
        return urls

    @contextlib.contextmanager
    def run(self) -> Iterator["App"]:
        """Deploy the app for as long as the block runs, under names of its own.

        Functions lose their calls and go when the block ends, or two minutes
        after this process died. Schedules stay off.
        """
        self._run = uuid.uuid4().hex[:8]
        ended = threading.Event()
        renewal = threading.Thread(target=self._renew, args=(ended,), daemon=True)
        try:
            self._prepare()
            renewal.start()
            for function in self.functions.values():
                self._deploy(function)
            self._ready = True
            for endpoint in self.endpoints.values():
                endpoint._deploy()
            yield self
        finally:
            ended.set()
            for endpoint in self.endpoints.values():
                endpoint._remove()
            if renewal.ident is not None:
                renewal.join()
            self._remove()
            self._ready = False
            self._run = self._code = None
            self._images = {}

    def _renew(self, ended):
        from capsid.guest import CapsidError

        while not ended.wait(RENEW_SECONDS):
            for function in self.functions.values():
                # One that is yet to be deployed has nothing to renew, and the
                # next round comes before a lease ends.
                with contextlib.suppress(CapsidError, OSError):
                    self.cli.client().call(
                        "POST", f"/functions/{self._name(function)}/renew"
                    )

    def _remove(self):
        from capsid.guest import CapsidError
        from capsid.host import CliError

        for function in self.functions.values():
            with contextlib.suppress(CapsidError, CliError, OSError):
                path = f"/functions/{self._name(function)}/remove"
                request(self.cli.client(), "POST", path)

    def _name(self, function):
        return _deployed_name(self.name, function.__name__, self._run)

    def _deployed(self, function):
        if in_sandbox():
            # The sandbox imports the app's module without running the app.
            run = None
            if os.environ.get("CAPSID_APP") == self.name:
                run = os.environ.get("CAPSID_RUN")
            return _deployed_name(self.name, function.__name__, run)
        if not self._ready:
            raise RuntimeError(
                "deploy the app first, with `with app.run():` or `app.deploy()`; "
                "`capsid.Function.lookup` finds what another program deployed"
            )
        return self._name(function)

    def _options(
        self, image, packages, cpus, memory_mib, writable_mib, egress, env, secrets
    ):
        return Options(
            image=image or self.image,
            packages=tuple(sorted({*self.packages, *packages})),
            cpus=cpus,
            memory_mib=memory_mib,
            writable_mib=writable_mib,
            egress=egress,
            environment=dict(env or {}),
            secrets=dict(secrets or {}),
        )

    def _prepare(self):
        """Push the code, and make every image ready to start from."""
        from capsid import bundle

        declared = [*self.functions.values(), *self.endpoints.values()]
        roots = {bundle.reference(f.function)[0] for f in declared}
        if len(roots) > 1:
            raise bundle.BundleError(
                "an app's functions must share one import root, found "
                + ", ".join(sorted(map(str, roots)))
            )
        if roots:
            self._code = self._push(roots.pop())
        for options in {
            item.options.source: item.options for item in declared
        }.values():
            self._images[options.source] = self._image(options)

    def _push(self, root):
        import tempfile
        from pathlib import Path

        from capsid import bundle

        with tempfile.TemporaryDirectory(prefix="capsid-bundle-") as directory:
            bundle.stage(root, Path(directory))
            return self.cli.json("bundle", "push", directory)["id"]

    def _image(self, options):
        if not options.packages:
            if not self._has_image(options.image):
                self.cli.output("pull", options.image, timeout=BUILD_TIMEOUT)
            return options.image
        name = _package_image_name(options)
        if not self._has_image(name):
            self._build(name, options)
        return name

    def _has_image(self, name):
        return any(entry["name"] == name for entry in self.cli.json("image", "ls"))

    # Installs the packages in a sandbox of the function's image and commits
    # the sandbox as the image the function's calls start from.
    def _build(self, name, options):
        from capsid.host import CliError
        from capsid.sandbox import ExecError, Sandbox

        try:
            with Sandbox.create(
                options.image,
                name=f"{name}-build-{uuid.uuid4().hex[:8]}",
                memory_mib=max(options.memory_mib, 1024),
                writable_mib=options.writable_mib,
                egress="public",
                labels=self.labels,
                cli=self.cli,
            ) as builder:
                builder.exec(
                    *PIP_INSTALL, *options.packages, timeout=BUILD_TIMEOUT, check=True
                )
                builder.commit(name)
        except (CliError, ExecError) as error:
            # Another process may have built the same image meanwhile.
            if not self._has_image(name):
                raise RemoteError(
                    "capsid.ImageBuild",
                    f"preparing {options.image} with {list(options.packages)} failed: {error}",
                ) from error

    def _launch(self, declared, environment):
        """What a sandbox of a function or an endpoint runs, as the API and manifests have it."""
        from capsid import bundle

        options = declared.options
        _, reference = bundle.reference(declared.function)
        environment = {
            **options.environment,
            **environment,
            "CAPSID_APP": self.name,
            "CAPSID_FUNCTION": reference,
            "CAPSID_PYTHON": PYTHON,
            "PYTHONPATH": f"{CODE}/{bundle.SDK}:{CODE}",
            "PYTHONUNBUFFERED": "1",
        }
        if self._run is not None:
            environment["CAPSID_RUN"] = self._run
        callable_names = {self._name(function) for function in self.functions.values()}
        callable_names.update(function.deployed_name for function in self.calls)
        launch = {
            "image": self._images[options.source],
            "argv": RUNNER,
            "working_directory": CODE,
            "environment": environment,
            "bundles": [{"bundle": self._code, "target": CODE}],
            "functions": sorted(callable_names),
            "egress": options.egress,
            "resources": {
                "vcpus": options.cpus,
                "memory_mib": options.memory_mib,
                "writable_mib": options.writable_mib,
            },
        }
        if options.secrets:
            launch["secrets"] = {"environment": options.secrets}
        if self.labels:
            launch["placement"] = {"labels": self.labels}
        return launch

    def _deploy(self, function):
        running = function.running
        spec = self._launch(
            function, {"CAPSID_CALLS": str(running.calls_per_sandbox)}
        ) | {
            "name": self._name(function),
            "timeout_ms": round(running.timeout * 1000),
            "retries": running.retries,
            "reuse": running.reuse,
            "calls_per_sandbox": running.calls_per_sandbox,
            "warm": running.warm,
            "max_sandboxes": running.max_sandboxes,
        }
        body = {"spec": spec}
        if self._run is not None:
            body["lease_ms"] = LEASE_SECONDS * 1000
        elif function.schedule:
            spec["schedule"] = function.schedule
        request(self.cli.client(), "POST", "/functions", body)
