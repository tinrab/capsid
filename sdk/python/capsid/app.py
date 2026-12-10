"""Remote Python functions over Capsid runs, committed images, pools, and bundles.

    import capsid

    app = capsid.App("example")

    @app.function(packages=["numpy==2.3.1"], memory_mib=1024)
    def norm(values):
        import numpy
        return float(numpy.linalg.norm(values))

    if __name__ == "__main__":
        with app.run():
            print(norm.remote([3, 4]))

Each call gets a fresh sandbox: a new run from the function's image, or from
an image committed with its packages installed, with the caller's code
delivered as a bundle. With `warm=N`, `app.run()` keeps N sandboxes booted in
a pool, and a call claims one, runs in it, and releases it for destruction.

The cluster places each call on one of its workers, only on those with the
app's `labels`. With `cluster=True`, calls run as members of job groups, which
the controller limits and retries.
"""

import contextlib
import json
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any

from capsid.endpoint import Endpoint
from capsid.function import Function, _Group
from capsid.host import Cli, CliError
from capsid.options import (
    BUILD_TIMEOUT,
    DEFAULT_IMAGE,
    IDLE,
    LEASE_SECONDS,
    PIP_INSTALL,
    STOP_TIMEOUT,
    Options,
    _name,
    _package_image_name,
    _placement,
    _published_url,
    _workload_stem,
)
from capsid.remote import RemoteError
from capsid.sandbox import ExecError, Sandbox
from capsid.schedule import Schedule


class App:
    """A set of functions whose calls run in Capsid sandboxes."""

    def __init__(
        self,
        name: str = "app",
        *,
        image: str = DEFAULT_IMAGE,
        packages: Iterable[str] = (),
        cluster: bool = False,
        labels: Mapping[str, str] | None = None,
        cli: Cli | None = None,
    ) -> None:
        """Calls run only on workers that carry `labels`. `cluster=True` runs them as members of job groups."""
        self.name = name
        self.image = image
        self.packages = tuple(packages)
        self.cluster = cluster
        self.labels = dict(labels or {})
        self.cli = cli or Cli()
        self.functions: dict[str, Function] = {}
        self.endpoints: dict[str, Endpoint] = {}
        self._code: str | None = None
        # The committed image that holds each source's packages.
        self._images: dict[tuple[str, tuple[str, ...]], str] = {}
        self._pools: dict[str, str] = {}
        self._removals: list[threading.Thread] = []
        self._groups: list[_Group] = []

    def function(
        self,
        *,
        image: str | None = None,
        packages: Iterable[str] = (),
        cpus: int = 1,
        memory_mib: int = 512,
        writable_mib: int = 2048,
        timeout: float | None = None,
        retries: int = 0,
        egress: str = "none",
        env: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
        warm: int = 0,
        schedule: str | None = None,
        timezone: str | None = None,
        concurrency: str = "skip",
    ) -> Callable[[Callable[..., Any]], Function]:
        """Declare a remote function.

        `image` replaces the app's image, and `packages` add to the app's.
        Packages are installed with pip into an image committed once per
        image, Python version, and package list. `retries` reruns a failed
        call in a new sandbox, and `timeout` (seconds) stops a call that runs
        longer. `secrets` maps environment names to secrets of the project,
        by name (`NAME`, or `NAME@REVISION` to keep one revision).
        `warm` keeps that many sandboxes booted while `app.run()` is open.

        `schedule` is a cron pattern, with an optional leading seconds field;
        `app.deploy()` deploys the function as a job that the controller runs
        with no arguments at each slot in `timezone` (UTC by default). Deploying
        runs it once. `concurrency` says what a slot does while the last run
        is still going: `skip` it, `queue` one run after it, or `replace` it.
        """
        if schedule is None and (timezone or concurrency != "skip"):
            raise ValueError("timezone and concurrency apply only with a schedule")
        if warm < 0:
            raise ValueError("warm takes 0 or more sandboxes")
        if warm and secrets:
            raise ValueError(
                "warm sandboxes take no secrets; Capsid pools have none yet"
            )
        packages = tuple(sorted({*self.packages, *packages}))
        if self.cluster and warm:
            raise ValueError(
                "cluster functions take no warm pools: a job group starts its own sandboxes"
            )
        options = Options(
            image=image or self.image,
            packages=packages,
            cpus=cpus,
            memory_mib=memory_mib,
            writable_mib=writable_mib,
            timeout=timeout,
            retries=retries,
            egress=egress,
            environment=dict(env or {}),
            secrets=dict(secrets or {}),
            warm=warm,
        )

        scheduled = schedule and Schedule(schedule, timezone, concurrency)

        def declare(function):
            declared = Function(self, function, options, scheduled)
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
        children: int = 0,
        image: str | None = None,
        packages: Iterable[str] = (),
        cpus: int = 1,
        memory_mib: int = 512,
        writable_mib: int = 1024,
        egress: str = "none",
        env: Mapping[str, str] | None = None,
    ) -> Callable[[Callable[..., Any]], Endpoint]:
        """Declare a web endpoint: a function that serves HTTP on `port` and does not return.

        `app.run()` deploys it as a service of `replicas` sandboxes behind one
        host port, ready once `path` answers, and removes it on exit;
        `app.deploy()` keeps it. `host_port` defaults to a free port on this
        host, so pass one when the daemon runs elsewhere. With `children`, each
        replica can run that many calls of the app's functions at once, as
        child jobs of its sandbox.
        """
        if replicas < 1:
            raise ValueError("replicas takes 1 or more")
        options = Options(
            image=image or self.image,
            packages=tuple(sorted({*self.packages, *packages})),
            cpus=cpus,
            memory_mib=memory_mib,
            writable_mib=writable_mib,
            timeout=None,
            retries=0,
            egress=egress,
            environment=dict(env or {}),
            secrets={},
            warm=0,
        )

        def declare(function):
            endpoint = Endpoint(
                self, function, options, port, path, replicas, host_port, children
            )
            self.endpoints[function.__qualname__] = endpoint
            return endpoint

        return declare

    def deploy(self) -> dict[str, str]:
        """Push the code and deploy the web endpoints and scheduled functions.

        Both keep running after this process. Returns the endpoint URLs by
        function name.
        """
        self._prepare_code()
        for endpoint in self.endpoints.values():
            endpoint._deploy()
        for function in self.functions.values():
            if function.schedule:
                function._deploy_schedule()
        return {name: endpoint.url for name, endpoint in self.endpoints.items()}

    @classmethod
    def lookup(cls, name: str, *, cli: Cli | None = None) -> dict[str, str]:
        """The URLs of a deployed app's web endpoints, by function name."""
        cli = cli or Cli()
        prefix = _workload_stem(name, "")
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

    def _prepare_code(self):
        from capsid import bundle

        declared = [*self.functions.values(), *self.endpoints.values()]
        roots = {bundle.reference(f.function)[0] for f in declared}
        if len(roots) > 1:
            raise bundle.BundleError(
                "an app's functions must share one import root, found "
                + ", ".join(sorted(map(str, roots)))
            )
        if roots:
            root = roots.pop()
            self._code = self._push(lambda target: bundle.stage(root, target))
        for item in declared:
            options = item.options
            if options.packages and options.source not in self._images:
                self._images[options.source] = self._package_image(options)

    @contextlib.contextmanager
    def run(self) -> Iterator["App"]:
        """Push the code, build package images, deploy endpoints, fill warm pools, and allow remote calls."""
        try:
            self._prepare_code()
            for declared in self.functions.values():
                if declared.options.warm:
                    self._pools[declared.__qualname__] = self._pool(declared)
            for endpoint in self.endpoints.values():
                endpoint._deploy()
            yield self
        finally:
            for endpoint in self.endpoints.values():
                endpoint._remove()
            for group in self._groups:
                group.close()
            self._groups = []
            for removal in self._removals:
                removal.join()
            for pool in self._pools.values():
                with contextlib.suppress(CliError):
                    self.cli.output("pool", "rm", pool, timeout=STOP_TIMEOUT)
            self._removals = []
            self._code = None
            self._images = {}
            self._pools = {}

    def _push(self, stage):
        import tempfile

        with tempfile.TemporaryDirectory(prefix="capsid-bundle-") as directory:
            stage(Path(directory))
            return self.cli.json("bundle", "push", directory)["id"]

    def _image(self, options):
        return self._images.get(options.source, options.image)

    def _package_image(self, options):
        name = _package_image_name(options)
        if not self._has_image(name):
            self._build(name, options)
        return name

    def _has_image(self, name):
        return any(entry["name"] == name for entry in self.cli.json("image", "ls"))

    # Installs the packages in a sandbox of the function's image and commits
    # the sandbox as the image the function's calls start from.
    def _build(self, name, options):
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

    def _pool(self, declared):
        options = declared.options
        most = self.cli.limits()["pool_members"]
        if options.warm > most:
            raise ValueError(f"warm takes at most {most} sandboxes")
        # Pools never pull, so a function without packages pulls its image
        # here, as a package build does through its builder.
        if not options.packages:
            self.cli.output("pull", options.image, timeout=BUILD_TIMEOUT)
        # Pool names stay reserved after removal, so each `app.run()` takes a new one.
        name = _name(self.name, declared.__name__)
        definition = "\n".join(
            [
                f"name = {json.dumps(name)}",
                f"image = {json.dumps(self._image(options))}",
                f"ready = {options.warm}",
                f"max_total = {min(most, 2 * options.warm)}",
                # A call that finds no member runs in a sandbox of its own.
                'on_empty = "wait"',
                f"lease_ms = {LEASE_SECONDS * 1000}",
                f"max_lease_ms = {LEASE_SECONDS * 1000}",
                f"egress = {json.dumps(options.egress)}",
                f"argv = {json.dumps(IDLE)}",
                "[environment]",
                *(
                    f"{json.dumps(k)} = {json.dumps(v)}"
                    for k, v in options.environment.items()
                ),
                "[resources]",
                f"vcpus = {options.cpus}",
                f"memory_mib = {options.memory_mib}",
                f"writable_mib = {options.writable_mib}",
                *_placement(self.labels),
                "",
            ]
        )
        import tempfile

        with tempfile.NamedTemporaryFile(
            "w", prefix="capsid-pool-", suffix=".toml"
        ) as file:
            file.write(definition)
            file.flush()
            self.cli.output("pool", "deploy", file.name)
        return name
