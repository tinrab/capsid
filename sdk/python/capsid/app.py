"""Remote Python functions over Capsid runs, templates, pools, and bundles.

    import capsid

    app = capsid.App("example")

    @app.function(packages=["numpy==2.3.1"], memory_mib=1024)
    def norm(values):
        import numpy
        return float(numpy.linalg.norm(values))

    if __name__ == "__main__":
        with app.run():
            print(norm.remote([3, 4]))

Each call gets a fresh sandbox: a new run from the function's image, or from a
template that holds its packages, with the caller's code delivered as a
bundle. With `warm=N`, `app.run()` keeps N sandboxes booted in a pool, and a
call claims one, runs in it, and releases it for destruction.

With `cluster=True`, calls run as members of job groups that the controller
places on its workers.
"""

import contextlib
import json
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any

from capsid.endpoint import Endpoint
from capsid.function import Function, _Group
from capsid.host import Cli, CliError
from capsid.options import (
    BUILD_INTERVAL,
    BUILD_TIMEOUT,
    DEFAULT_IMAGE,
    IDLE,
    LEASE_SECONDS,
    MAX_POOL,
    MAX_REPLICAS,
    PIP_INSTALL,
    STOP_TIMEOUT,
    Options,
    _name,
    _published_url,
    _template_name,
    _workload_stem,
)
from capsid.remote import RemoteError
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
        """`cluster=True` places calls on the controller's workers, which carry `labels`."""
        if labels and not cluster:
            raise ValueError("worker labels apply to cluster apps")
        self.name = name
        self.image = image
        self.packages = tuple(packages)
        self.cluster = cluster
        self.labels = dict(labels or {})
        self.cli = cli or Cli()
        self.functions: dict[str, Function] = {}
        self.endpoints: dict[str, Endpoint] = {}
        self._code: str | None = None
        self._templates: dict[tuple[str, tuple[str, ...]], str] = {}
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
        Packages are installed with pip into a template built once per image
        and package list. `retries` reruns a failed call in a new sandbox, and
        `timeout` (seconds) stops a call that runs longer. `secrets` maps
        environment names to `capsid secret` references (`UUID:REVISION`).
        `warm` keeps that many sandboxes booted while `app.run()` is open.

        `schedule` is a cron pattern, with an optional leading seconds field;
        `app.deploy()` deploys the function as a job that the controller runs
        with no arguments at each slot in `timezone` (UTC by default). Deploying
        runs it once. `concurrency` says what a slot does while the last run
        is still going: `skip` it, `queue` one run after it, or `replace` it.
        """
        if schedule is None and (timezone or concurrency != "skip"):
            raise ValueError("timezone and concurrency apply only with a schedule")
        if not 0 <= warm <= MAX_POOL:
            raise ValueError(f"warm takes 0 to {MAX_POOL} sandboxes")
        if warm and secrets:
            raise ValueError(
                "warm sandboxes take no secrets; Capsid pools have none yet"
            )
        packages = tuple(sorted({*self.packages, *packages}))
        if self.cluster and (warm or secrets):
            raise ValueError(
                "cluster functions take no warm pools or secrets yet: pools stay "
                "on one host, and workers run no managed secrets"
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
        if not 1 <= replicas <= MAX_REPLICAS:
            raise ValueError(f"replicas takes 1 to {MAX_REPLICAS}")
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
            if options.packages and options.source not in self._templates:
                self._templates[options.source] = self._template(options)

    @contextlib.contextmanager
    def run(self) -> Iterator["App"]:
        """Push the code, build templates, deploy endpoints, fill warm pools, and allow remote calls."""
        from capsid import bundle

        items: list[Function | Endpoint] = [
            *self.functions.values(),
            *self.endpoints.values(),
        ]
        roots = {bundle.reference(f.function)[0] for f in items}
        if len(roots) > 1:
            raise bundle.BundleError(
                "an app's functions must share one import root, found "
                + ", ".join(sorted(map(str, roots)))
            )
        try:
            if roots:
                root = roots.pop()
                self._code = self._push(lambda target: bundle.stage(root, target))
            for declared in self.functions.values():
                options = declared.options
                if (
                    options.packages or options.warm
                ) and options.source not in self._templates:
                    self._templates[options.source] = self._template(options)
                if options.warm:
                    self._pools[declared.__qualname__] = self._pool(declared)
            for endpoint in self.endpoints.values():
                options = endpoint.options
                if options.packages and options.source not in self._templates:
                    self._templates[options.source] = self._template(options)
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
            self._templates = {}
            self._pools = {}

    def _push(self, stage):
        import tempfile

        with tempfile.TemporaryDirectory(prefix="capsid-bundle-") as directory:
            stage(Path(directory))
            return self.cli.json("bundle", "push", directory)["id"]

    def _source(self, options):
        # Without packages the template exists only to back a warm pool, and
        # a cold call starts faster from the image.
        if options.packages and options.source in self._templates:
            return ["--template", self._templates[options.source]]
        return [options.image]

    def _template(self, options):
        name = _template_name(options)
        if not self._has_template(name):
            self._build(name, options)
        return name

    def _has_template(self, name):
        return any(
            template["name"] == name for template in self.cli.json("template", "ls")
        )

    def _build(self, name, options):
        builder = f"{name}-build-{uuid.uuid4().hex[:8]}"
        if options.packages:
            egress = "public"
            command = [*PIP_INSTALL, *options.packages]
        else:
            egress, command = "none", ["python3", "-c", "pass"]
        # A cluster app's template is built on one of its workers, since the
        # controllers of a cluster may run nothing themselves.
        placement = ["-d", "--node", self._builder_node(egress)] if self.cluster else []
        try:
            self.cli.output(
                "run",
                *placement,
                "--name",
                builder,
                options.image,
                "--egress",
                egress,
                "--memory-mib",
                max(options.memory_mib, 1024),
                "--writable-mib",
                options.writable_mib,
                "--",
                *command,
            )
            if self.cluster:
                self._finish_build(builder)
            self.cli.output("template", "create", name, "--from", builder)
        except CliError as error:
            # Another process may have built the same template meanwhile.
            if not self._has_template(name):
                raise RemoteError(
                    "capsid.TemplateBuild",
                    f"preparing {options.image} with {list(options.packages)} failed: {error}",
                ) from error
        finally:
            with contextlib.suppress(CliError):
                self.cli.output("rm", builder)

    def _builder_node(self, egress):
        for node in self.cli.json("cluster", "nodes"):
            scheduling = (node.get("report") or {}).get("scheduling") or {}
            labels = scheduling.get("labels") or {}
            if (
                node["role"] == "worker"
                and node["availability"] == "online"
                and not node.get("draining")
                and all(labels.get(k) == v for k, v in self.labels.items())
                and (egress == "none" or scheduling.get("public_egress"))
            ):
                return node["id"]
        raise RemoteError(
            "capsid.TemplateBuild",
            f"no online worker with labels {self.labels} can build a template",
        )

    def _finish_build(self, builder):
        deadline = time.monotonic() + BUILD_TIMEOUT
        while True:
            observed = self.cli.json("inspect", builder)["observed"]
            if observed["kind"] == "failed":
                raise RemoteError(
                    "capsid.TemplateBuild",
                    f"template build {builder} failed: {observed}",
                )
            if observed["kind"] == "stopped" and observed.get("outcome") is not None:
                if observed["outcome"] != {"kind": "code", "value": 0}:
                    raise RemoteError(
                        "capsid.TemplateBuild",
                        f"template build {builder} exited with {observed['outcome']}",
                    )
                break
            if time.monotonic() > deadline:
                raise RemoteError(
                    "capsid.TemplateBuild", f"template build {builder} did not finish"
                )
            time.sleep(BUILD_INTERVAL)
        # The capture takes only a source that was stopped on purpose.
        self.cli.output("stop", builder, timeout=STOP_TIMEOUT)

    def _pool(self, declared):
        options = declared.options
        # Pool names stay reserved after removal, so each `app.run()` takes a new one.
        name = _name(self.name, declared.__name__)
        definition = "\n".join(
            [
                f"name = {json.dumps(name)}",
                f"template = {json.dumps(self._templates[options.source])}",
                f"ready = {options.warm}",
                f"max_total = {min(MAX_POOL, 2 * options.warm)}",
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
                "",
            ]
        )
        import tempfile

        with tempfile.NamedTemporaryFile(
            "w", prefix="capsid-pool-", suffix=".toml"
        ) as file:
            file.write(definition)
            file.flush()
            self.cli.output("pool", "create", file.name)
        return name
