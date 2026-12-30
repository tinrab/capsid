"""Python functions that run in Capsid sandboxes.

    import capsidpy

    app = capsidpy.App("example")

    @app.function(image=capsidpy.Image().pip("numpy==2.3.1"), memory_mib=1024)
    def norm(values):
        import numpy
        return float(numpy.linalg.norm(values))

    if __name__ == "__main__":
        with app.run():
            print(norm.remote([3, 4]))

`app.run()` deploys the app's functions for as long as the block runs, and
`app.deploy()` deploys them to stay, so that other programs call them through
`capsidpy.Function.lookup("example", "norm")`. The cluster starts sandboxes as
calls come, and each call gets a fresh one unless the function has `reuse=True`.
"""

import contextlib
import os
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any, Unpack

from capsidpy.call import request
from capsidpy.cls import Class
from capsidpy.constants import MAX_DURABLE_CLASS_NAME
from capsidpy.dataset import mounts
from capsidpy.durable import DurableClass
from capsidpy.endpoint import Endpoint
from capsidpy.errors import CapsidError, Conflict, NotFound
from capsidpy.function import Function
from capsidpy.guest import _milliseconds, _segment, in_sandbox
from capsidpy.host import Cli
from capsidpy.image import Image, build
from capsidpy.options import (
    CODE,
    DEFAULT_IMAGE,
    LEASE_TTL,
    PYTHON,
    REMOVE_TIMEOUT,
    RENEW_INTERVAL,
    RUNNER,
    STOP_GRACE,
    CallOptions,
    Keeping,
    Options,
    Running,
    SandboxOptions,
    ServiceOptions,
    Serving,
    _deployed_name,
    _egress,
    _gpu,
    _known,
)


class App:
    """A set of functions and web endpoints that share their code."""

    def __init__(
        self,
        name: str = "app",
        *,
        image: "str | Image" = DEFAULT_IMAGE,
        labels: Mapping[str, str] | None = None,
        calls: Iterable[Function] = (),
        durables: Iterable[str] = (),
        keep_failed: bool = False,
        cli: Cli | None = None,
    ) -> None:
        """Its sandboxes run only on workers that carry `labels`.

        They may call every function of the app, and of other apps those in `calls`;
        and the keys of the app's durable classes, and of the classes named in
        `durables`, such as a script's.

        With `keep_failed`, the sandbox of an image's step that failed stays for
        an hour, and the error names it.
        """
        self.name = name
        self.image = image
        self.labels = dict(labels or {})
        self.calls = tuple(calls)
        self.other_durables = tuple(durables)
        self.keep_failed = keep_failed
        self.functions: dict[str, Function | Class] = {}
        self.endpoints: dict[str, Endpoint] = {}
        self.durables: dict[str, DurableClass] = {}
        self._cli = cli
        self._code: str | None = None
        self._ready = False
        # What the names of a temporary app end in.
        self._run: str | None = None
        # What each image is once it is built for a runtime.
        self._images: dict[tuple[Image, str], str] = {}
        self._usual_runtime = "firecracker"

    @property
    def cli(self) -> Cli:
        if self._cli is None:
            self._cli = Cli.default()
        return self._cli

    def function(
        self,
        *,
        reuse: bool = False,
        keep: float | None = None,
        schedule: str | None = None,
        timezone: str | None = None,
        overlap: str = "skip",
        **options: Unpack[CallOptions],
    ) -> Callable[[Callable[..., Any]], Function]:
        """Declare a remote function.

        Its sandboxes have 1 of `cpus`, 512 for `memory_mib`, 2048 for
        `writable_mib`, and no `egress`, unless you say otherwise.
        `allow_hosts` and `secret_hosts` are those of `Sandbox.create`. `image`
        replaces the app's image. `secrets` maps environment names to
        secrets of the project, by name (`NAME`, or `NAME@REVISION` to keep one
        revision). `datasets` maps directories of the sandbox to datasets.

        `gpu` takes kinds in the order of preference, and a number:
        `"a100-40gb,a100-80gb"`, `"h100-80gb:2"`, or `"any"`. The sandbox then
        runs under gVisor, unless `runtime` says otherwise, and so does one without
        a GPU where the project can have gVisor but not Firecracker.

        An attempt at a call takes at most `timeout` seconds (300), and a call
        that failed runs again up to `retries` times (0). A lost worker costs no
        retry. Importing the code has `setup_timeout` seconds of its own (300).

        At most `max_sandboxes` run at the same time (32), and `warm` of them
        wait for calls that have yet to come (0). With `reuse`, a sandbox takes
        another call after its first, and `calls_per_sandbox` at the same time
        (1): an `async` function in one event loop, and others each in their own
        thread. Another sandbox starts once each has `target_calls`. One beyond
        the warm ones goes after `idle` seconds without a call (60), and one
        older than `max_age` seconds is replaced. One that has to stop gets
        `stop_grace` seconds to finish (10).

        With `batch`, the function gets a list of up to that many arguments, one
        from each call, at most `batch_wait` seconds after the first came (0.1).
        It returns a list with a value for each, or an exception for those that
        failed. Callers send and receive single values.

        `keep` is how many seconds the result of `spawn` stays: a day, or up to 7.
        `shared` lets projects below this one call the function.

        With `snapshot`, a worker saves the first sandbox once the code is
        imported, and starts later ones from that. Connections and files that the
        code opened before may not work in a copy.

        `schedule` is a cron pattern, with an optional leading seconds field;
        once `app.deploy()` deployed the function, the cluster calls it with no
        arguments at each slot in `timezone` (UTC by default). `overlap` says
        what a slot does while the last scheduled call is still going: `skip`
        it, `queue` one call after it, or `replace` it.
        """
        if overlap not in ("skip", "queue", "replace"):
            raise ValueError("overlap takes 'skip', 'queue', or 'replace'")
        if schedule is None and (timezone or overlap != "skip"):
            raise ValueError("timezone and overlap apply only with a schedule")
        _known("function", options, CallOptions)
        sandbox, running = self._called(options, reuse=reuse)
        scheduled = None
        if schedule is not None:
            scheduled = {"cron": schedule, "concurrency": overlap}
            if timezone:
                scheduled["timezone"] = timezone

        def declare(function):
            declared = Function(self, function, sandbox, running, scheduled, keep)
            self.functions[function.__qualname__] = declared
            return declared

        return declare

    def cls(
        self,
        *,
        max_parameter_sets: int = 8,
        keep: float | None = None,
        **options: Unpack[CallOptions],
    ) -> Callable[[type], Class]:
        """Declare a class whose objects live in sandboxes, such as to hold a model.

        A sandbox makes one object, runs its `@capsidpy.enter` functions within
        `setup_timeout` seconds, and then takes calls of its `@capsidpy.method`
        functions until it is idle for too long. Every set of `capsidpy.parameter`
        values has sandboxes of its own, and `max_parameter_sets` have some at
        the same time. With `snapshot`, a worker saves the first sandbox after its
        `@capsidpy.enter` functions. The other options are those of `function`.
        """
        _known("cls", options, CallOptions)
        sandbox, running = self._called(
            options, reuse=True, max_parameter_sets=max_parameter_sets
        )

        def declare(cls):
            declared = Class(self, cls, sandbox, running, keep)
            self.functions[cls.__qualname__] = declared
            return declared

        return declare

    def durable(
        self,
        *,
        storage_mib: int = 64,
        idle: float = 60,
        name: str | None = None,
        shards: int | None = None,
        ready_timeout: float = 60,
        **options: Unpack[SandboxOptions],
    ) -> Callable[[type], DurableClass]:
        """Declare a durable class: one object per key, each in a sandbox of its own.

        `Class.get(key).method.remote(*args)` calls a public method of the key's
        object with JSON values, one call at a time per key; the first call
        starts the sandbox, which stops after `idle` seconds without one. The
        object has `self.key`, and `self.storage`, a SQLite database of up to
        `storage_mib` that outlives the sandbox and survives the loss of its
        worker. `capsidpy.alarm.set(time)` has Capsid call the class's `alarm`
        method then. `name` replaces the class's name in the cluster,
        `app-class` by default. A call waits up to `ready_timeout` seconds for
        a sandbox to start. The other options are those of `function` from
        `image` to `env`, with 1024 for `writable_mib`.
        """
        _known("durable", options, SandboxOptions)
        sandbox = self._sandbox({"writable_mib": 1024, **options})
        keeping = Keeping(storage_mib, idle, ready_timeout, shards, name)

        def declare(cls):
            declared = DurableClass(self, cls, sandbox, keeping)
            self.durables[cls.__qualname__] = declared
            return declared

        return declare

    def endpoint(
        self,
        *,
        port: int = 8000,
        path: str = "/",
        host: str | None = None,
        public: bool = False,
        min: int = 1,
        max: int | None = None,
        concurrency: int = 64,
        ready_timeout: float = 60,
        **options: Unpack[ServiceOptions],
    ) -> Callable[[Callable[..., Any]], Endpoint]:
        """Declare a web endpoint: a function that serves HTTP on `port` and does not return.

        It runs as a service of `min` to `max` sandboxes, each with at most
        `concurrency` requests at once, and each ready once `path` answers,
        within `ready_timeout` seconds. With `min=0`, the first request starts
        one. Clients reach it through a route, so an edge has to run. `host`
        defaults to a name in the project's domain. Callers need an API key
        unless the endpoint is `public`. The other options are those of
        `function` for its sandboxes, with 1024 for `writable_mib`.

        `app.run()` removes it on exit, and `app.deploy()` keeps it. The
        endpoint calls the app's functions as any other program does.
        """
        most = (min or 1) if max is None else max
        if not 0 <= min <= most or most < 1:
            raise ValueError("an endpoint has 0 <= min <= max and 1 <= max")
        serving = Serving(
            port, path, host, public, min, most, concurrency, ready_timeout
        )
        _known("endpoint", options, ServiceOptions)
        sandbox = self._sandbox({"writable_mib": 1024, **options})

        def declare(function):
            endpoint = Endpoint(self, function, sandbox, serving)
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
        for durable in self.durables.values():
            self._deploy_durable(durable)
        self._ready = True
        for endpoint in self.endpoints.values():
            endpoint._deploy()
        return {name: endpoint.url for name, endpoint in self.endpoints.items()}

    @classmethod
    def lookup(cls, name: str, *, cli: Cli | None = None) -> dict[str, str]:
        """The URLs of a deployed app's web endpoints, by function name."""
        cli = cli or Cli.default()
        prefix = _deployed_name(name, "") + "-"
        urls = {}
        for route in cli.json("route", "ls"):
            target = route["spec"]["target"]
            if (
                target["kind"] != "service"
                or not route["name"].startswith(prefix)
                or not route.get("url")
            ):
                continue
            # An app `site-admin`, and a temporary app `site`, match the prefix too.
            try:
                service = cli.json("workload", "inspect", target["service"])
            except NotFound:
                continue
            environment = service["revision"]["spec"].get("environment", {})
            if (
                environment.get("CAPSID_APP") == name
                and "CAPSID_RUN" not in environment
            ):
                _, _, function = environment["CAPSID_FUNCTION"].partition(":")
                urls[function] = route["url"]
        return urls

    @contextlib.contextmanager
    def run(self) -> Iterator["App"]:
        """Deploy the app for as long as the block runs, under names of its own.

        Functions lose their calls and go when the block ends, or two minutes
        after this process died. Schedules stay off. Durable classes go with
        their keys' storage when the block ends, and stay if the process died.
        """
        self._run = uuid.uuid4().hex[:8]
        ended = threading.Event()
        renewal = threading.Thread(target=self._renew, args=(ended,), daemon=True)
        try:
            self._prepare()
            renewal.start()
            for function in self.functions.values():
                self._deploy(function)
            for durable in self.durables.values():
                self._deploy_durable(durable)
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
        while not ended.wait(RENEW_INTERVAL):
            for function in self.functions.values():
                # One that is yet to be deployed has nothing to renew, and the
                # next round comes before a lease ends.
                with contextlib.suppress(CapsidError, OSError):
                    self.cli.client().call(
                        "POST", f"/functions/{self._name(function)}/renew"
                    )

    def _remove(self):
        for function in self.functions.values():
            with contextlib.suppress(CapsidError, OSError):
                path = f"/functions/{self._name(function)}/remove"
                request(self.cli.client(), "POST", path)
        for durable in self.durables.values():
            with contextlib.suppress(CapsidError, OSError):
                self._remove_durable(durable)

    def _remove_durable(self, durable):
        """Remove a temporary class's keys, then the class once their sandboxes are gone."""
        client = self.cli.client()
        name = self._name(durable)
        for found in request(client, "GET", f"/durable-classes/{name}/durables"):
            key = _segment(found["key"])
            request(client, "POST", f"/durable-classes/{name}/durables/{key}/remove")
        deadline = time.monotonic() + REMOVE_TIMEOUT
        while True:
            try:
                request(client, "POST", f"/durable-classes/{name}/remove")
                return
            except Conflict:
                if time.monotonic() > deadline:
                    raise
            time.sleep(1)

    @property
    def _in_sandbox(self) -> bool:
        """Whether this is a sandbox, which imports the app's module without
        running the app, and has no use for its `Cli`."""
        return in_sandbox() or os.environ.get("CAPSID_APP") == self.name

    def _name(self, function):
        return self._stem(function, self._run)

    def _stem(self, item, run):
        if not isinstance(item, DurableClass):
            return _deployed_name(self.name, item.__name__, run)
        if item.keeping.name is not None:
            return _deployed_name(None, item.keeping.name, run, MAX_DURABLE_CLASS_NAME)
        return _deployed_name(self.name, item.__name__, run, MAX_DURABLE_CLASS_NAME)

    def _deployed(self, function):
        if self._in_sandbox:
            run = None
            if os.environ.get("CAPSID_APP") == self.name:
                run = os.environ.get("CAPSID_RUN")
            return self._stem(function, run)
        if not self._ready:
            raise RuntimeError(
                "deploy the app first, with `with app.run():` or `app.deploy()`; "
                "`capsidpy.Function.lookup` finds what another program deployed"
            )
        return self._name(function)

    def _sandbox(self, given: Mapping[str, Any]) -> Options:
        """What a sandbox has, from the options that a decorator got."""
        image = given.get("image") or self.image
        runtime = given.get("runtime")
        copied = {
            name: dict(value) if isinstance(value, Mapping) else value
            for name, value in given.items()
        }
        return Options(
            **{
                **copied,
                "image": Image(image) if isinstance(image, str) else image,
                "runtime": runtime or ("gvisor" if given.get("gpu") else None),
            }
        )

    def _called(
        self, given: Mapping[str, Any], **fixed: Any
    ) -> tuple[Options, Running]:
        """What a sandbox has, and how calls run in it."""
        calls = {
            name: value for name, value in given.items() if name in Running._fields
        }
        rest = {name: value for name, value in given.items() if name not in calls}
        running = Running(**calls, **fixed)
        if running.batch is not None:
            running = running._replace(
                reuse=True,
                calls_per_sandbox=max(running.batch, running.calls_per_sandbox),
            )
        return self._sandbox(rest), running

    def _prepare(self):
        """Push the code, and make every image ready to start from."""
        from capsidpy import bundle

        declared = [
            *self.functions.values(),
            *self.endpoints.values(),
            *self.durables.values(),
        ]
        roots = {bundle.reference(f.function)[0] for f in declared}
        if len(roots) > 1:
            raise bundle.BundleError(
                "an app's functions must share one import root, found "
                + ", ".join(sorted(map(str, roots)))
            )
        if roots:
            self._code = self._push(roots.pop())
        if any(item.options.runtime is None for item in declared):
            # As `capsid run` picks it.
            runtimes = request(self.cli.client(), "GET", "/runtimes")
            only_gvisor = "gvisor" in runtimes and "firecracker" not in runtimes
            self._usual_runtime = "gvisor" if only_gvisor else "firecracker"
        for image, runtime in dict.fromkeys(self._source(item) for item in declared):
            self._images[image, runtime] = build(
                image, runtime, self.cli, self.keep_failed
            )

    def _source(self, declared) -> tuple[Image, str]:
        """The image of its sandboxes, and the runtime that it is built for."""
        options = declared.options
        return options.image, options.runtime or self._usual_runtime

    def _push(self, root):
        import tempfile
        from pathlib import Path

        from capsidpy import bundle

        with tempfile.TemporaryDirectory(prefix="capsid-bundle-") as directory:
            bundle.stage(root, Path(directory))
            return self.cli.json("bundle", "import", directory)["id"]

    def _launch(self, declared, environment):
        """What a sandbox of a function, an endpoint, or a durable class runs, as the API has it."""
        from capsidpy import bundle

        options = declared.options
        source = self._source(declared)
        _, reference = bundle.reference(declared.function)
        environment = {
            **(options.env or {}),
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
        durables = sorted(
            {self._name(durable) for durable in self.durables.values()}
            | set(self.other_durables)
        )
        launch = {
            "image": self._images[source],
            "argv": RUNNER,
            "working_directory": CODE,
            "environment": environment,
            "bundles": [{"bundle": self._code, "target": CODE}],
            "functions": sorted(callable_names),
            "durables": durables,
            "egress": _egress(options),
            "runtime": source[1],
            "resources": {
                "vcpus": options.cpus,
                "memory_mib": options.memory_mib,
                "writable_mib": options.writable_mib,
            },
        }
        if options.gpu is not None:
            launch["resources"]["gpu"] = _gpu(options.gpu)
        if options.shm_mib is not None:
            launch["resources"]["shm_mib"] = options.shm_mib
        if options.datasets:
            launch["datasets"] = mounts(options.datasets)
        if options.tags:
            launch["tags"] = options.tags
        if options.priority is not None:
            launch["priority"] = options.priority
        if options.secrets:
            launch["secrets"] = {"environment": options.secrets}
        if self.labels:
            launch["placement"] = {"labels": self.labels}
        return launch

    def _deploy_durable(self, durable):
        """Create the class, or update it to run this code."""
        spec = durable._spec(self._launch(durable, {"CAPSID_DURABLE": "1"}))
        client = self.cli.client()
        body = {"request_id": str(uuid.uuid4()), "spec": spec}
        try:
            request(client, "GET", f"/durable-classes/{spec['name']}")
        except NotFound:
            request(client, "POST", "/durable-classes", body)
            return
        request(client, "POST", f"/durable-classes/{spec['name']}", body)

    def _deploy(self, function):
        running = function.running
        grace = STOP_GRACE if running.stop_grace is None else running.stop_grace
        environment = {
            "CAPSID_CALLS": str(running.calls_per_sandbox),
            "CAPSID_STOP_GRACE": str(grace),
        }
        if running.batch is not None:
            environment["CAPSID_BATCH"] = f"{running.batch}:{running.batch_wait}"
        datasets = function.options.datasets or {}
        if any(str(item).endswith(":new") for item in datasets.values()):
            environment["CAPSID_PUBLISHES"] = "1"
        if running.snapshot:
            environment["CAPSID_SNAPSHOT"] = "1"
        spec = self._launch(function, environment) | {
            "name": self._name(function),
            "stop_grace_ms": _milliseconds(grace),
            "timeout_ms": _milliseconds(running.timeout),
            "setup_timeout_ms": _milliseconds(running.setup_timeout),
            "idle_ms": _milliseconds(running.idle),
            "retries": running.retries,
            "reuse": running.reuse,
            "calls_per_sandbox": running.calls_per_sandbox,
            "max_parameter_sets": running.max_parameter_sets,
            "warm": running.warm,
            "max_sandboxes": running.max_sandboxes,
            "shared": running.shared,
            "snapshot": running.snapshot,
        }
        if running.max_age is not None:
            spec["max_age_ms"] = _milliseconds(running.max_age)
        if running.target_calls is not None:
            spec["target_calls"] = running.target_calls
        body = {"spec": spec}
        if self._run is not None:
            body["lease_ms"] = _milliseconds(LEASE_TTL)
        elif function.schedule:
            spec["schedule"] = function.schedule
        request(self.cli.client(), "POST", "/functions", body)
