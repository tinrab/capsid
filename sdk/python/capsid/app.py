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

import base64
import contextlib
import functools
import io
import json
import os
import pickle
import re
import sys
import threading
import time
import uuid
from pathlib import Path

from capsid.host import Cli, CliError

# The sandbox imports this module too, whenever the caller's module creates
# its `App`, and each standard module costs several times more there than on
# the host. Modules only the host needs are imported where they are used.

PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"
DEFAULT_IMAGE = f"docker.io/library/python:{PYTHON}-slim"
CODE = "/srv/capsid"
ARGUMENTS = "/srv/capsid-call"
RUNNER = ["python3", "-m", "capsid.runner"]
# A fresh VM reads every module from disk; the idle process of a warm sandbox
# imports what a call will need, so the call finds them in the page cache.
IDLE = [
    "python3",
    "-c",
    "import base64, contextlib, functools, http.client, io, json, pathlib, pickle, "
    "re, socket, threading, time, traceback, urllib.parse, uuid\n"
    "while True: time.sleep(3600)",
]
# A base64 value must fit one environment value of 4096 bytes.
MAX_INLINE_ARGUMENTS = 4000

CHILD_SLOT_TIMEOUT = 600

CHILD_SLOT_INTERVAL = 0.2

ANSWER_INTERVAL = 0.2
# Matches `capsid_model::pool`: at most 16 members, and claims wait at most 20 s.
MAX_POOL = 16
CLAIM_WAIT_SECONDS = 20
LEASE_SECONDS = 3600
STOP_TIMEOUT = 60
# A package build on a worker runs pip there; the daemon's `run` waits as long.
BUILD_TIMEOUT = 420
BUILD_INTERVAL = 1
PIP_INSTALL = [
    "python3",
    "-m",
    "pip",
    "install",
    "--quiet",
    "--no-cache-dir",
    "--disable-pip-version-check",
    "--root-user-action=ignore",
]
# Matches `capsid_model::job::group::MAX_CONCURRENCY`.
MAX_GROUP_CONCURRENCY = 16
# Matches the CLI's service replica bound.
MAX_REPLICAS = 16
DEPLOY_TIMEOUT = 600
GROUP_POLL_SECONDS = 0.5


class RemoteError(Exception):
    """A remote call that failed without an exception this process can rebuild."""

    def __init__(self, kind, message, remote_traceback=""):
        super().__init__(f"{kind}: {message}" if kind else message)
        self.kind = kind
        self.remote_traceback = remote_traceback


class Options:
    def __init__(
        self,
        image,
        packages,
        cpus,
        memory_mib,
        writable_mib,
        timeout,
        retries,
        egress,
        environment,
        secrets,
        warm,
    ):
        self.image = image
        self.packages = packages
        self.cpus = cpus
        self.memory_mib = memory_mib
        self.writable_mib = writable_mib
        self.timeout = timeout
        self.retries = retries
        self.egress = egress
        self.environment = environment
        self.secrets = secrets
        self.warm = warm

    @property
    def source(self):
        return self.image, self.packages


class App:
    """A set of functions whose calls run in Capsid sandboxes."""

    def __init__(
        self,
        name="app",
        *,
        image=DEFAULT_IMAGE,
        packages=(),
        cluster=False,
        labels=None,
        cli=None,
    ):
        """`cluster=True` places calls on the controller's workers, which carry `labels`."""
        if labels and not cluster:
            raise ValueError("worker labels apply to cluster apps")
        self.name = name
        self.image = image
        self.packages = tuple(packages)
        self.cluster = cluster
        self.labels = dict(labels or {})
        self.cli = cli or Cli()
        self.functions = {}
        self.endpoints = {}
        self._code = None
        self._templates = {}
        self._pools = {}
        self._removals = []
        self._groups = []

    def function(
        self,
        *,
        image=None,
        packages=(),
        cpus=1,
        memory_mib=512,
        writable_mib=2048,
        timeout=None,
        retries=0,
        egress="none",
        env=None,
        secrets=None,
        warm=0,
        schedule=None,
        timezone=None,
        concurrency="skip",
    ):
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
        port=8000,
        path="/",
        replicas=1,
        host_port=None,
        children=0,
        image=None,
        packages=(),
        cpus=1,
        memory_mib=512,
        writable_mib=1024,
        egress="none",
        env=None,
    ):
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

    def deploy(self):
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
    def lookup(cls, name, *, cli=None):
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
    def run(self):
        """Push the code, build templates, deploy endpoints, fill warm pools, and allow remote calls."""
        from capsid import bundle

        roots = {
            bundle.reference(f.function)[0]
            for f in [*self.functions.values(), *self.endpoints.values()]
        }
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


class Function:
    """A declared function: call it locally, or with `.remote`, `.spawn`, or `.map`."""

    def __init__(self, app, function, options, schedule=None):
        self.app = app
        self.function = function
        self.options = options
        self.schedule = schedule
        functools.update_wrapper(self, function)

    @property
    def workload(self):
        return _workload_stem(self.app.name, self.__name__)

    def _deploy_schedule(self):
        import tempfile

        bundles, environment = self._prepare((), {})
        # A job's instance keeps the definition it was created with, so new
        # code takes a new workload; its schedule starts again from now.
        if _exists(self.app.cli, self.workload):
            self.app.cli.output("workload", "rm", self.workload, timeout=STOP_TIMEOUT)
        with tempfile.NamedTemporaryFile(
            "w", prefix="capsid-schedule-", suffix=".toml"
        ) as file:
            file.write(
                _job_definition(
                    self, self.workload, bundles, environment, self.schedule
                )
            )
            file.flush()
            self.app.cli.json("deploy", "--detach", file.name, timeout=DEPLOY_TIMEOUT)

    def __call__(self, *args, **kwargs):
        return self.function(*args, **kwargs)

    def remote(self, *args, **kwargs):
        """Run one call in a fresh sandbox and return its value or raise its exception."""
        if _in_sandbox(self.app):
            return self._child_call(args, kwargs)
        # A cluster job reruns a crashed call itself.
        retries = 0 if self.app.cluster else self.options.retries
        for attempt in range(retries + 1):
            try:
                return self.spawn(*args, **kwargs).get()
            except Exception as error:
                final = getattr(error, "kind", None) == "capsid.VersionMismatch"
                if final or attempt == retries:
                    raise
        raise AssertionError("unreachable")

    def spawn(self, *args, **kwargs):
        """Start one call and return its `Call` without waiting for it."""
        bundles, environment = self._prepare(args, kwargs)
        if self.app.cluster:
            group = _Group(self, 1)
            group.submit(bundles, environment)
            return ClusterCall(group)
        pool = self.app._pools.get(self.__qualname__)
        if pool is not None and (claimed := self._claim(pool)) is not None:
            return self._warm(claimed, bundles, environment)
        return self._cold(bundles, {**self.options.environment, **environment})

    def map(self, inputs, *, concurrency=8, order=True):
        """Call the function once per input, `concurrency` at a time, and yield the results.

        Results come in input order, or in completion order with `order=False`.
        """
        if _in_sandbox(self.app):
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(concurrency) as pool:
                results = pool.map(lambda item: self.remote(item), inputs)
                yield from results
            return
        if self.app.cluster:
            yield from self._cluster_map(inputs, concurrency, order)
            return
        from concurrent.futures import ThreadPoolExecutor, as_completed

        with ThreadPoolExecutor(max_workers=concurrency) as calls:
            if order:
                yield from calls.map(self.remote, inputs)
            else:
                started = [calls.submit(self.remote, item) for item in inputs]
                for call in as_completed(started):
                    yield call.result()

    def _cluster_map(self, inputs, concurrency, order):
        group = _Group(self, min(concurrency, MAX_GROUP_CONCURRENCY))
        try:
            for item in inputs:
                group.submit(*self._prepare((item,), {}))
            for kind, value in group.outcomes(order):
                if kind == "error":
                    raise value
                yield value
        finally:
            group.close()

    def _spawn_child(self, name, image, **definition):
        from capsid import guest

        # The children budget bounds how many calls run at once; a call past it
        # waits for one to finish.
        deadline = time.monotonic() + CHILD_SLOT_TIMEOUT
        while True:
            try:
                return guest.spawn(name, image, **definition)
            except guest.CapsidError as error:
                if error.code != "quota_exceeded" or time.monotonic() > deadline:
                    raise
            time.sleep(CHILD_SLOT_INTERVAL)

    def _child_call(self, args, kwargs):
        # Inside a web endpoint there is no `capsid` binary: the call runs as a
        # child job of the endpoint's sandbox, within its children budget.
        from capsid import bundle, guest

        options = self.options
        _, reference = bundle.reference(self.function)
        arguments = base64.b64encode(pickle.dumps((args, kwargs))).decode()
        if len(arguments) > MAX_INLINE_ARGUMENTS:
            raise RemoteError(
                "capsid.ArgumentsTooLarge",
                f"a call from inside a sandbox takes at most {MAX_INLINE_ARGUMENTS} bytes of encoded arguments",
                "",
            )
        code = os.environ["CAPSID_CODE_BUNDLE"]
        environment = {
            **options.environment,
            "CAPSID_FUNCTION": reference,
            "CAPSID_PYTHON": PYTHON,
            "CAPSID_ARGUMENTS": arguments,
            "PYTHONPATH": f"{CODE}/{bundle.SDK}:{CODE}",
            "PYTHONUNBUFFERED": "1",
        }
        job = {
            "retry": "on_failure" if options.retries else "never",
            "max_attempts": options.retries + 1,
            "backoff_ms": 100,
        }
        if options.timeout:
            job["timeout_ms"] = int(options.timeout * 1000)
        name = _name(self.app.name, self.__name__)
        # A function with packages starts from the template the app built for
        # them, which the endpoint's children budget names.
        child = self._spawn_child(
            name,
            options.image,
            template=_template_name(options) if options.packages else None,
            argv=RUNNER,
            environment=environment,
            resources={
                "vcpus": options.cpus,
                "memory_mib": options.memory_mib,
                "writable_mib": options.writable_mib,
            },
            egress=options.egress,
            bundles=[{"bundle": code, "target": CODE}],
            working_directory=CODE,
            job=job,
        )
        try:
            child.wait()
            try:
                data = child.result()
            except guest.CapsidError as error:
                raise RemoteError(
                    "capsid.NoResult", f"{name} posted no result: {error}", ""
                ) from error
            status, value = _decode(data)
        finally:
            with contextlib.suppress(guest.CapsidError, OSError):
                child.remove()
        if status == "error":
            raise value
        return value

    def _prepare(self, args, kwargs):
        from capsid import bundle

        app = self.app
        if app._code is None:
            raise RuntimeError("remote calls run inside `with app.run():`")
        _, reference = bundle.reference(self.function)
        environment = {
            "CAPSID_FUNCTION": reference,
            "CAPSID_PYTHON": PYTHON,
            "PYTHONPATH": f"{CODE}/{bundle.SDK}:{CODE}",
            "PYTHONUNBUFFERED": "1",
        }
        bundles = [f"{app._code}:{CODE}"]
        arguments = pickle.dumps((args, kwargs))
        encoded = base64.b64encode(arguments).decode()
        if len(encoded) <= MAX_INLINE_ARGUMENTS:
            environment["CAPSID_ARGUMENTS"] = encoded
        else:

            def stage(target):
                target.chmod(0o755)
                (target / "arguments.pickle").write_bytes(arguments)

            bundles.append(f"{app._push(stage)}:{ARGUMENTS}")
            environment["CAPSID_ARGUMENTS_FILE"] = f"{ARGUMENTS}/arguments.pickle"
        return bundles, environment

    def _cold(self, bundles, environment):
        cli, options = self.app.cli, self.options
        name = _name(self.app.name, self.__name__)
        command = ["run", "--name", name, *self.app._source(options)]
        command += _flags("--bundle", bundles)
        command += _flags("--env", [f"{k}={v}" for k, v in environment.items()])
        command += _flags(
            "--secret-env", [f"{k}={v}" for k, v in options.secrets.items()]
        )
        command += ["--egress", options.egress, "--cpus", options.cpus]
        command += [
            "--memory-mib",
            options.memory_mib,
            "--writable-mib",
            options.writable_mib,
        ]
        command += ["--workdir", CODE, "--", *RUNNER]

        def finish(stop):
            with contextlib.suppress(CliError):
                if stop:
                    cli.output("stop", name, timeout=STOP_TIMEOUT)
                cli.output("rm", name, timeout=STOP_TIMEOUT)

        return Call(cli, name, command, finish, options.timeout, self.app._removals)

    def _claim(self, pool):
        cli, lease = self.app.cli, str(uuid.uuid4())
        try:
            claim = cli.json(
                "pool",
                "claim",
                pool,
                "--request-id",
                lease,
                "--lease-seconds",
                LEASE_SECONDS,
                "--wait-seconds",
                CLAIM_WAIT_SECONDS,
            )
        except CliError:
            # Every member is busy or booting; a cold run does not wait for one.
            with contextlib.suppress(CliError):
                cli.output("pool", "cancel", lease)
            return None
        return lease, claim["state"]["selection"]

    def _warm(self, claimed, bundles, environment):
        cli = self.app.cli
        lease, selection = claimed
        instance, attempt = selection["instance"], selection["attempt"]
        command = ["exec", instance, "--attempt", attempt]
        command += _flags("--bundle", bundles)
        command += _flags("--env", [f"{k}={v}" for k, v in environment.items()])
        command += ["--workdir", CODE, "--", *RUNNER]

        def finish(_stop):
            # Release destroys the member; the pool boots a fresh one.
            with contextlib.suppress(CliError):
                cli.output(
                    "pool",
                    "release",
                    lease,
                    "--expected-attempt",
                    attempt,
                    timeout=STOP_TIMEOUT,
                )

        return Call(
            cli, instance, command, finish, self.options.timeout, self.app._removals
        )


class Call:
    """One started call; `.get()` waits for it and frees its sandbox."""

    def __init__(self, cli, name, command, finish, timeout, removals):
        self.cli = cli
        self.name = name
        self.timeout = timeout
        self._finish = finish
        self._removals = removals
        self._lock = threading.Lock()
        self._outcome = None
        self._ended = None
        self._thread = threading.Thread(target=self._run, args=(command,), daemon=True)
        self._thread.start()

    def get(self):
        """Wait for the call, with its output streamed here, and return its value."""
        self._thread.join()
        with self._lock:
            if self._outcome is None:
                self._outcome = self._collect()
        kind, value = self._outcome
        if kind == "error":
            raise value
        return value

    def cancel(self):
        """Stop the call and free its sandbox."""
        with self._lock:
            if self._outcome is None:
                self._outcome = (
                    "error",
                    RemoteError("capsid.Cancelled", f"{self.name} was cancelled"),
                )
                self._finish(True)

    def logs(self):
        """The call's output so far."""
        return self.cli.output("logs", self.name).decode(errors="replace")

    def _run(self, command):
        import subprocess

        try:
            self._ended = self.cli.stream(*command, timeout=self.timeout)
        except subprocess.TimeoutExpired:
            self._ended = None

    def _collect(self):
        if self._ended is None:
            self._finish(True)
            return "error", TimeoutError(
                f"{self.name} ran longer than {self.timeout} s"
            )
        status, stderr = self._ended
        try:
            return _decode(self.cli.output("result", self.name))
        except CliError as error:
            reason = stderr.strip().removeprefix("capsid: ") or f"exit status {status}"
            return "error", RemoteError(
                "capsid.NoResult", f"{self.name} posted no result ({reason}): {error}"
            )
        finally:
            # Removal takes up to a second under load and the caller needs only
            # the result, so it runs on; `app.run()` waits for it on exit.
            removal = threading.Thread(target=self._finish, args=(False,))
            removal.start()
            self._removals.append(removal)


class _Group:
    """A job group whose members are calls of one function, placed on workers."""

    def __init__(self, function, concurrency):
        app = function.app
        self.function = function
        self.cli = app.cli
        self.name = _name(app.name, function.__name__)
        self.cli.json("job-group", "create", self.name, "--concurrency", concurrency)
        self.members = []
        self._closed = False
        app._groups.append(self)

    def submit(self, bundles, environment):
        import tempfile

        member = _name(self.function.app.name, self.function.__name__)
        with tempfile.NamedTemporaryFile(
            "w", prefix="capsid-call-", suffix=".toml"
        ) as file:
            file.write(self._definition(member, bundles, environment))
            file.flush()
            self.cli.json("job-group", "submit", self.name, file.name)
        self.members.append(member)
        return member

    def inspect(self):
        inspection = self.cli.json("job-group", "inspect", self.name)
        return {member["name"]: member for member in inspection["members"]}

    def outcomes(self, order=True):
        """Yield each member's outcome as it finishes, in submission order if `order`."""
        import time

        pending = list(self.members)
        while pending:
            members = self.inspect()
            if order:
                ready = []
                while len(ready) < len(pending) and _finished(
                    members.get(pending[len(ready)])
                ):
                    ready.append(pending[len(ready)])
            else:
                ready = [name for name in pending if _finished(members.get(name))]
            for name in ready:
                pending.remove(name)
                yield self._collect(members[name])
            if pending:
                time.sleep(GROUP_POLL_SECONDS)

    def close(self):
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(CliError):
            self.cli.json("job-group", "cancel", self.name, timeout=STOP_TIMEOUT)
        with contextlib.suppress(CliError):
            self.cli.json("job-group", "rm", self.name, timeout=STOP_TIMEOUT)

    def _collect(self, member):
        state = member["run"]["state"]
        if member.get("instance") and member.get("attempt"):
            with contextlib.suppress(CliError):
                return _decode(
                    self.cli.output(
                        "result", member["instance"], "--attempt", member["attempt"]
                    )
                )
        return "error", RemoteError(
            "capsid.NoResult",
            f"{member['name']} posted no result: {json.dumps(state.get('result'))}",
        )

    def _definition(self, member, bundles, environment):
        return _job_definition(self.function, member, bundles, environment)


def _job_definition(function, name, bundles, environment, schedule=None):
    options = function.options
    app = function.app
    source = app._source(options)
    if source[0] == "--template":
        source_line = f"template = {json.dumps(source[1])}"
    else:
        source_line = f"image = {json.dumps(source[0])}"
    lines = [
        f"name = {json.dumps(name)}",
        'kind = "job"',
        source_line,
        f"egress = {json.dumps(options.egress)}",
        f"argv = {json.dumps(RUNNER)}",
        f"working_directory = {json.dumps(CODE)}",
        "[environment]",
        *(
            f"{json.dumps(k)} = {json.dumps(v)}"
            for k, v in {**options.environment, **environment}.items()
        ),
    ]
    for mount in bundles:
        identity, target = mount.rsplit(":", 1)
        lines += [
            "[[bundles]]",
            f"bundle = {json.dumps(identity)}",
            f"target = {json.dumps(target)}",
        ]
    lines += [
        "[resources]",
        f"vcpus = {options.cpus}",
        f"memory_mib = {options.memory_mib}",
        f"writable_mib = {options.writable_mib}",
    ]
    if app.cluster:
        lines += [
            "[placement]",
            'mode = "cluster"',
            "[placement.labels]",
            *(f"{json.dumps(k)} = {json.dumps(v)}" for k, v in app.labels.items()),
        ]
    lines += [
        "[job]",
        f'retry = "{"on_failure" if options.retries else "never"}"',
        f"max_attempts = {options.retries + 1}",
        "backoff_ms = 100",
    ]
    if options.timeout:
        lines.append(f"timeout_ms = {int(options.timeout * 1000)}")
    if schedule:
        lines.append(f"schedule = {json.dumps(schedule.pattern)}")
        lines.append(f"concurrency = {json.dumps(schedule.concurrency)}")
        if schedule.timezone:
            lines.append(f"timezone = {json.dumps(schedule.timezone)}")
    return "\n".join(lines) + "\n"


class Schedule:
    def __init__(self, pattern, timezone, concurrency):
        if concurrency not in ("skip", "queue", "replace"):
            raise ValueError("concurrency takes 'skip', 'queue', or 'replace'")
        self.pattern = pattern
        self.timezone = timezone
        self.concurrency = concurrency


class Endpoint:
    """A web endpoint declared with `@app.web`; `.url` is set once it is deployed."""

    def __init__(
        self, app, function, options, port, path, replicas, host_port, children
    ):
        self.app = app
        self.children = children
        self.function = function
        self.options = options
        self.port = port
        self.path = path
        self.replicas = replicas
        self.host_port = host_port
        self.url = None
        functools.update_wrapper(self, function)

    def __call__(self, *args, **kwargs):
        return self.function(*args, **kwargs)

    @property
    def workload(self):
        return _workload_stem(self.app.name, self.__name__)

    def _deploy(self):
        import tempfile

        # A redeploy keeps the port it published, so the URL stays the same.
        current = _published_url(self.app.cli, self.workload)
        host_port = (
            self.host_port
            or (current and int(current.rsplit(":", 1)[1]))
            or _free_port()
        )
        with tempfile.NamedTemporaryFile(
            "w", prefix="capsid-web-", suffix=".toml"
        ) as file:
            file.write(self._definition(host_port))
            file.flush()
            self.app.cli.json("deploy", file.name, timeout=DEPLOY_TIMEOUT)
        self.url = f"http://127.0.0.1:{host_port}"
        self._wait_answering()

    def _wait_answering(self):
        import urllib.error
        import urllib.request

        # A ready replica can come before the published port routes to it,
        # which a cluster controller does a moment later.
        deadline = time.monotonic() + DEPLOY_TIMEOUT
        while True:
            try:
                with urllib.request.urlopen(self.url + self.path, timeout=5):
                    return
            except urllib.error.HTTPError:
                return
            except OSError:
                if time.monotonic() > deadline:
                    raise
            time.sleep(ANSWER_INTERVAL)

    def _remove(self):
        if self.url is None:
            return
        with contextlib.suppress(CliError):
            self.app.cli.output("workload", "rm", self.workload, timeout=STOP_TIMEOUT)
        self.url = None

    def _definition(self, host_port):
        from capsid import bundle

        app, options = self.app, self.options
        source = app._source(options)
        if source[0] == "--template":
            source_line = f"template = {json.dumps(source[1])}"
        else:
            source_line = f"image = {json.dumps(source[0])}"
        _, reference = bundle.reference(self.function)
        environment = {
            **options.environment,
            "CAPSID_FUNCTION": reference,
            "CAPSID_SERVE": "1",
            "CAPSID_CODE_BUNDLE": app._code,
            "CAPSID_PYTHON": PYTHON,
            "PYTHONPATH": f"{CODE}/{bundle.SDK}:{CODE}",
            "PYTHONUNBUFFERED": "1",
        }
        lines = [
            f"name = {json.dumps(self.workload)}",
            'kind = "service"',
            source_line,
            f"replicas = {self.replicas}",
            f"egress = {json.dumps(options.egress)}",
            f"argv = {json.dumps(RUNNER)}",
            f"working_directory = {json.dumps(CODE)}",
            f"published_ports = {json.dumps([f'127.0.0.1:{host_port}:{self.port}'])}",
            "[environment]",
            *(f"{json.dumps(k)} = {json.dumps(v)}" for k, v in environment.items()),
            "[[bundles]]",
            f"bundle = {json.dumps(app._code)}",
            f"target = {json.dumps(CODE)}",
            "[resources]",
            f"vcpus = {options.cpus}",
            f"memory_mib = {options.memory_mib}",
            f"writable_mib = {options.writable_mib}",
            "[readiness]",
            'kind = "http"',
            f"port = {self.port}",
            f"path = {json.dumps(self.path)}",
        ]
        functions = [function.options for function in app.functions.values()]
        if self.children and functions:
            images = sorted({f.image for f in functions if not f.packages})
            templates = sorted({_template_name(f) for f in functions if f.packages})
            lines += [
                "[children]",
                f"max = {self.children}",
                f"vcpus = {self.children * max(f.cpus for f in functions)}",
                f"memory_mib = {self.children * max(f.memory_mib for f in functions)}",
                f"images = {json.dumps(images)}",
                f"templates = {json.dumps(templates)}",
            ]
        if app.cluster:
            # The controller publishes the port and routes to replicas on
            # workers that serve ingress.
            lines += [
                "[placement]",
                'mode = "cluster"',
                "[placement.labels]",
                *(f"{json.dumps(k)} = {json.dumps(v)}" for k, v in app.labels.items()),
            ]
        return "\n".join(lines) + "\n"


def _template_name(options):
    import hashlib

    # Named by what it holds, so a second run and a call from inside an
    # endpoint find the same template.
    key = json.dumps([options.image, PYTHON, list(options.packages)])
    return "py-" + hashlib.sha256(key.encode()).hexdigest()[:16]


def _workload_stem(app, function):
    stem = re.sub(r"[^a-z0-9-]+", "-", f"{app}-{function}".lower()).strip("-")
    return f"{stem[:63]}-" if not function else stem[:63]


def _exists(cli, workload):
    try:
        inspection = cli.json("workload", "inspect", workload)
    except CliError:
        return False
    return inspection["workload"]["state"]["kind"] == "active"


def _published_url(cli, workload):
    try:
        inspection = cli.json("workload", "inspect", workload)
    except CliError:
        return None
    if inspection["workload"]["state"]["kind"] != "active":
        return None
    ports = inspection["revision"]["spec"].get("published_ports", [])
    if not ports:
        return None
    address, host, _ = ports[0].split(":")
    return f"http://{address}:{host}"


def _free_port():
    import socket

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class ClusterCall:
    """One call started as a job group member; `.get()` waits for it."""

    def __init__(self, group):
        self.group = group
        self.name = group.members[0]
        self._outcome = None

    def get(self):
        """Wait for the call, with its output streamed here, and return its value."""
        if self._outcome is None:
            try:
                self._follow()
                self._outcome = next(self.group.outcomes())
            finally:
                self.group.close()
        kind, value = self._outcome
        if kind == "error":
            raise value
        return value

    def cancel(self):
        """Stop the call and remove its group."""
        if self._outcome is None:
            self._outcome = (
                "error",
                RemoteError("capsid.Cancelled", f"{self.name} was cancelled"),
            )
        self.group.close()

    def _follow(self):
        # Each attempt of the member writes its own log, so a rerun call
        # streams every attempt in turn.
        import subprocess
        import time

        timeout = self.group.function.options.timeout
        followed = set()
        while True:
            member = self.group.inspect().get(self.name)
            attempt = (member or {}).get("attempt")
            if (
                member
                and member.get("instance")
                and attempt
                and attempt not in followed
            ):
                followed.add(attempt)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    self.group.cli.stream(
                        "logs",
                        "--follow",
                        member["instance"],
                        "--attempt",
                        attempt,
                        timeout=timeout + STOP_TIMEOUT if timeout else None,
                    )
                continue
            if _finished(member):
                return
            time.sleep(GROUP_POLL_SECONDS)

    def logs(self):
        """The call's output so far."""
        instance = (self.group.inspect().get(self.name) or {}).get("instance")
        if not instance:
            return ""
        return self.group.cli.output("logs", instance).decode(errors="replace")


def _finished(member):
    return bool(member) and member["run"]["state"]["kind"] == "finished"


class _Unpickler(pickle.Unpickler):
    def find_class(self, module, name):
        # The runner loads the caller's script under this name.
        if module == "__capsid_main__":
            module = "__main__"
        return super().find_class(module, name)


def _in_sandbox(app):
    # The endpoint's sandbox imports the app module without running the app,
    # so its code bundle comes from the environment.
    return app._code is None and "CAPSID_CODE_BUNDLE" in os.environ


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


def _flags(flag, values):
    return [part for value in values for part in (flag, value)]


def _name(app, function):
    stem = re.sub(r"[^a-z0-9-]+", "-", f"{app}-{function}".lower()).strip("-")[:40]
    return f"{stem or 'call'}-{uuid.uuid4().hex[:12]}"
