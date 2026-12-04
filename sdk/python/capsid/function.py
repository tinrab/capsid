"""Functions an `App` declares, and the calls, job groups, and cluster calls
that run them."""

import base64
import contextlib
import functools
import json
import os
import pickle
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import TYPE_CHECKING, Any

from capsid.host import Cli, CliError
from capsid.options import (
    ARGUMENTS,
    CHILD_SLOT_INTERVAL,
    CHILD_SLOT_TIMEOUT,
    CLAIM_WAIT_SECONDS,
    CODE,
    DEPLOY_TIMEOUT,
    GROUP_POLL_SECONDS,
    LEASE_SECONDS,
    MAX_GROUP_CONCURRENCY,
    MAX_INLINE_ARGUMENTS,
    PYTHON,
    RUNNER,
    STOP_TIMEOUT,
    _exists,
    _flags,
    _in_sandbox,
    _name,
    _template_name,
    _workload_stem,
)
from capsid.remote import RemoteError, _decode, _finished
from capsid.schedule import Schedule

if TYPE_CHECKING:
    from capsid.app import App
    from capsid.options import Options


class Function:
    """A declared function: call it locally, or with `.remote`, `.spawn`, or `.map`."""

    __name__: str
    __qualname__: str

    def __init__(
        self,
        app: "App",
        function: Callable[..., Any],
        options: "Options",
        schedule: Schedule | None = None,
    ) -> None:
        self.app = app
        self.function = function
        self.options = options
        self.schedule = schedule
        functools.update_wrapper(self, function)

    @property
    def workload(self) -> str:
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

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.function(*args, **kwargs)

    def remote(self, *args: Any, **kwargs: Any) -> Any:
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

    def spawn(self, *args: Any, **kwargs: Any) -> "Call | ClusterCall":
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

    def map(
        self, inputs: Iterable[Any], *, concurrency: int = 8, order: bool = True
    ) -> Iterator[Any]:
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
                if error.category != "quota_exceeded" or time.monotonic() > deadline:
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

    def __init__(
        self,
        cli: Cli,
        name: str,
        command: Sequence[object],
        finish: Callable[[bool], None],
        timeout: float | None,
        removals: list[threading.Thread],
    ) -> None:
        self.cli = cli
        self.name = name
        self.timeout = timeout
        self._finish = finish
        self._removals = removals
        self._lock = threading.Lock()
        self._outcome: tuple[str, Any] | None = None
        self._ended: tuple[int, str] | None = None
        self._thread = threading.Thread(target=self._run, args=(command,), daemon=True)
        self._thread.start()

    def get(self) -> Any:
        """Wait for the call, with its output streamed here, and return its value."""
        self._thread.join()
        with self._lock:
            if self._outcome is None:
                self._outcome = self._collect()
        kind, value = self._outcome
        if kind == "error":
            raise value
        return value

    def cancel(self) -> None:
        """Stop the call and free its sandbox."""
        with self._lock:
            if self._outcome is None:
                self._outcome = (
                    "error",
                    RemoteError("capsid.Cancelled", f"{self.name} was cancelled"),
                )
                self._finish(True)

    def logs(self) -> str:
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


class ClusterCall:
    """One call started as a job group member; `.get()` waits for it."""

    def __init__(self, group: "_Group") -> None:
        self.group = group
        self.name = group.members[0]
        self._outcome: tuple[str, Any] | None = None

    def get(self) -> Any:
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

    def cancel(self) -> None:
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

    def logs(self) -> str:
        """The call's output so far."""
        instance = (self.group.inspect().get(self.name) or {}).get("instance")
        if not instance:
            return ""
        return self.group.cli.output("logs", instance).decode(errors="replace")
