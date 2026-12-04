"""Web endpoints: functions served over HTTP by a service of replicas."""

import contextlib
import functools
import json
import time

from capsid.host import CliError
from capsid.options import (
    ANSWER_INTERVAL,
    CODE,
    DEPLOY_TIMEOUT,
    PYTHON,
    RUNNER,
    STOP_TIMEOUT,
    _free_port,
    _published_url,
    _template_name,
    _workload_stem,
)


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
