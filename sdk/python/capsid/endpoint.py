"""Web endpoints: functions served over HTTP by a service, at the address of a route."""

import contextlib
import functools
import json
import time

from capsid.options import (
    ANSWER_INTERVAL,
    ANSWER_TIMEOUT,
    DEPLOY_TIMEOUT,
    STOP_TIMEOUT,
    _deployed_name,
)

# Nothing is at the address yet, or the edge knows of no replica yet.
NOT_YET = (404, 503)


class Endpoint:
    """A web endpoint declared with `@app.endpoint`; `.url` is set once it is deployed."""

    def __init__(self, app, function, options, serving):
        self.app = app
        self.function = function
        self.options = options
        self.serving = serving
        self.url = None
        functools.update_wrapper(self, function)

    def __call__(self, *args, **kwargs):
        return self.function(*args, **kwargs)

    @property
    def workload(self):
        """The name of the service and of the route."""
        return _deployed_name(self.app.name, self.__name__)

    def _deploy(self):
        import tempfile

        from capsid.host import CliError

        with tempfile.NamedTemporaryFile(
            "w", prefix="capsid-endpoint-", suffix=".toml"
        ) as file:
            file.write(self._definition())
            file.flush()
            timeout = DEPLOY_TIMEOUT + self.serving.setup_timeout
            self.app.cli.json("deploy", file.name, timeout=timeout)
        route = self.app.cli.json("route", "put", self.workload, *self._route())
        self.url = route.get("url")
        if self.url is None:
            self._remove()
            raise CliError(
                "no edge serves the endpoint; start the daemon or a worker with "
                "`--edge ADDRESS`, such as `--edge 127.0.0.1:8080`"
            )
        self._wait_answering()

    def _route(self):
        serving = self.serving
        arguments = ["--service", self.workload, "--port", str(serving.port)]
        arguments += ["--concurrency", str(serving.concurrency)]
        if serving.host is not None:
            arguments += ["--host", serving.host]
        if serving.public:
            arguments.append("--public")
        return arguments

    def _wait_answering(self):
        """Wait until the edges know the route, which takes a moment."""
        import urllib.error
        import urllib.request

        # A request would start a replica of a service that sleeps.
        if self.serving.min == 0 and self.serving.public:
            return
        deadline = time.monotonic() + ANSWER_TIMEOUT
        while time.monotonic() < deadline:
            try:
                urllib.request.urlopen(self.url + self.serving.path, timeout=5).close()
                return
            except urllib.error.HTTPError as error:
                if error.code not in NOT_YET:
                    return
            except OSError:
                # The name may lead to the edge only from elsewhere.
                return
            time.sleep(ANSWER_INTERVAL)

    def _remove(self):
        from capsid.host import CliError

        for arguments in (
            ("route", "rm", self.workload),
            ("workload", "rm", self.workload),
        ):
            with contextlib.suppress(CliError):
                self.app.cli.output(*arguments, timeout=STOP_TIMEOUT)
        self.url = None

    def _definition(self):
        serving = self.serving
        launch = self.app._launch(self, {"CAPSID_SERVE": "1"})
        launch |= {
            "name": self.workload,
            "kind": "service",
            "replicas": serving.min,
            "exposed_ports": [serving.port],
            "readiness": {"kind": "http", "port": serving.port, "path": serving.path},
            "update": {"ready_timeout_ms": round(serving.setup_timeout * 1000)},
        }
        if serving.max > serving.min:
            launch["autoscale"] = {
                "min_replicas": serving.min,
                "max_replicas": serving.max,
                "source": {
                    "kind": "http",
                    "concurrency_per_replica": serving.concurrency,
                },
            }
        return "".join(f"{key} = {_toml(value)}\n" for key, value in launch.items())


def _toml(value):
    """A value in TOML, with tables inline."""
    if isinstance(value, dict):
        entries = (f"{json.dumps(key)} = {_toml(item)}" for key, item in value.items())
        return "{ " + ", ".join(entries) + " }"
    if isinstance(value, list):
        return "[" + ", ".join(map(_toml, value)) + "]"
    # JSON's strings, whole numbers, and booleans read the same in TOML.
    return json.dumps(value)
