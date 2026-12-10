"""Web endpoints: functions served over HTTP by a service of replicas."""

import contextlib
import functools
import json
import time

from capsid.options import (
    ANSWER_INTERVAL,
    DEPLOY_TIMEOUT,
    STOP_TIMEOUT,
    _deployed_name,
    _free_port,
    _published_url,
)


class Endpoint:
    """A web endpoint declared with `@app.web`; `.url` is set once it is deployed."""

    def __init__(self, app, function, options, port, path, replicas, host_port):
        self.app = app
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
        return _deployed_name(self.app.name, self.__name__)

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
        from capsid.host import CliError

        if self.url is None:
            return
        with contextlib.suppress(CliError):
            self.app.cli.output("workload", "rm", self.workload, timeout=STOP_TIMEOUT)
        self.url = None

    def _definition(self, host_port):
        launch = self.app._launch(self, {"CAPSID_SERVE": "1"})
        launch |= {
            "name": self.workload,
            "kind": "service",
            "replicas": self.replicas,
            "published_ports": [f"127.0.0.1:{host_port}:{self.port}"],
            "readiness": {"kind": "http", "port": self.port, "path": self.path},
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
