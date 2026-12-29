"""Web endpoints: functions served over HTTP by a service, at the address of a route."""

import contextlib
import functools
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from capsidpy.errors import CapsidError
from capsidpy.guest import _milliseconds
from capsidpy.options import (
    ANSWER_INTERVAL,
    ANSWER_TIMEOUT,
    DEPLOY_TIMEOUT,
    STOP_TIMEOUT,
    Options,
    Serving,
    _deployed_name,
    _document,
)

if TYPE_CHECKING:
    from capsidpy.app import App

# Nothing is at the address yet, or the edge knows of no replica yet.
NOT_YET = (404, 503)


class Endpoint:
    """A web endpoint declared with `@app.endpoint`; `.url` is set once it is deployed."""

    __name__: str
    __qualname__: str

    def __init__(
        self,
        app: "App",
        function: Callable[..., Any],
        options: Options,
        serving: Serving,
    ) -> None:
        self.app = app
        self.function = function
        self.options = options
        self.serving = serving
        self.url: str | None = None
        functools.update_wrapper(self, function)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.function(*args, **kwargs)

    @property
    def workload(self) -> str:
        """The name of the service and of the route."""
        return _deployed_name(self.app.name, self.__name__, self.app._run)

    def _deploy(self):
        import tempfile

        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", prefix="capsid-endpoint-", suffix=".toml"
        ) as file:
            file.write(self._definition())
            file.flush()
            timeout = DEPLOY_TIMEOUT + self.serving.ready_timeout
            self.app.cli.json("deploy", file.name, timeout=timeout)
        route = self.app.cli.json("route", "put", self.workload, *self._route())
        self.url = route.get("url")
        if self.url is None:
            self._remove()
            raise RuntimeError(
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
            arguments += ["--access", "public"]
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
        for arguments in (
            ("route", "rm", self.workload),
            ("workload", "rm", self.workload),
        ):
            with contextlib.suppress(CapsidError):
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
            "update": {"ready_timeout_ms": _milliseconds(serving.ready_timeout)},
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
        return _document(launch)
