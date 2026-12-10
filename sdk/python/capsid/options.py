"""How an app's functions map onto Capsid: their options, the paths that the host
and the sandbox share, and the names that the cluster has for them."""

import re
import sys
from typing import Any, NamedTuple

# The sandbox imports this module too, whenever the caller's module creates
# its `App`, and each standard module costs several times more there than on
# the host. Modules only the host needs are imported where they are used.

PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"
DEFAULT_IMAGE = f"docker.io/library/python:{PYTHON}-slim"
CODE = "/srv/capsid"
RUNNER = ["python3", "-m", "capsid.runner"]

ANSWER_INTERVAL = 0.2
STOP_TIMEOUT = 60
# How long a pull, or a step of an image, may take.
BUILD_TIMEOUT = 1800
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
DEPLOY_TIMEOUT = 600
# Seconds in which a sandbox that has to stop can finish its calls and clean up.
STOP_GRACE = 10.0

# A temporary app is gone this long after its program stopped without a word.
LEASE_SECONDS = 120
RENEW_SECONDS = 20

MAX_NAME = 63


class Options(NamedTuple):
    """What a sandbox has."""

    image: Any
    cpus: int
    memory_mib: int
    writable_mib: int
    egress: str
    environment: dict[str, str]
    secrets: dict[str, str]
    runtime: str
    gpu: str | None
    shm_mib: int | None
    datasets: dict[str, Any]
    tags: dict[str, str]
    priority: int | None

    @property
    def source(self):
        return self.image, self.runtime


class Running(NamedTuple):
    """How the calls of a function run."""

    timeout: float
    retries: int
    reuse: bool
    calls_per_sandbox: int
    target_calls: int | None
    warm: int
    max_sandboxes: int
    setup_timeout: float
    idle: float
    max_age: float | None
    stop_grace: float | None
    shared: bool
    max_parameter_sets: int = 8
    # The size of a batch, and how many seconds its first call waits.
    batch: tuple[int, float] | None = None


def _gpu(text):
    """`a100-40gb,a100-80gb:2`, as the CLI takes it, in the form that the API has."""
    kinds, _, count = text.partition(":")
    request: dict[str, Any] = {}
    if kinds != "any":
        request["kinds"] = kinds.split(",")
    if count:
        request["count"] = int(count)
    return request


def _deployed_name(app, function, run=None):
    """The cluster's name for a function or an endpoint, and for one of a temporary app."""
    stem = re.sub(r"[^a-z0-9-]+", "-", f"{app}-{function}".lower()).strip("-")
    if run is None:
        return stem[:MAX_NAME].rstrip("-")
    return f"{stem[: MAX_NAME - 1 - len(run)].rstrip('-')}-{run}"


def _published_url(cli, workload):
    from capsid.host import CliError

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
