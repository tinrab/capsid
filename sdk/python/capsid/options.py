"""How an app's functions map onto Capsid: their options, the paths that the host
and the sandbox share, and the names that the cluster has for them."""

import json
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
ANSWER_TIMEOUT = 30
STOP_TIMEOUT = 60
# How long a temporary durable class waits for its keys' sandboxes to stop.
REMOVE_SECONDS = 120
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
# Matches `capsid_model::durable::MAX_CLASS_NAME_LEN`.
MAX_CLASS_NAME = 50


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
    snapshot: bool = False


def _gpu(text):
    """`a100-40gb,a100-80gb:2`, as the CLI takes it, in the form that the API has."""
    kinds, _, count = text.partition(":")
    request: dict[str, Any] = {}
    if kinds != "any":
        request["kinds"] = kinds.split(",")
    if count:
        request["count"] = int(count)
    return request


def _deployed_name(app, function, run=None, limit=MAX_NAME):
    """The cluster's name for a function or an endpoint, and for one of a temporary app.

    Without an `app`, the name is `function`'s alone.
    """
    whole = function if app is None else f"{app}-{function}"
    stem = re.sub(r"[^a-z0-9-]+", "-", whole.lower()).strip("-")
    if run is None:
        return stem[:limit].rstrip("-")
    return f"{stem[: limit - 1 - len(run)].rstrip('-')}-{run}"


def _toml(value):
    """A value in TOML, with tables inline."""
    if isinstance(value, dict):
        entries = (f"{_toml(key)} = {_toml(item)}" for key, item in value.items())
        return "{ " + ", ".join(entries) + " }"
    if isinstance(value, list):
        return "[" + ", ".join(map(_toml, value)) + "]"
    # JSON's strings, whole numbers, and booleans read the same in TOML, short
    # of the surrogate pairs that escape a character past U+FFFF.
    return json.dumps(value, ensure_ascii=False)


def _document(table):
    """The lines of a TOML table."""
    return "".join(f"{key} = {_toml(value)}\n" for key, value in table.items())


class Serving(NamedTuple):
    """How an endpoint is served."""

    port: int
    path: str
    host: str | None
    public: bool
    min: int
    max: int
    concurrency: int
    setup_timeout: float


class Keeping(NamedTuple):
    """How the sandboxes of a durable class run."""

    storage_mib: int
    idle: float
    ready_timeout: float
    shards: int | None
    name: str | None
