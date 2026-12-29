"""How an app's functions map onto Capsid: their options, the paths that the host
and the sandbox share, and the names that the cluster has for them."""

import json
import re
import sys
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any, NamedTuple, TypedDict

if TYPE_CHECKING:
    from capsidpy.dataset import Dataset
    from capsidpy.image import Image

# The sandbox imports this module too, whenever the caller's module creates
# its `App`, and each standard module costs several times more there than on
# the host. Modules only the host needs are imported where they are used.

PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"
DEFAULT_IMAGE = f"docker.io/library/python:{PYTHON}-slim"
CODE = "/srv/capsid"
RUNNER = ["python3", "-m", "capsidpy.runner"]

ANSWER_INTERVAL = 0.2
ANSWER_TIMEOUT = 30
STOP_TIMEOUT = 60
# How long a temporary durable class waits for its keys' sandboxes to stop.
REMOVE_TIMEOUT = 120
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
LEASE_TTL = 120
RENEW_INTERVAL = 20

MAX_NAME = 63


class SandboxOptions(TypedDict, total=False):
    """What `function`, `cls`, `durable`, and `endpoint` all take for their sandboxes."""

    image: "str | Image | None"
    cpus: int
    memory_mib: int
    writable_mib: int
    runtime: str | None
    egress: str | None
    allow_hosts: Iterable[str]
    brokers: Mapping[str, str] | None
    env: Mapping[str, str] | None


class ServiceOptions(SandboxOptions, total=False):
    """What `function`, `cls`, and `endpoint` take beside, which durable classes lack."""

    gpu: str | None
    shm_mib: int | None
    datasets: "Mapping[str, str | Dataset] | None"
    secrets: Mapping[str, str] | None
    tags: Mapping[str, str] | None
    priority: int | None


class CallOptions(ServiceOptions, total=False):
    """What `function` and `cls` take beside, for how calls run."""

    timeout: float
    retries: int
    calls_per_sandbox: int
    target_calls: int | None
    setup_timeout: float
    idle: float
    max_age: float | None
    stop_grace: float | None
    batch: int | None
    batch_wait: float
    warm: int
    max_sandboxes: int
    shared: bool
    snapshot: bool


class Options(NamedTuple):
    """What a sandbox has."""

    image: "Image"
    # The usual one if `None`, which the deployment asks for.
    runtime: str | None
    cpus: int = 1
    memory_mib: int = 512
    writable_mib: int = 2048
    egress: str | None = None
    allow_hosts: Iterable[str] = ()
    brokers: Mapping[str, str] | None = None
    env: Mapping[str, str] | None = None
    gpu: str | None = None
    shm_mib: int | None = None
    datasets: "Mapping[str, str | Dataset] | None" = None
    secrets: Mapping[str, str] | None = None
    tags: Mapping[str, str] | None = None
    priority: int | None = None


class Running(NamedTuple):
    """How the calls of a function run."""

    timeout: float = 300
    retries: int = 0
    reuse: bool = False
    calls_per_sandbox: int = 1
    target_calls: int | None = None
    setup_timeout: float = 300
    idle: float = 60
    max_age: float | None = None
    stop_grace: float | None = None
    # The size of a batch, and how many seconds its first call waits.
    batch: int | None = None
    batch_wait: float = 0.1
    warm: int = 0
    max_sandboxes: int = 32
    shared: bool = False
    snapshot: bool = False
    max_parameter_sets: int = 8


def _known(declares: str, given: Mapping[str, Any], options: Any) -> None:
    """Refuse options that aren't in the `TypedDict`, as a signature would."""
    for name in given:
        if name not in options.__optional_keys__:
            raise TypeError(f"{declares}() takes no option {name!r}")


def _egress(options):
    """What a sandbox may reach, in the form that the API has."""
    hosts, brokers = list(options.allow_hosts), dict(options.brokers or {})
    if not hosts and not brokers:
        return options.egress or "none"
    if hosts and options.egress is not None:
        raise ValueError("take either egress or allow_hosts")
    public = options.egress == "public"
    return {"allow": {"public": public, "hosts": hosts, "brokers": brokers}}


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
    ready_timeout: float


class Keeping(NamedTuple):
    """How the sandboxes of a durable class run."""

    storage_mib: int
    idle: float
    ready_timeout: float
    shards: int | None
    name: str | None
