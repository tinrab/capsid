"""How an app's functions map onto Capsid: their options, the paths and limits
the host and the sandbox share, workload names, and lookups through the CLI."""

import json
import os
import re
import sys
import uuid

from capsid.host import CliError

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
# Each step of a package build: booting the builder, pip, and the commit.
BUILD_TIMEOUT = 420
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


def _image_name(options):
    return _package_image_name(options) if options.packages else options.image


def _package_image_name(options):
    import hashlib

    # Named by what it holds, so a second run and a call from inside an
    # endpoint find the same image.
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


def _in_sandbox(app):
    # The endpoint's sandbox imports the app module without running the app,
    # so its code bundle comes from the environment.
    return app._code is None and "CAPSID_CODE_BUNDLE" in os.environ


def _placement(labels):
    if not labels:
        return []
    return [
        "[placement.labels]",
        *(f"{json.dumps(k)} = {json.dumps(v)}" for k, v in labels.items()),
    ]


def _flags(flag, values):
    return [part for value in values for part in (flag, value)]


def _name(app, function):
    stem = re.sub(r"[^a-z0-9-]+", "-", f"{app}-{function}".lower()).strip("-")[:40]
    return f"{stem or 'call'}-{uuid.uuid4().hex[:12]}"
