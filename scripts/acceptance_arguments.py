"""Command-line options and fixture defaults shared by every acceptance suite.

Every default points at what `just fixtures` and `just build` produce, so a suite
runs with only `--report-dir`, the way `test_all.py` runs it.
"""

import argparse
import sys
from pathlib import Path

from acceptance_suite import REPO

# The Python SDK, for this module and for every suite that imports it.
sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

CAPSID = REPO / "target/debug/capsid"
ASSETS = REPO / "fixtures/builder/builder.json"
LAYOUT = REPO / "fixtures/oci/hello"
IDENTITY_LAYOUT = REPO / "fixtures/oci/identity"
PRIVATE_LAYOUT = REPO / "fixtures/oci/private-network"
POSTGRES_LAYOUT = REPO / "fixtures/oci/postgres"
# The long-running fixture application as an OCI archive, which a daemon
# imports and prepares with its own guest assets.
APP = REPO / "fixtures/oci/app.oci.tar"
# The readiness probe of the fixture application, which writes /ready.
APP_READINESS = ("--readiness-file", "/ready")
# Prepared images for suites that boot Firecracker without a daemon; their
# kernel and runtime disk are the guest asset bundle's.
HELLO = REPO / "fixtures/hello/prepared.json"
PYTHON_LAYOUT = REPO / "fixtures/oci/python"
LEDGER_IMAGE = REPO / "fixtures/oci/ledger.oci.tar"
CRAWLER_IMAGE = REPO / "fixtures/oci/crawler.oci.tar"
DATABASE_IMAGE = REPO / "fixtures/oci/database.oci.tar"
S3_CLIENTS = REPO / "fixtures/s3-clients"
WORKSPACE = REPO / "fixtures/workspace/prepared.json"
SSHFS = REPO / "fixtures/workspace-sshfs/prepared.json"
WORKSPACE_IMAGE = REPO / "fixtures/workspace/application.oci.tar"
WHEEL = REPO / "fixtures/wheels/six-1.17.0-py2.py3-none-any.whl"
EGRESS_PROXY = REPO / "target/debug/examples/egress_proxy"

DOCKER_SOCKET = Path("/var/run/docker.sock")
RUNTIMES = ("firecracker", "gvisor", "docker")


def path(value):
    """A path that stays the same wherever a command runs."""
    return Path(value).resolve()


OPTIONS = {
    "capsid": {"type": path, "default": CAPSID},
    "assets": {"type": path, "default": ASSETS},
    "layout": {"type": path, "default": LAYOUT},
    "app": {"type": path, "default": APP},
    "wheel": {"type": path, "default": WHEEL},
    "docker-socket": {"type": path, "default": DOCKER_SOCKET},
    "runtime": {"choices": RUNTIMES, "default": "firecracker"},
    "image": {
        "default": DEFAULT_IMAGE,
        "help": "the image of Python that sandboxes run, pulled from its registry",
    },
    "cluster": {
        "action": "store_true",
        "help": "run a controller with workers of their own instead of one daemon",
    },
}


def suite_parser(description, *names, **paths):
    """An argument parser with a required `--report-dir` and the named options.

    `names` select entries of `OPTIONS`; each keyword adds a path option with
    that default, such as `python_layout=PYTHON_LAYOUT` for `--python-layout`.
    """
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--report-dir", type=path, required=True)
    for name in names:
        parser.add_argument(f"--{name}", **OPTIONS[name])
    for name, default in paths.items():
        parser.add_argument(f"--{name.replace('_', '-')}", type=path, default=default)
    return parser
