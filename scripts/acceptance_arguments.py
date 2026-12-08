"""Command-line options and fixture defaults shared by every acceptance suite.

Every default points at what `just fixtures` and `just build` produce, so a suite
runs with only `--report-dir`, the way `test_all.py` runs it.
"""

import argparse
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CAPSID = REPO / "target/debug/capsid"
ASSETS = REPO / "fixtures/builder/builder.json"
LAYOUT = REPO / "fixtures/oci/hello"
PRIVATE_LAYOUT = REPO / "fixtures/oci/private-network"
POSTGRES_LAYOUT = REPO / "fixtures/oci/postgres"
HELLO = REPO / "fixtures/hello/prepared.json"
PYTHON_LAYOUT = REPO / "fixtures/oci/python"
WORKSPACE = REPO / "fixtures/workspace/prepared.json"
SSHFS = REPO / "fixtures/workspace-sshfs/prepared.json"
WHEEL = REPO / "fixtures/wheels/six-1.17.0-py2.py3-none-any.whl"
ISOLATE = REPO / "fixtures/isolate"
PROBE = REPO / "target/debug/examples/worker_intent_probe"
EGRESS_PROXY = REPO / "target/debug/examples/egress_proxy"

OPTIONS = {
    "capsid": {"type": Path, "default": CAPSID},
    "assets": {"type": Path, "default": ASSETS},
    "layout": {"type": Path, "default": LAYOUT},
    "prepared": {"type": Path, "default": HELLO},
    "wheel": {"type": Path, "default": WHEEL},
    "diagnostic-unjailed": {"action": "store_true"},
}


def suite_parser(description, *names, **paths):
    """An argument parser with a required `--report-dir` and the named options.

    `names` select entries of `OPTIONS`; each keyword adds a path option with
    that default, such as `python_layout=PYTHON_LAYOUT` for `--python-layout`.
    """
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--report-dir", type=Path, required=True)
    for name in names:
        parser.add_argument(f"--{name}", **OPTIONS[name])
    for name, default in paths.items():
        parser.add_argument(f"--{name.replace('_', '-')}", type=Path, default=default)
    return parser
