"""Pull a pinned Python image through a disposable daemon and keep its prepared disks."""

import argparse
import shutil
import sys
import tempfile
from pathlib import Path

from cli_session import CliSession
from smoke import prerequisites
from test_templates import terminal

REFERENCE = "docker.io/library/python@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--reference", default=REFERENCE)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    if args.output.exists():
        parser.error(f"{args.output} already exists")
    root = Path(tempfile.mkdtemp(prefix="pf", dir="/var/tmp"))
    logs = root / "logs"
    logs.mkdir()
    session = CliSession(
        args.capsid.resolve(),
        root,
        logs,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    try:
        session.start()
        session.command("pull", args.reference, "--json", timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)
        [image] = [path for path in (root / "images").iterdir() if path.is_dir()]
        shutil.copytree(image, args.output)
    finally:
        session.stop_daemon()
    shutil.rmtree(root)
    print(args.output / "prepared.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
