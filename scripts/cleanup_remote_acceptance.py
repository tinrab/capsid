#!/usr/bin/env python3
"""Retry only the owned server cleanup recorded by installed-node acceptance."""

import argparse
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

from release_bundle import digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = json.loads(args.report.read_bytes())
    output = args.report.with_name(args.report.stem + ".cleanup.json")
    if output.exists():
        receipt = json.loads(output.read_bytes())
        if (
            receipt.get("report_sha256") == digest(args.report)
            and receipt.get("removed") is True
            and receipt.get("all_processes_ended") is True
        ):
            print(json.dumps({"removed": True, "already_confirmed": True}))
            return 0
    previous = report.get("remote_cleanup", {})
    if previous.get("removed") and previous.get("all_processes_ended"):
        print(json.dumps({"removed": True, "already_confirmed": True}))
        return 0
    if report.get("node_mutations_started") is False:
        print(json.dumps({"removed": True, "no_node_mutations": True}))
        return 0
    if report.get("node_mutations_started") is not True:
        raise ValueError("report does not establish node ownership")
    root = Path(report["state_root"]).resolve(strict=True)
    metadata = root.stat()
    if metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
        raise ValueError("retained client directory must be privately owned")
    client, probe = root / "client-bin/cell", args.report.parent / "probe.py"
    if (
        digest(client) != report["cell_sha256"]
        or digest(probe) != report["node_probe_sha256"]
    ):
        raise ValueError("retained client or probe identity mismatch")
    command = shlex.join(
        [
            "python3",
            "-c",
            probe.read_text(),
            "cleanup",
            report["token"],
            report["archive_sha256"],
            "{}",
        ]
    )
    environment = dict(
        os.environ, PATH=str(root / "client-bin"), CELL_CONFIG_DIR=str(root / "config")
    )
    result = subprocess.run(
        [str(client), "--context", "server", "ssh", "--", command],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        env=environment,
        timeout=180,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    cleanup = json.loads(result.stdout)
    if not cleanup.get("removed") or not cleanup.get("all_processes_ended"):
        raise RuntimeError(
            "server state is absent without a process-termination receipt; inspect the retained report"
        )
    cleanup["report_sha256"] = digest(args.report)
    output.write_text(json.dumps(cleanup, sort_keys=True, indent=2) + "\n")
    print(json.dumps({"removed": True, "receipt": str(output)}))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (
        OSError,
        ValueError,
        KeyError,
        RuntimeError,
        subprocess.SubprocessError,
    ) as error:
        print(f"remote acceptance cleanup: {error}", file=sys.stderr)
        sys.exit(1)
