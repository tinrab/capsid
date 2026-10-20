#!/usr/bin/env python3
"""Acquire a pinned registry image with the native reader, then import and run it.

This development check feeds the existing local-import CLI. Use smoke_pull.py to
exercise product pull commands and durable daemon acquisition jobs.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reader", type=Path, default=REPO / "target/debug/examples/fetch"
    )
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--reference", required=True)
    parser.add_argument("--expect", default="registry-works\n")
    parser.add_argument("--insecure-registry", action="append", default=[])
    parser.add_argument("--ca", type=Path, action="append", default=[])
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("argv", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, exist_ok=False, parents=True)
    root = Path(scratch.mkdtemp(prefix="cell-rg-", default_dir="/var/tmp"))
    state = root / "node"
    state.mkdir(mode=0o700)
    session = CliSession(
        args.cell, state, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    reader = root / "fetch"
    shutil.copyfile(args.reader, reader)
    reader.chmod(0o700)
    clean, checks, timings = False, [], {}
    resolution, imported = None, None
    argv = args.argv[1:] if args.argv[:1] == ["--"] else args.argv
    argv = argv or ["/bin/echo", "registry-works"]
    try:
        command = [
            str(reader),
            args.reference,
            "--plan-out",
            str(root / "resolution.json"),
            "--layout",
            str(root / "layout"),
        ]
        for authority in args.insecure_registry:
            command += ["--insecure-registry", authority]
        for ca in args.ca:
            command += ["--ca", str(ca)]
        started = time.monotonic()
        fetched = subprocess.run(command, capture_output=True, text=True, timeout=200)
        assert fetched.returncode == 0, fetched.stderr
        timings["registry_acquisition"] = time.monotonic() - started
        resolution = json.loads(fetched.stdout)
        if "@" in args.reference:
            assert resolution["root"]["digest"] == args.reference.split("@", 1)[1]
        checks.append("native_reader_acquires_verified_registry_content")
        session.start()
        started = time.monotonic()
        session.command("image", "import", root / "layout", "--name", "registry-smoke")
        timings["local_import_and_conversion"] = time.monotonic() - started
        imported = json.loads(session.command("image", "inspect", "registry-smoke"))
        assert (
            imported["preparation"]["state"]["image"]["manifest"]
            == resolution["manifest"]["digest"]
        )
        checks.append("builder_preserves_selected_registry_manifest_identity")
        for name in ("first", "cached"):
            started = time.monotonic()
            output = session.command(
                "run",
                "--name",
                name,
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "--entrypoint",
                "",
                "registry-smoke",
                "--",
                *argv,
            )
            timings[f"{name}_run"] = time.monotonic() - started
            assert output == args.expect, output
            instance = session.inspect(name)
            assert (
                instance["creation_input"]["manifest"]
                == resolution["manifest"]["digest"]
            )
            session.command("rm", name)
            if name == "first":
                session.stop_daemon()
                session.start()
        checks += [
            "registry_application_runs_in_real_microvm",
            "cached_application_runs_after_daemon_restart",
        ]
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append("registry_image_and_instance_resources_can_be_reclaimed")
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "reference": args.reference,
            "resolution": resolution,
            "image": imported,
            "timings_seconds": timings,
            "reader_sha256": digest(reader),
            "cell_sha256": digest(session.cell),
            "host_kernel": os.uname().release,
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm builder and instance termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS: registry acquisition, existing import pipeline, real VM execution, cached run, and cleanup"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
