#!/usr/bin/env python3
"""Pull a pinned public registry image through the product CLI and run it in KVM.

Separate from deterministic registry regression tests. Requires public network
access and does not use the acquisition example or manual image import.
"""

import argparse
import json
import os
import shutil
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--reference", required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if "@sha256:" not in args.reference:
        parser.error("select a public image by pinned SHA-256 digest")
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-pb-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, timings = [], {}
    clean, pulled = False, None
    try:
        session.start()
        started = time.monotonic()
        pulled = json.loads(
            session.command(
                "pull", args.reference, "--request-id", str(uuid.uuid4()), "--json"
            )
        )
        timings["cold_pull_seconds"] = time.monotonic() - started
        assert pulled["selection"]["root"] == args.reference.split("@", 1)[1]
        checks.append("public_registry_reference_acquired_and_prepared_by_daemon")
        catalog = json.loads(session.command("image", "inspect", args.reference))
        assert (
            catalog["preparation"]["state"]["image"]["manifest"]
            == pulled["selection"]["manifest"]
        )
        checks.append("public_image_inspection_preserves_selected_manifest_digest")
        for name in ("first", "cached"):
            started = time.monotonic()
            assert (
                session.command(
                    "run",
                    "--name",
                    name,
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    64,
                    "--entrypoint",
                    "",
                    args.reference,
                    "--",
                    "/bin/echo",
                    "registry-works",
                )
                == "registry-works\n"
            )
            timings[f"{name}_run_seconds"] = time.monotonic() - started
            assert (
                session.inspect(name)["creation_input"]["manifest"]
                == pulled["selection"]["manifest"]
            )
            session.command("rm", name)
            if name == "first":
                session.stop_daemon()
                session.start()
        checks += [
            "public_image_runs_in_real_microvm",
            "prepared_public_image_runs_after_daemon_restart",
        ]
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append("public_pull_sources_and_prepared_artifacts_can_be_collected")
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "pull": pulled,
            "timings_seconds": timings,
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
                f"state retained at {root}; confirm VM termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS: public daemon pull, image inspection, real VM execution, cached run, and collection"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
