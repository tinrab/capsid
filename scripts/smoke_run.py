#!/usr/bin/env python3
"""Run a missing pinned public image with one CLI command, then reuse it offline."""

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
from cli_session import CliSession, UnixHTTP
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
    root = Path(scratch.mkdtemp(prefix="cell-cr-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, timings = [], {}
    clean, selected, instance = False, None, None
    try:
        session.start()
        for name, policy in (("cold", "missing"), ("offline", "never")):
            started = time.monotonic()
            result = session.execute(
                "run",
                "--name",
                name,
                "--request-id",
                str(uuid.uuid4()),
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "--entrypoint",
                "",
                "--pull",
                policy,
                args.reference,
                "--",
                "/bin/echo",
                "registry-works",
            )
            timings[f"{name}_run_seconds"] = time.monotonic() - started
            assert result.stdout == "registry-works\n", result
            observed = session.inspect(name)
            assert observed["creation_input"]["run"]["image"] == args.reference
            if name == "cold":
                instance = observed
                catalog = json.loads(
                    session.command("image", "inspect", args.reference)
                )
                assert (
                    catalog["preparation"]["state"]["image"]["manifest"]
                    == observed["creation_input"]["manifest"]
                )
                connection = UnixHTTP(session.socket_path)
                try:
                    connection.request(
                        "GET",
                        f"/v1/image-pulls/{catalog['preparation']['request']['request_id']}",
                    )
                    response = connection.getresponse()
                    selected = json.loads(response.read())
                    assert response.status == 200
                finally:
                    connection.close()
                assert selected["selection"]["root"] == args.reference.split("@", 1)[1]
                assert (
                    selected["selection"]["manifest"]
                    == observed["creation_input"]["manifest"]
                )
                checks += [
                    "one_cli_command_acquires_and_runs_missing_public_image_in_real_microvm",
                    "selected_public_root_and_manifest_are_pinned_on_the_creation",
                ]
            else:
                assert (
                    observed["creation_input"]["manifest"]
                    == instance["creation_input"]["manifest"]
                )
                checks.append(
                    "cached_public_image_runs_with_never_policy_after_daemon_restart"
                )
            session.command("rm", name)
            if name == "cold":
                session.stop_daemon()
                session.start()
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append("completed_cold_creation_and_source_cache_can_be_collected")
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for active in json.loads(session.command("ps", "--json")):
                    session.command("stop", active["id"])
                    session.command("rm", active["id"])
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
            "selection": selected,
            "instance": instance,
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
        "PASS: one-command public image acquisition and execution, offline reuse, and collection"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
