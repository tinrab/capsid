#!/usr/bin/env python3
"""Verify quota failure after real builder completion, then recover with more space."""

import argparse
import json
import shutil
import sys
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
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-cache-image-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        cache_limit_mib=128,
    )
    clean, checks, evidence = False, [], {}

    def image():
        return json.loads(session.command("image", "inspect", "hello"))["preparation"]

    try:
        session.start()
        identifier = str(uuid.uuid4())
        failed = session.execute(
            "image",
            "import",
            args.archive,
            "--name",
            "hello",
            "--request-id",
            identifier,
            expected=1,
        )
        assert "cache quota exhausted" in failed.stderr, failed.stderr
        job = session.wait(
            lambda: (
                job
                if (job := image())["state"]["kind"] == "failed"
                and job["cleanup"] == "resources_removed"
                else None
            ),
            timeout=10,
        )
        serial = bytes(
            json.loads((root / "preparations" / job["id"] / "serial.json").read_text())[
                "bytes"
            ]
        ).decode(errors="replace")
        assert "CELL_BUILDER_COMMITTED" in serial, serial
        assert list((root / "images").iterdir()) == []
        assert not list((root / "conversions").glob("*/ready.json"))
        usage = json.loads(session.command("image", "usage", "--json"))
        expected = ((args.archive.stat().st_size + 4095) // 4096) * 4096
        assert usage["used_bytes"] == expected and usage["reserved_bytes"] == 0, usage
        evidence["after_quota_failure"] = usage
        assert session.health()
        checks += [
            "completed_builder_fails_publication_before_overcommitting_quota",
            "failed_publication_does_not_publish_partial_image_or_conversion",
            "failure_releases_reservation_and_builder_resources",
        ]
        session.stop_daemon()
        session.cache_limit_mib = 256
        session.start()
        retry = session.execute(
            "image",
            "import",
            args.archive,
            "--name",
            "hello",
            "--request-id",
            identifier,
            expected=1,
        )
        assert "cache quota exhausted" in retry.stderr and image()["id"] == job["id"]
        session.command("image", "import", args.archive, "--name", "hello")
        assert image()["id"] != job["id"] and image()["state"]["kind"] == "ready"
        assert (
            session.command(
                "run",
                "--name",
                "recovered",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "hello",
            )
            == "works\n"
        )
        session.command("rm", "recovered")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert (
            usage["limit_bytes"] == 256 * 1024 * 1024
            and usage["used_bytes"] <= usage["limit_bytes"]
            and usage["reserved_bytes"] == 0
        ), usage
        evidence["after_successful_retry"] = usage
        checks += [
            "quota_change_preserves_original_failed_request",
            "fresh_import_and_real_vm_run_succeed_after_limit_increase",
        ]
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        clean = True
    finally:
        session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "evidence": evidence,
            "cell_sha256": digest(session.cell),
            "archive_sha256": digest(args.archive),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm builders and VMMs have stopped before removal",
                file=sys.stderr,
            )
    print(
        "PASS: real builder quota failure, complete cleanup, explicit retry, and real VM execution"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
