#!/usr/bin/env python3
"""Upgrade a live legacy VM and recover its upload receipt through management."""

import argparse
import json
import os
import shutil
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-copy-upgrade-", default_dir="/var/tmp"))
    session = CliSession(
        args.older, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    current = root / "test-bin/current-cell"
    shutil.copyfile(args.cell, current)
    current.chmod(0o700)
    checks, clean = [], False
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(current),
        "older_cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_text()),
        "guest_assets": json.loads(args.assets.read_text()),
        "host_kernel": os.uname().release,
    }
    source, output, request = root / "source", root / "output", str(uuid.uuid4())

    def upload(expected=0, identity=request):
        result = session.execute(
            "cp",
            source,
            "legacy:/tmp/data",
            "--request-id",
            identity,
            "--json",
            expected=expected,
        )
        return json.loads(result.stdout) if expected == 0 else result

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "legacy",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        original = session.inspect("legacy")
        before = json.loads(
            (root / "attempts" / original["attempt"] / "status.json").read_bytes()
        )
        source.write_bytes(b"original input\n")
        receipt = upload()
        session.command(
            "exec", "legacy", "--", "sh", "-c", "echo application-update > /tmp/data"
        )
        assert (
            session.command(
                "exec", "legacy", "--", "cat", "/sys/block/vdc/queue/write_cache"
            ).strip()
            == "write through"
        )
        session.crash_daemon()
        session.cell = current
        session.start()
        assert process(before["vmm"]["process"])
        assert session.inspect("legacy")["attempt"] == original["attempt"]
        session.command("cp", "legacy:/tmp/data", output)
        assert output.read_bytes() == b"application-update\n"
        checks.append("daemon_upgrade_preserves_the_legacy_vmm_and_allows_downloads")

        rejected = upload(expected=1)
        assert "legacy disk cache mode" in rejected.stderr, rejected.stderr
        assert (
            session.command("exec", "legacy", "--", "cat", "/tmp/data")
            == "application-update\n"
        )
        checks.append(
            "legacy_running_upload_is_rejected_before_mutation_when_guest_flushes_are_unavailable"
        )

        session.command("stop", "legacy")
        assert not process(before["vmm"]["process"])
        assert upload() == receipt
        session.command("cp", "legacy:/tmp/data", output)
        assert output.read_bytes() == b"application-update\n"
        checks.append(
            "cold_management_guest_retrieves_the_legacy_receipt_without_replaying_the_upload"
        )

        session.command("cp", "legacy:/sys/block/vdc/queue/write_cache", output)
        assert output.read_text().strip() == "write back"
        checks.append(
            "management_guest_negotiates_real_writeback_even_for_an_instance_from_the_old_host"
        )
        source.write_bytes(b"new confirmed value\n")
        upload(identity=str(uuid.uuid4()))
        session.command("cp", "legacy:/tmp/data", output)
        assert output.read_bytes() == source.read_bytes()
        assert session.inspect("legacy")["observed"]["kind"] == "stopped"
        session.command("rm", "legacy")
        assert json.loads(session.command("ps", "--json")) == []
        checks.append(
            "new_stopped_upload_completes_and_instance_removal_collects_owned_resources"
        )
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["state_root"] = None if clean else str(root)
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm all VMMs stopped before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} real-VM copy upgrade checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report any acceptance failure
        traceback.print_exc()
        sys.exit(1)
