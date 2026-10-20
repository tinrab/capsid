#!/usr/bin/env python3
"""Prove upload identities retain their instance across name reuse and restart."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from binary_metadata import describe
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--older",
        type=Path,
        help="optional executable built before upload target bindings",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-copy-id-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    binary_metadata = describe(session.cell, env=session.environment)
    worker_schema_version = binary_metadata["capabilities"]["state_versions"]["worker"]
    controller_schema_version = binary_metadata["capabilities"]["state_versions"][
        "controller"
    ]
    source, output = root / "source", root / "output"
    request, checks, clean = str(uuid.uuid4()), [], False
    report = {
        "binary_metadata": binary_metadata,
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_text()),
        "guest_assets": json.loads(args.assets.read_text()),
        "host_kernel": os.uname().release,
    }

    def run():
        session.command(
            "run",
            "-d",
            "--name",
            "hello",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        return session.inspect("hello")

    def cp(target="hello:/tmp/bound", expected=0, identity=request):
        result = session.execute(
            "cp", source, target, "--request-id", identity, "--json", expected=expected
        )
        return json.loads(result.stdout) if expected == 0 else result

    try:
        session.start()
        original = run()
        source.write_bytes(b"original\n")
        receipt = cp()
        session.command("exec", "hello", "--", "sh", "-c", "echo newer > /tmp/bound")
        session.crash_daemon()
        session.start()
        assert cp() == receipt
        assert session.command("exec", "hello", "--", "cat", "/tmp/bound") == "newer\n"
        checks.append(
            "original_instance_receipt_is_retained_across_controller_restart_without_replay"
        )

        assert "different" in cp("hello:/tmp/elsewhere", expected=1).stderr
        source.write_bytes(b"changed\n")
        assert "different" in cp(expected=1).stderr
        source.write_bytes(b"original\n")
        session.command("stop", "hello")
        assert cp() == receipt
        session.command("cp", "hello:/tmp/bound", output)
        assert output.read_bytes() == b"newer\n"
        checks.append(
            "same_id_binds_contents_and_destination_across_running_and_stopped_copy"
        )

        session.command("rm", "hello")
        replacement = run()
        assert replacement["id"] != original["id"]
        session.crash_daemon()
        session.start()
        rejected = cp(expected=1)
        assert "different instance" in rejected.stderr, rejected.stderr
        assert (
            session.command(
                "exec",
                "hello",
                "--",
                "sh",
                "-c",
                "test ! -e /tmp/bound; echo untouched",
            )
            == "untouched\n"
        )
        checks.append(
            "late_retry_cannot_overwrite_a_new_running_instance_that_reuses_the_name"
        )

        session.command("stop", "hello")
        assert "different instance" in cp(expected=1).stderr
        assert not list((root / "management").iterdir())
        cp(identity=str(uuid.uuid4()))
        session.command("cp", "hello:/tmp/bound", output)
        assert output.read_bytes() == source.read_bytes()
        checks.append(
            "late_retry_is_rejected_before_management_boot_but_a_fresh_request_can_copy"
        )
        session.command("rm", "hello")
        assert json.loads(session.command("ps", "--json")) == []
        if args.older is not None:
            session.stop_daemon()
            old = root / "test-bin/older-cell"
            shutil.copyfile(args.older, old)
            old.chmod(0o700)
            report["older_cell_sha256"] = digest(old)
            rejected = subprocess.run(
                [
                    str(old),
                    "--socket",
                    str(session.socket_path),
                    "daemon",
                    "--state-dir",
                    str(root),
                    "--diagnostic-unjailed",
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert (
                rejected.returncode == 1
                and f"unsupported database schema {worker_schema_version}"
                in rejected.stderr
            ), rejected.stderr
            isolated = root / "controller-only"
            isolated.mkdir(mode=0o700)
            with (
                sqlite3.connect(root / "controller.db") as source_db,
                sqlite3.connect(isolated / "controller.db") as copied_db,
            ):
                source_db.backup(copied_db)
            source_db.close()
            copied_db.close()
            rejected = subprocess.run(
                [
                    str(old),
                    "--socket",
                    str(isolated / "api.sock"),
                    "daemon",
                    "--state-dir",
                    str(isolated),
                    "--diagnostic-unjailed",
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert (
                rejected.returncode == 1
                and f"unsupported database schema {controller_schema_version}"
                in rejected.stderr
            ), rejected.stderr
            session.start()
            assert session.health()
            checks.append(
                "older_controller_cannot_bypass_upload_bindings_after_schema_upgrade"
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
    print(f"PASS: {len(checks)} real-VM copy identity checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report any acceptance failure
        traceback.print_exc()
        sys.exit(1)
