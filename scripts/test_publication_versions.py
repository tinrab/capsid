#!/usr/bin/env python3
"""Check older-daemon network capabilities and controller schema downgrade guards."""

import argparse
import json
import shutil
import sqlite3
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from binary_metadata import describe
from cli_session import CliSession
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--older-schema", type=int, default=3)
    parser.add_argument(
        "--capability", choices=("tcp", "egress", "skip"), default="tcp"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-pv-", default_dir="/var/tmp"))
    session = CliSession(args.older, root, args.report_dir, True)
    old = session.cell
    current = root / "new-bin/cell"
    current.parent.mkdir(mode=0o700)
    shutil.copyfile(args.cell, current)
    current.chmod(0o700)
    binary_metadata = describe(current, env=session.environment)
    worker_schema_version = binary_metadata["capabilities"]["state_versions"]["worker"]
    controller_schema_version = binary_metadata["capabilities"]["state_versions"][
        "controller"
    ]
    report = {
        "binary_metadata": binary_metadata,
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(current),
        "older_sha256": digest(old),
    }
    checks, clean = report["checks"], False

    def schema():
        with sqlite3.connect(root / "controller.db") as connection:
            return connection.execute("PRAGMA user_version").fetchone()[0]

    try:
        session.start()
        assert schema() == args.older_schema
        options = (
            ["--egress", "public"]
            if args.capability == "egress"
            else ["--egress", "none", "-p", "8080:80"]
        )
        message = (
            "daemon does not support public egress"
            if args.capability == "egress"
            else "daemon does not support TCP publications"
        )
        if args.capability != "skip":
            result = subprocess.run(
                [
                    str(current),
                    "--socket",
                    str(session.socket_path),
                    "run",
                    *options,
                    "missing-image",
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert result.returncode == 1 and message in result.stderr, result.stderr
        assert session.command("ps", "--json").strip() == "[]"
        assert session.command("image", "ls", "--json").strip() == "[]"
        with sqlite3.connect(root / "controller.db") as connection:
            assert (
                connection.execute("SELECT COUNT(*) FROM run_intents").fetchone()[0]
                == 0
            )
        if args.capability != "skip":
            checks.append(
                "new_client_rejects_old_daemon_before_acquisition_or_creation"
            )
        session.stop_daemon()
        session.cell = current
        session.start()
        assert schema() == controller_schema_version
        checks.append(
            f"schema_{args.older_schema}_controller_upgrades_to_{controller_schema_version}"
            if args.older_schema != controller_schema_version
            else f"controller_schema_{controller_schema_version}_is_preserved"
        )
        with sqlite3.connect(root / "worker.db") as connection:
            assert (
                connection.execute("PRAGMA user_version").fetchone()[0]
                == worker_schema_version
            )
        checks.append(f"worker_1_upgrades_to_{worker_schema_version}")
        session.stop_daemon()
        result = subprocess.run(
            [
                str(old),
                "--socket",
                str(session.socket_path),
                "daemon",
                "--state-dir",
                str(root),
                "--diagnostic-unjailed",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert (
            result.returncode == 1
            and f"unsupported database schema {worker_schema_version}" in result.stderr
        ), result.stderr
        assert schema() == controller_schema_version
        report["downgrade_stderr"] = result.stderr
        checks.append(f"actual_older_executable_refuses_worker_{worker_schema_version}")
        if args.older_schema < controller_schema_version:
            isolated = root / "controller-downgrade"
            isolated.mkdir(mode=0o700)
            with (
                sqlite3.connect(root / "controller.db") as source,
                sqlite3.connect(isolated / "controller.db") as target,
            ):
                source.backup(target)
            result = subprocess.run(
                [
                    str(old),
                    "--socket",
                    str(isolated / "api.sock"),
                    "daemon",
                    "--state-dir",
                    str(isolated),
                    "--diagnostic-unjailed",
                ],
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert (
                result.returncode == 1
                and f"unsupported database schema {controller_schema_version}"
                in result.stderr
            ), result.stderr
            report["controller_downgrade_stderr"] = result.stderr
            checks.append(
                f"actual_older_executable_separately_refuses_controller_{controller_schema_version}"
            )
        session.start()
        assert session.health()
        checks.append("current_daemon_reopens_after_rejected_downgrade")
        clean = True
        report["result"] = "pass"
    finally:
        session.stop_daemon()
        report["state_root"] = str(root) if not clean else None
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"state retained at {root}", file=sys.stderr)
    print(f"PASS: {len(checks)} publication capability and schema checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
