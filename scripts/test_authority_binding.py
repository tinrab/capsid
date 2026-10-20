#!/usr/bin/env python3
"""Refuse an old controller snapshot when independently bound authority is missing."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import traceback
import uuid
from contextlib import closing
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path, help="override the packaged executable")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(
        scratch.mkdtemp(prefix="cell-authority-binding-", default_dir="/var/tmp")
    )
    node, state, legacy = root / "node", root / "state", root / "legacy.db"
    state.mkdir(mode=0o700)
    unpack(args.archive.resolve(), node)
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    session = CliSession(
        args.cell.resolve() if args.cell else node / "bin/cell",
        state,
        args.report_dir,
        True,
        node / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(session)
    report = {
        "result": "failed",
        "checks": [],
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "state_root": str(root),
        "cell_override": args.cell is not None,
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    try:
        session.start()
        session.stop_daemon()
        with (
            closing(sqlite3.connect(state / "controller.db")) as source,
            closing(sqlite3.connect(legacy)) as destination,
        ):
            source.backup(destination)
            destination.execute("PRAGMA journal_mode=DELETE")
            destination.execute("DROP TABLE controller_authority_cursor")
            destination.execute("PRAGMA user_version=24")
            destination.commit()
        session.start()
        request = str(uuid.uuid4())
        volume = json.loads(
            session.command(
                "volume",
                "create",
                "retained",
                "--size",
                "32MiB",
                "--request-id",
                request,
                "--json",
            )
        )
        session.stop_daemon()
        inventory = subprocess.run(
            [str(session.cell), "recovery", "inspect", "--state-dir", str(state)],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
            env=session.environment,
        )
        assert json.loads(inventory.stdout)["quiescent"]
        report.update(accepted_request=request, accepted_volume=volume)
        backing = state / "volumes" / volume["id"] / "data.ext4"
        original_data = digest(backing)
        saved_authority = root / "accepted-authority.db"
        with (
            closing(sqlite3.connect(state / "controller.db.authority")) as source,
            closing(sqlite3.connect(saved_authority)) as destination,
        ):
            source.backup(destination)
            destination.execute("PRAGMA journal_mode=DELETE")
        with (
            closing(sqlite3.connect(legacy)) as source,
            closing(sqlite3.connect(state / "controller.db")) as destination,
        ):
            source.backup(destination)
        for suffix in ("", "-wal", "-shm"):
            (state / ("controller.db.authority" + suffix)).unlink(missing_ok=True)
        before = digest(state / "controller.db")
        try:
            session.start()
        except RuntimeError:
            assert "bound controller authority" in session.daemon_logs[-1].read_text()
        else:
            with closing(
                sqlite3.connect(
                    (state / "controller.db").as_uri() + "?mode=ro", uri=True
                )
            ) as database:
                report["accepted_request_missing_after_bootstrap"] = (
                    database.execute(
                        "SELECT count(*) FROM volume_requests WHERE request=?",
                        (request,),
                    ).fetchone()[0]
                    == 0
                )
            report["replacement_journal_created"] = (
                state / "controller.db.authority"
            ).exists()
            raise AssertionError(
                "older projection and lost journal silently replaced accepted volume history"
            )
        assert digest(state / "controller.db") == before
        assert not (state / "controller.db.authority").exists()
        report["checks"] = [
            "legacy_projection_and_lost_journal_refused_before_database_migration",
            "accepted_history_is_not_replaced_by_a_fresh_authority",
        ]
        shutil.copyfile(saved_authority, state / "controller.db.authority")
        session.start()
        replayed = json.loads(
            session.command(
                "volume",
                "create",
                "retained",
                "--size",
                "32MiB",
                "--request-id",
                request,
                "--json",
            )
        )
        assert replayed["id"] == volume["id"] and digest(backing) == original_data
        report["checks"].append(
            "restoring_original_authority_recovers_the_accepted_request_and_unchanged_volume"
        )
        session.command("volume", "rm", "retained")
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - keep regression and cleanup evidence
        report["error"] = traceback.format_exc()
    finally:
        session.stop_daemon()
        report["processes"] = observer.stop()
        if any(process(p) for p in report["processes"]):
            report["result"] = "failed"
        else:
            shutil.rmtree(root)
            report["state_removed"] = True
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    if report["result"] != "pass":
        print(report.get("error", "owned process remains"))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
