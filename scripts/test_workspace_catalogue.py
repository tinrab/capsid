#!/usr/bin/env python3
"""Verify workspace catalogue receipts and quota-volume provisioning with real KVM.

This checks accepted intent, not completed workspace materialization or routing.
The storage application is a trusted fixture, not the workspace service.
"""

import argparse
import json
import shutil
import sys
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def assert_pending_replay(actual, expected):
    """Accepted allocation and lifecycle stay fixed while diagnostics may advance."""
    actual, expected = dict(actual), dict(expected)
    message = actual.pop("blocked")
    expected.pop("blocked")
    assert isinstance(message, str) and 0 < len(message.encode()) <= 1024, message
    assert actual == expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(
        scratch.mkdtemp(prefix="cell-workspace-catalogue-", default_dir="/var/tmp")
    )
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    report = {
        "result": "failed",
        "scope": "local real-KVM quota volume and controller catalogue only; no workspace service or mount routing",
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_bytes()),
        "checks": [],
        "cleanup_errors": [],
    }

    def checked(name):
        report["checks"].append(name)
        print(f"PASS: {name}", flush=True)

    try:
        session.start()
        session.execute(
            "volume",
            "create",
            "invalid",
            "--size",
            "32MiB",
            "--filesystem",
            "ext4-quota",
            expected=1,
        )
        assert json.loads(session.command("volume", "ls", "--json")) == []
        volume = json.loads(
            session.command(
                "volume",
                "create",
                "data",
                "--size",
                "128MiB",
                "--filesystem",
                "ext4-quota",
                "--json",
            )
        )
        assert volume["spec"]["filesystem"] == "ext4-quota"
        session.command(
            "run",
            "-d",
            "--name",
            "storage",
            "--prepared",
            args.prepared,
            "--memory-mib",
            512,
            "--mount",
            "volume=data,target=/storage",
        )
        storage = session.inspect("storage")
        status_path = root / "attempts" / storage["attempt"] / "status.json"
        original = json.loads(status_path.read_bytes())["runtime"]["process"]
        assert (
            session.command(
                "exec",
                "storage",
                "--",
                "/bin/workspace-probe",
                "quota-status",
                "/dev/vdd",
            )
            == "0 0\n"
        )
        checked(
            "quota volume is formatted through the CLI and kernel accounting is active in its owning VM"
        )

        request = str(uuid.uuid4())
        command = (
            "workspace",
            "create",
            "result",
            "--storage",
            "storage",
            "--request-id",
            request,
        )
        workspace = json.loads(session.command(*command))
        assert workspace["state"] == {"kind": "creating"} and workspace["blocked"]
        assert (
            workspace["storage"] == storage["id"]
            and workspace["volume"] == volume["id"]
        )
        assert_pending_replay(json.loads(session.command(*command)), workspace)
        inspection = json.loads(session.command("workspace", "inspect", "result"))
        assert_pending_replay(inspection["workspace"], workspace)
        assert inspection["attachments"] == []
        checked(
            "workspace create and inspect preserve accepted identity without claiming storage materialization"
        )

        session.crash_daemon()
        session.start()
        assert_pending_replay(json.loads(session.command(*command)), workspace)
        assert json.loads(status_path.read_bytes())["runtime"][
            "process"
        ] == original and process(original)
        checked(
            "controller crash preserves catalogue receipts and the original live storage VM"
        )

        deletion = str(uuid.uuid4())
        removing = json.loads(
            session.command("workspace", "rm", "result", "--request-id", deletion)
        )
        assert removing["state"] == {"kind": "deleting", "request": deletion}
        assert_pending_replay(
            json.loads(
                session.command("workspace", "rm", "result", "--request-id", deletion)
            ),
            removing,
        )
        assert json.loads(session.command(*command))["id"] == workspace["id"]
        info = json.loads(session.command("volume", "inspect", "data"))
        assert info["workspaces"] == [workspace["id"]]
        session.command("stop", "storage")
        session.wait(lambda: not process(original), timeout=15)
        session.execute("rm", "storage", expected=1)
        session.execute("volume", "rm", "data", expected=1)
        assert not process(original)
        checked(
            "pending workspace deletion protects the storage job and backing volume after VM shutdown"
        )
        report["workspace"] = removing
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = str(error) or repr(error)
        raise
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
            except Exception as error:
                report["cleanup_errors"].append(str(error))
        try:
            session.stop_daemon()
            identities = observer.stop()
            report["process_identities"] = identities
            report["live_processes"] = [
                identity for identity in identities if process(identity)
            ]
            assert not report["live_processes"], report["live_processes"]
        except Exception as error:
            report["cleanup_errors"].append(str(error))
        if report["cleanup_errors"]:
            report["result"] = "failed"
            report["state_root"] = str(root)
        else:
            # Only this disposable test state is discarded, after confirming
            # process termination. This is not a production workspace delete.
            shutil.rmtree(root)
            report["state_root"] = None
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    print(f"PASS: {len(report['checks'])} workspace catalogue checks")
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
