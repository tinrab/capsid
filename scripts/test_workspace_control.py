#!/usr/bin/env python3
"""Qualify CLI-driven storage materialization and deletion with a real storage VM."""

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
        scratch.mkdtemp(prefix="cell-workspace-control-", default_dir="/var/tmp")
    )
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    report = {
        "result": "failed",
        "scope": "controller/CLI storage RPCs on one local worker; client mounts and remote worker routing remain separate",
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared_sha256": digest(args.prepared),
        "checks": [],
        "cleanup_errors": [],
    }

    def workspace(target):
        return json.loads(session.command("workspace", "inspect", target))["workspace"]

    def wait_workspace(target, state):
        return session.wait(
            lambda: (
                value
                if (value := workspace(target))["state"]["kind"] == state
                else None
            ),
            timeout=20,
        )

    def checked(message):
        report["checks"].append(message)
        print(f"PASS: {message}", flush=True)

    try:
        session.start()
        session.command(
            "volume", "create", "data", "--size", "128MiB", "--filesystem", "ext4-quota"
        )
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
            "--",
            "/bin/cell-workspace",
            "serve",
            "/storage",
            "/dev/vdd",
            "/bin/sftp-server",
        )
        storage = session.inspect("storage")
        status_path = root / "attempts" / storage["attempt"] / "status.json"
        original = json.loads(status_path.read_bytes())["runtime"]["process"]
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
        accepted = json.loads(session.command(*command))
        ready = wait_workspace(accepted["id"], "ready")
        assert ready["id"] == accepted["id"] and ready["blocked"] is None
        path = f"/storage/workspaces/{ready['id']}/data"
        assert session.command(
            "exec", "storage", "--", "/bin/busybox", "stat", "-c", "%u", path
        ).strip() == str(ready["uid"])
        session.command(
            "exec", "storage", "--", "/bin/sh", "-c", f"echo retained > {path}/result"
        )
        checked(
            "CLI creation becomes ready only after matching storage materialization"
        )
        session.crash_daemon()
        session.start()
        replay = json.loads(session.command(*command))
        assert replay == ready
        assert (
            process(original)
            and json.loads(status_path.read_bytes())["runtime"]["process"] == original
        )
        assert (
            session.command("exec", "storage", "--", "cat", f"{path}/result")
            == "retained\n"
        )
        checked(
            "controller crash preserves the storage VM, materialized identity, and original receipt"
        )
        session.command("stop", "storage")
        session.wait(lambda: not process(original), timeout=15)
        session.execute("rm", "storage", expected=1)
        session.execute("volume", "rm", "data", expected=1)
        deletion = str(uuid.uuid4())
        removing = json.loads(
            session.command("workspace", "rm", ready["id"], "--request-id", deletion)
        )
        assert removing["state"] == {"kind": "deleting", "request": deletion}
        assert workspace(ready["id"])["state"]["kind"] == "deleting"
        checked(
            "stopped storage leaves deletion pending and keeps the backing volume protected"
        )
        session.command("start", "storage")
        removed = wait_workspace(ready["id"], "removed")
        replacement = session.inspect("storage")
        assert replacement["attempt"] != storage["attempt"]
        assert removed["state"] == {"kind": "removed", "request": deletion}
        session.command("exec", "storage", "--", "/bin/sh", "-c", f"test ! -e {path}")
        assert json.loads(session.command(*command)) == removed
        checked(
            "replacement storage execution resumes deletion without resurrecting the old creation"
        )
        second = json.loads(
            session.command("workspace", "create", "result", "--storage", "storage")
        )
        second = wait_workspace(second["id"], "ready")
        assert second["id"] != ready["id"] and second["uid"] > ready["uid"]
        session.command("workspace", "rm", second["id"])
        wait_workspace(second["id"], "removed")
        replacement_process = json.loads(
            (root / "attempts" / replacement["attempt"] / "status.json").read_bytes()
        )["runtime"]["process"]
        session.command("stop", "storage")
        session.wait(lambda: not process(replacement_process), timeout=15)
        session.command("rm", "storage")
        session.command("volume", "rm", "data")
        checked(
            "explicit deletion releases storage references; name reuse preserves UID lineage"
        )
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = repr(error)
        raise
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
            except Exception as error:
                report["cleanup_errors"].append(repr(error))
        try:
            session.stop_daemon()
            identities = observer.stop()
            report["process_identities"] = identities
            report["live_processes"] = [
                identity for identity in identities if process(identity)
            ]
            assert not report["live_processes"], report["live_processes"]
        except Exception as error:
            report["cleanup_errors"].append(repr(error))
        if report["cleanup_errors"]:
            report["result"] = "failed"
            report["state_root"] = str(root)
        else:
            shutil.rmtree(root)
            report["state_root"] = None
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
