#!/usr/bin/env python3
"""Qualify CLI-driven storage materialization and deletion with a real storage VM."""

import json
import shutil
import uuid
from pathlib import Path

import scratch
from acceptance_arguments import WORKSPACE, suite_parser
from acceptance_process import process
from acceptance_report import Report
from cli_session import CliSession
from guest_images import digest
from host_prerequisites import block, prerequisites
from node_observer import NodeObserver


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", prepared=WORKSPACE
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-ws-control-", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    observer = NodeObserver(session)
    report = Report(
        args.report_dir,
        capsid=session.capsid,
        scope="controller/CLI storage RPCs on one local worker; client mounts and remote worker routing remain separate",
        prepared_sha256=digest(args.prepared),
        cleanup_errors=[],
    )

    def workspace(target):
        return session.json("workspace", "inspect", target)["workspace"]

    def wait_workspace(target, state):
        return session.wait(
            lambda: (
                value
                if (value := workspace(target))["state"]["kind"] == state
                else None
            ),
            timeout=20,
        )

    checked = report.checked

    try:
        session.start()
        session.command(
            "volume", "create", "data", "--size", "128MiB", "--filesystem", "ext4_quota"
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
            "/bin/capsid-workspace",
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
        accepted = session.json(*command)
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
        replay = session.json(*command)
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
        removing = session.json(
            "workspace", "rm", ready["id"], "--request-id", deletion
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
        assert session.json(*command) == removed
        checked(
            "replacement storage execution resumes deletion without resurrecting the old creation"
        )
        second = session.json("workspace", "create", "result", "--storage", "storage")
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
        report.succeed()
    except BaseException as error:
        report["error"] = repr(error)
        raise
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for instance in session.json("ps"):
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
            report.fail()
            report["state_root"] = str(root)
        else:
            shutil.rmtree(root)
            report["state_root"] = None
        report.save()
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
