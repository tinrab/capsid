#!/usr/bin/env python3
"""Qualify CLI-driven storage materialization and deletion with a real storage VM."""

import json
import shutil
import uuid

from acceptance_arguments import WORKSPACE_IMAGE, suite_parser
from acceptance_process import process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from guest_images import digest
from node_observer import NodeObserver


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "diagnostic-unjailed",
        workspace_image=WORKSPACE_IMAGE,
    )
    args = parser.parse_args()
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    with suite(
        args,
        "capsid-ws-control-",
        scope="controller/CLI storage RPCs on one local worker; client mounts and remote worker routing remain separate",
        workspace_image_sha256=digest(args.workspace_image),
    ) as report:
        root = report.root
        session = CliSession(
            args.capsid, root, report.directory, args.diagnostic_unjailed, args.assets
        )
        observer = NodeObserver(session)

        @report.defer
        def stop_processes():
            identities = observer.stop()
            report["process_identities"] = identities
            report["live_processes"] = [
                identity for identity in identities if process(identity)
            ]
            assert not report["live_processes"], report["live_processes"]

        report.defer(session.stop_daemon)

        @report.defer
        def stop_instances():
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("ps"):
                    session.command("stop", instance["id"])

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

        session.start()
        session.import_image(args.workspace_image, "workspace")
        session.command(
            "volume", "create", "data", "--size", "128MiB", "--filesystem", "ext4_quota"
        )
        session.command(
            "run",
            "-d",
            "--name",
            "storage",
            "workspace",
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
        report.check(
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
        report.check(
            "controller crash preserves the storage VM, materialized identity, and original receipt"
        )
        session.command("stop", "storage")
        session.wait(lambda: not process(original), timeout=15)
        session.execute("rm", "storage", expected=FAILURE)
        session.execute("volume", "rm", "data", expected=FAILURE)
        deletion = str(uuid.uuid4())
        removing = session.json(
            "workspace", "rm", ready["id"], "--request-id", deletion
        )
        assert removing["state"] == {"kind": "deleting", "request": deletion}
        assert workspace(ready["id"])["state"]["kind"] == "deleting"
        report.check(
            "stopped storage leaves deletion pending and keeps the backing volume protected"
        )
        session.command("start", "storage")
        removed = wait_workspace(ready["id"], "removed")
        replacement = session.inspect("storage")
        assert replacement["attempt"] != storage["attempt"]
        assert removed["state"] == {"kind": "removed", "request": deletion}
        session.command("exec", "storage", "--", "/bin/sh", "-c", f"test ! -e {path}")
        assert session.json(*command) == removed
        report.check(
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
        report.check(
            "explicit deletion releases storage references; name reuse preserves UID lineage"
        )
        report.succeed()


if __name__ == "__main__":
    main()
