#!/usr/bin/env python3
"""Verify workspace catalogue receipts and quota-volume provisioning with real KVM.

This checks accepted intent, not completed workspace materialization or routing.
The storage application is a trusted fixture, not the workspace service.
"""

import json
import shutil
import uuid

from acceptance_arguments import WORKSPACE_IMAGE, suite_parser
from acceptance_process import process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from guest_images import digest
from node_observer import NodeObserver


def assert_pending_replay(actual, expected):
    """Accepted allocation and lifecycle stay fixed while diagnostics may advance."""
    actual, expected = dict(actual), dict(expected)
    message = actual.pop("blocked")
    expected.pop("blocked")
    assert isinstance(message, str) and 0 < len(message.encode()) <= 1024, message
    assert actual == expected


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
        "capsid-catalogue-",
        scope="local real-KVM quota volume and controller catalogue only; no workspace service or mount routing",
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

        session.start()
        session.import_image(args.workspace_image, "workspace")
        session.execute(
            "volume",
            "create",
            "invalid",
            "--size",
            "32MiB",
            "--filesystem",
            "ext4_quota",
            expected=FAILURE,
        )
        assert session.json("volume", "ls") == []
        volume = session.json(
            "volume",
            "create",
            "data",
            "--size",
            "128MiB",
            "--filesystem",
            "ext4_quota",
        )
        assert volume["spec"]["filesystem"] == "ext4_quota"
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
        report.check(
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
        workspace = session.json(*command)
        assert workspace["state"] == {"kind": "creating"} and workspace["blocked"]
        assert (
            workspace["storage"] == storage["id"]
            and workspace["volume"] == volume["id"]
        )
        assert_pending_replay(session.json(*command), workspace)
        inspection = session.json("workspace", "inspect", "result")
        assert_pending_replay(inspection["workspace"], workspace)
        assert inspection["attachments"] == []
        report.check(
            "workspace create and inspect preserve accepted identity without claiming storage materialization"
        )

        session.crash_daemon()
        session.start()
        assert_pending_replay(session.json(*command), workspace)
        assert json.loads(status_path.read_bytes())["runtime"][
            "process"
        ] == original and process(original)
        report.check(
            "controller crash preserves catalogue receipts and the original live storage VM"
        )

        deletion = str(uuid.uuid4())
        removing = session.json("workspace", "rm", "result", "--request-id", deletion)
        assert removing["state"] == {"kind": "deleting", "request": deletion}
        assert_pending_replay(
            session.json("workspace", "rm", "result", "--request-id", deletion),
            removing,
        )
        assert session.json(*command)["id"] == workspace["id"]
        info = session.json("volume", "inspect", "data")
        assert info["workspaces"] == [workspace["id"]]
        session.command("stop", "storage")
        session.wait(lambda: not process(original), timeout=15)
        session.execute("rm", "storage", expected=FAILURE)
        session.execute("volume", "rm", "data", expected=FAILURE)
        assert not process(original)
        report.check(
            "pending workspace deletion protects the storage job and backing volume after VM shutdown"
        )
        report["workspace"] = removing
        report.succeed()
        print(f"PASS: {len(report['checks'])} workspace catalogue checks")


if __name__ == "__main__":
    main()
