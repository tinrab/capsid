#!/usr/bin/env python3
"""Check a workspace's life on one worker through the CLI: accepted requests that
wait for storage, their replays, and the files and volume behind them.

Mounts in client sandboxes are `test_workspace_workflow.py`'s.
"""

import json
import uuid

from acceptance_arguments import WORKSPACE_IMAGE, suite_parser
from acceptance_process import process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession
from node_observer import NodeObserver

# The service starts only once `/state/serve` exists, so that a request can be
# seen while it waits. The file stays through a restart of the sandbox.
STORAGE = (
    "until test -e /state/serve; do /bin/busybox sleep 0.1; done; "
    "exec /bin/capsid-workspace serve /storage /bin/sftp-server"
)


def pending(record):
    """A workspace without its message about what it waits for, which may change
    while the rest stays."""
    message = record["blocked"]
    assert isinstance(message, str) and 0 < len(message.encode()) <= 1024, record
    return {key: value for key, value in record.items() if key != "blocked"}


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", workspace_image=WORKSPACE_IMAGE
    ).parse_args()
    with suite(args, free_disk_gib=23) as report:
        root = report.state()
        session = CliSession(args.capsid, root, report.directory, args.assets)
        observer = NodeObserver(session)
        report.defer(observer.close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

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

        def running_vm(instance):
            path = root / "attempts" / instance["attempt"] / "status.json"
            return json.loads(path.read_bytes())["runtime"]["process"]

        session.start()
        session.import_image(args.workspace_image, "workspace")
        quota = ("--filesystem", "ext4_quota")
        session.execute(
            *("volume", "create", "small", "--size", "32MiB", *quota), expected=FAILURE
        )
        assert session.json("volume", "ls") == []
        volume = session.json("volume", "create", "data", "--size", "128MiB", *quota)
        report.check(
            "a quota volume too small for its metadata is refused",
            volume["spec"]["filesystem"] == "ext4_quota",
        )
        session.command(
            *("run", "-d", "--name", "storage", "--memory-mib", 512),
            *("--mount", "volume=data,target=/storage"),
            *("workspace", "--", "/bin/sh", "-c", STORAGE),
        )
        storage = session.inspect("storage")
        original = running_vm(storage)
        request = str(uuid.uuid4())
        create = (
            *("workspace", "create", "result", "--storage", "storage"),
            *("--request-id", request),
        )
        accepted = session.json(*create)
        assert accepted["state"] == {"kind": "creating"}, accepted
        assert accepted["storage"] == storage["id"], accepted
        assert accepted["volume"] == volume["id"], accepted
        assert pending(session.json(*create)) == pending(accepted)
        inspection = session.json("workspace", "inspect", "result")
        assert inspection["attachments"] == [], inspection
        report.check(
            "a workspace whose storage doesn't answer is reported as creating",
            pending(inspection["workspace"]) == pending(accepted),
        )
        session.crash_daemon()
        session.start()
        assert pending(session.json(*create)) == pending(accepted)
        report.check(
            "a creation that waits survives a crash of the controller",
            process(original) and running_vm(storage) == original,
        )

        session.command("exec", "storage", "--", "touch", "/state/serve")
        ready = wait_workspace(accepted["id"], "ready")
        assert ready["blocked"] is None, ready
        path = f"/storage/workspaces/{ready['id']}/data"
        owner = session.command(
            "exec", "storage", "--", "/bin/busybox", "stat", "-c", "%u", path
        )
        report.check(
            "a workspace is ready once its directory exists under its own user ID",
            owner.strip() == str(ready["uid"]),
        )
        session.command(
            "exec", "storage", "--", "/bin/sh", "-c", f"echo retained > {path}/result"
        )
        session.crash_daemon()
        session.start()
        assert session.json(*create) == ready
        assert process(original) and running_vm(storage) == original
        report.check(
            "a crash of the controller keeps the storage VM, its files, and the creation's receipt",
            session.command("exec", "storage", "--", "cat", f"{path}/result")
            == "retained\n",
        )

        session.command("stop", "storage")
        session.wait(lambda: not process(original), timeout=15)
        deletion = str(uuid.uuid4())
        remove = ("workspace", "rm", ready["id"], "--request-id", deletion)
        removing = session.json(*remove)
        assert removing["state"] == {"kind": "deleting", "request_id": deletion}
        assert pending(session.json(*remove)) == pending(removing)
        assert session.json(*create)["id"] == ready["id"]
        assert session.json("volume", "inspect", "data")["workspaces"] == [ready["id"]]
        session.execute("rm", "storage", expected=FAILURE)
        session.execute("volume", "rm", "--yes", "data", expected=FAILURE)
        report.check(
            "a deletion waits for stopped storage, whose sandbox and volume can't be removed meanwhile",
            workspace(ready["id"])["state"]["kind"] == "deleting",
        )

        session.command("start", "storage")
        removed = wait_workspace(ready["id"], "removed")
        replacement = session.inspect("storage")
        assert replacement["attempt"] != storage["attempt"]
        assert removed["state"] == {"kind": "removed", "request_id": deletion}
        session.command("exec", "storage", "--", "/bin/sh", "-c", f"test ! -e {path}")
        report.check(
            "restarted storage finishes the deletion, and a replayed creation doesn't undo it",
            session.json(*create) == removed,
        )
        second = session.json("workspace", "create", "result", "--storage", "storage")
        second = wait_workspace(second["id"], "ready")
        assert second["id"] != ready["id"]
        report.check(
            "a workspace that reuses a name gets a user ID of its own",
            second["uid"] > ready["uid"],
        )
        session.command("workspace", "rm", second["id"])
        wait_workspace(second["id"], "removed")
        restarted = running_vm(replacement)
        session.command("stop", "storage")
        session.wait(lambda: not process(restarted), timeout=15)
        session.command("rm", "storage")
        session.command("volume", "rm", "--yes", "data")
        report.check("storage without workspaces can be removed with its volume")
        report.succeed()


if __name__ == "__main__":
    main()
