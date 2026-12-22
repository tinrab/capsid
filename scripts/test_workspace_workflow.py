#!/usr/bin/env python3
"""Qualify CLI-owned workspace grants, data routes, and mounts in three real VMs."""

import json
import socket
import struct
import uuid

from acceptance_arguments import WORKSPACE_IMAGE, suite_parser
from acceptance_process import process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, fault_injection, vm_directory
from node_observer import NodeObserver
from workspace_fault_cases import WorkspaceFaults
from workspace_guest import VERSION, constant

# A service that ends starts again, as the fault cases need.
STORAGE = """
while :; do
  /bin/capsid-workspace serve /storage /bin/sftp-server &
  server=$!
  echo $server > /state/workspace-service.pid
  wait $server || :
  /bin/busybox sleep 1
done
"""


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", workspace_image=WORKSPACE_IMAGE
    ).parse_args()
    with suite(args, free_disk_gib=23) as report:
        root = report.root
        session = CliSession(args.capsid, root, report.directory, args.assets)
        observer = NodeObserver(session)
        report.defer(observer.close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def execute(name, *argv, success=True):
            return session.command(
                "exec", name, "--", *argv, expected=0 if success else 1
            )

        def attachment(value):
            return session.json("workspace", "attachment", value["id"])

        def wait_mount(value, *, state="mounted", fresh=None):
            return session.wait(
                lambda: (
                    result
                    if (result := attachment(value))["execution"]["mount"]["kind"]
                    == state
                    and (fresh is None or result["execution"]["id"] != fresh)
                    else None
                ),
                timeout=30,
            )

        def attach(name, *, write=False, target="/workspaces/alpha"):
            client = session.inspect(name)
            value = session.json(
                "workspace",
                "attach",
                "shared",
                "--instance",
                name,
                "--attempt",
                client["attempt"],
                "--target",
                target,
                *(["--write"] if write else []),
            )
            return wait_mount(value)

        def detach(value, *, revoke=False):
            session.command(
                "workspace", "detach", value["id"], *(["--revoke"] if revoke else [])
            )
            result = wait_mount(value, state="detached")
            return session.wait(
                lambda: (
                    current
                    if (current := attachment(result))["execution"]["grant"]["kind"]
                    == "revoked"
                    else None
                ),
                timeout=20,
            )

        def stop(name):
            value = session.inspect(name)
            path = root / "attempts" / value["attempt"] / "status.json"
            owned = (
                json.loads(path.read_text())["runtime"].get("process")
                if path.exists()
                else None
            )
            session.command("stop", name)
            if owned:
                session.wait(lambda: not process(owned), timeout=15)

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
            "--writable-mib",
            64,
            "--mount",
            "volume=data,target=/storage",
            "--",
            "/bin/sh",
            "-c",
            STORAGE,
        )
        session.command(
            "run",
            "-d",
            "--name",
            "parent",
            "workspace",
            "--memory-mib",
            256,
            "--writable-mib",
            64,
            "--",
            "/bin/sh",
            "-c",
            "if test -f /state/require-workspace; then "
            "cat /workspaces/alpha/result > /state/boot-read || exit 73; "
            "fi; exec /app/hello long",
        )
        parent_attempt = session.inspect("parent")["attempt"]
        workspace = session.json(
            "workspace", "create", "shared", "--storage", "storage"
        )
        session.wait(
            lambda: (
                session.json("workspace", "inspect", workspace["id"])["workspace"][
                    "state"
                ]["kind"]
                == "ready"
            )
        )
        session.command(
            "run",
            "-d",
            "--name",
            "child",
            "workspace",
            "--memory-mib",
            256,
            "--writable-mib",
            64,
            "--workspace",
            "workspace=shared,target=/workspaces/alpha,mode=rw",
            "--",
            "/bin/sh",
            "-c",
            "/bin/workspace-probe publish /workspaces/alpha/result first; exec /app/hello long",
        )
        child = session.inspect("child")
        writer = wait_mount(
            next(
                value
                for value in session.json("workspace", "inspect", "shared")[
                    "attachments"
                ]
                if value["instance"] == child["id"]
            )
        )
        reader = attach("parent")
        assert execute("parent", "cat", "/workspaces/alpha/result") == "first"
        report.check(
            "a workspace given to `run` is mounted before the application's first write"
        )
        execute(
            "parent",
            "/bin/sh",
            "-c",
            "echo forbidden > /workspaces/alpha/denied",
            success=False,
        )
        report.check(
            "a sandbox that attaches read-only sees the writer's files and can't write"
        )
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(2)
            peer.connect(
                str(
                    vm_directory(root, parent_attempt)
                    / f"vsock.sock_{constant('ports.rs', 'WORKSPACE_CLIENT')}"
                )
            )
            packet = json.dumps(
                {
                    "version": VERSION,
                    "attachment": reader["id"],
                    "grant": reader["execution"]["id"],
                }
            ).encode()
            try:
                peer.sendall(struct.pack(">I", len(packet)) + packet)
                assert peer.recv(1) == b"", "non-VMM source was admitted"
            except (ConnectionResetError, BrokenPipeError):
                pass
        execute(
            "child",
            "/bin/workspace-probe",
            "assert-data-denied",
            reader["id"],
            reader["execution"]["id"],
        )
        session.execute(
            "workspace",
            "attach",
            "shared",
            "--instance",
            "parent",
            "--attempt",
            parent_attempt,
            "--target",
            "/workspaces/illegal",
            "--write",
            expected=FAILURE,
        )
        session.execute("workspace", "rm", workspace["id"], expected=FAILURE)
        report.check(
            "another guest's grant, a second writer, and the removal of a workspace in use are refused"
        )
        if fault_injection(session.capsid):
            reader, writer = WorkspaceFaults(session, root, report).run(reader, writer)
            # The load case explicitly stops and restarts the parent while the
            # child's producer stays live. Later controller recovery preserves
            # the resulting parent attempt.
            parent_attempt = session.inspect("parent")["attempt"]
        session.crash_daemon()
        session.start()
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        writer = wait_mount(writer, fresh=writer["execution"]["id"])
        assert session.inspect("parent")["attempt"] == parent_attempt
        assert execute("parent", "cat", "/workspaces/alpha/result") == "first"
        report.check(
            "after a crash of the controller, running clients get their mounts back under new grants"
        )
        execute(
            "parent",
            "/bin/sh",
            "-c",
            "cd /workspaces/alpha; /bin/sh -c 'echo $$ > /state/workspace-hold; exec /bin/busybox sleep 1000' >/dev/null 2>&1 &",
        )
        session.wait(
            lambda: (
                execute(
                    "parent", "/bin/sh", "-c", "test -s /state/workspace-hold; echo $?"
                ).strip()
                == "0"
            )
        )
        session.command("workspace", "detach", reader["id"])
        wait_mount(reader, state="busy")
        execute(
            "parent",
            "/bin/sh",
            "-c",
            '/bin/busybox kill -KILL "$(cat /state/workspace-hold)"',
        )
        wait_mount(reader, state="detached")
        session.wait(
            lambda: attachment(reader)["execution"]["grant"]["kind"] == "revoked",
            timeout=20,
        )
        reader = attach("parent")
        assert session.inspect("parent")["attempt"] == parent_attempt
        assert execute("parent", "cat", "/workspaces/alpha/result") == "first"
        report.check(
            "a busy mount stays until its files are closed, and the sandbox can attach again"
        )
        execute("parent", "/bin/sh", "-c", "touch /state/require-workspace")
        stop("parent")
        session.command("start", "parent")
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        assert session.inspect("parent")["attempt"] != parent_attempt
        assert execute("parent", "cat", "/state/boot-read") == "first"
        report.check(
            "a restarted sandbox has its mount before the application's first read"
        )
        detach(writer, revoke=True)
        assert session.inspect("child")["observed"]["kind"] == "running"
        execute(
            "child",
            "/bin/workspace-probe",
            "assert-data-denied",
            writer["id"],
            writer["execution"]["id"],
        )
        replacement = attach("child", write=True, target="/workspaces/replacement")
        execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/replacement/result",
            "replacement",
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "replacement"
        report.check(
            "a revoked writer that still runs is cut off before another may write"
        )
        stop("storage")
        session.command("start", "storage")
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        replacement = wait_mount(replacement, fresh=replacement["execution"]["id"])
        assert execute("parent", "cat", "/workspaces/alpha/result") == "replacement"
        execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/replacement/result",
            "retained",
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "retained"
        report.check("files and mounts come back after the storage sandbox restarts")
        stop("parent")
        stop("storage")
        session.command("start", "parent", expected=FAILURE, timeout=90)
        blocked = session.inspect("parent")
        assert blocked["observed"]["kind"] == "failed", blocked
        assert blocked["observed"]["stage"] == "workspaces", blocked
        assert (
            "startup deadline expired waiting for required workspace mounts"
            in blocked["observed"]["reason"]
        )
        assert session.command("logs", "parent") == ""
        stop("parent")
        session.command("start", "storage")
        session.command("start", "parent")
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        assert execute("parent", "cat", "/state/boot-read") == "retained"
        report.check(
            "a start without storage fails at its deadline before the application runs"
        )
        stop("child")
        session.command("rm", "child")
        session.wait(
            lambda: attachment(replacement)["execution"]["grant"]["kind"] == "revoked",
            timeout=20,
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "retained"
        group = session.json(
            "job-group", "create", "workspace-jobs", "--concurrency", 1
        )["group"]["id"]
        job = root / "workspace-job.toml"
        job.write_text(
            'name="workspace-job"\nkind="job"\nimage="workspace"\negress="none"\n'
            'entrypoint="/bin/sh"\nargv=["-c", "/bin/workspace-probe publish /workspaces/job/job-result job-first-write"]\n'
            '[[workspaces]]\nworkspace="shared"\ntarget="/workspaces/job"\naccess="read_write"\n'
            "[resources]\nvcpus=1\nmemory_mib=256\nwritable_mib=64\n"
        )
        session.command("job-group", "submit", group, job)
        session.command("job-group", "wait", group, "--timeout", "120s", timeout=140)
        assert (
            execute("parent", "cat", "/workspaces/alpha/job-result")
            == "job-first-write"
        )
        session.command("workspace", "rm", "shared", expected=FAILURE)
        session.command("job-group", "rm", group)
        session.wait(
            lambda: (
                session.json("job-group", "inspect", group)["group"]["state"]
                == "removed"
            ),
            timeout=30,
        )
        session.wait(
            lambda: all(
                value["execution"]["grant"]["kind"] == "revoked"
                for value in session.json("workspace", "inspect", "shared")[
                    "attachments"
                ]
                if value["access"] == "read_write"
            ),
            timeout=30,
        )
        report.check(
            "a job in a group writes to its workspace, and the files outlive the group"
        )
        stop("storage")
        pending_spec = {**child["spec"], "name": "pending-client"}
        pending_request = str(uuid.uuid4())
        body = {"request_id": pending_request, "spec": pending_spec}
        response = session.send("/v1/instances", body)
        try:
            pending = session.wait(
                lambda: next(
                    (
                        value
                        for value in session.json("ps")
                        if value["spec"]["name"] == "pending-client"
                        and value["observed"]
                        == {"kind": "pending", "stage": "workspaces"}
                    ),
                    None,
                ),
                timeout=25,
            )
        finally:
            response.close()
        session.wait(
            lambda: (
                root / "attempts" / pending["attempt"] / "application-log.json"
            ).is_file()
        )
        assert session.command("logs", "pending-client") == ""
        stop("pending-client")
        session.command("rm", "pending-client")
        replay = session.send("/v1/instances", body)
        try:
            result = replay.getresponse()
            assert result.status == 200, result.status
            retained = json.loads(result.read())
            assert retained["instance"]["id"] == pending["id"]
            assert retained["instance"]["observed"]["kind"] == "removed"
        finally:
            replay.close()
        session.command("start", "storage")
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        assert (
            execute("parent", "cat", "/workspaces/alpha/job-result")
            == "job-first-write"
        )
        report.check(
            "a client removed while it waits for its mount never starts, and a replayed creation doesn't bring it back"
        )
        detach(reader)
        stop("parent")
        session.command("rm", "parent")
        session.command("workspace", "rm", workspace["id"])
        session.wait(
            lambda: (
                session.json("workspace", "inspect", workspace["id"])["workspace"][
                    "state"
                ]["kind"]
                == "removed"
            )
        )
        stop("storage")
        session.command("rm", "storage")
        session.command("volume", "rm", "--yes", "data")
        report.check(
            "files stay until the workspace is removed, and then its storage can go"
        )
        report.succeed()


if __name__ == "__main__":
    main()
