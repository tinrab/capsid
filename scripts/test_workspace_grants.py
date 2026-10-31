#!/usr/bin/env python3
"""Qualify controller-owned grants with real clients on explicitly fixed fixture routes.

The controller owns grant admission and revocation. Dynamic guest-agent mounts
and authenticated production data routing remain separate integration work.
"""

import argparse
import json
import shutil
import sys
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites
from test_guest import Guest
from test_workspace_service import Route

REPO = Path(__file__).resolve().parent.parent


class Endpoint:
    """Only the existing guest request codec; no independent VM supervision."""

    request = Guest.request

    def __init__(self, root, instance):
        self.id = instance["attempt"]
        self.root = root / "attempts" / self.id / "vm"


def authority(value):
    return {
        "workspace": value["workspace"],
        "attachment": value["id"],
        "id": value["execution"]["id"],
        "generation": value["execution"]["generation"],
        "instance": value["instance"],
        "attempt": value["execution"]["attempt"],
        "storage_attempt": value["execution"]["grant"]["storage_attempt"],
        "access": value["access"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error("requires explicit --diagnostic-unjailed")
    if reason := prerequisites(True):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(
        scratch.mkdtemp(prefix="cell-workspace-grants-", default_dir="/var/tmp")
    )
    session = CliSession(args.cell, root, args.report_dir, True)
    observer = NodeObserver(session)
    routes = []
    report = {
        "result": "failed",
        "scope": "controller grant reconciliation, three real VMs, fixed fixture data routes; guest mount integration unfinished",
        "cell_sha256": digest(session.cell),
        "prepared_sha256": digest(args.prepared),
        "driver_sha256": digest(Path(__file__)),
        "checks": [],
        "cleanup_errors": [],
    }

    def checked(message):
        report["checks"].append(message)
        print(f"PASS: {message}", flush=True)

    def execute(name, *argv, success=True):
        return session.command("exec", name, "--", *argv, expected=0 if success else 1)

    def attachment(value):
        return json.loads(session.command("workspace", "attachment", value["id"]))

    def wait_grant(value, state):
        return session.wait(
            lambda: (
                result
                if (result := attachment(value))["execution"]["grant"]["kind"] == state
                else None
            ),
            timeout=20,
        )

    def attach(name, *, write=False, target="/workspaces/alpha"):
        client = session.inspect(name)
        value = json.loads(
            session.command(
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
        )
        return wait_grant(value, "active")

    def mount(name, value, port, target="/workspaces/alpha"):
        client = Endpoint(root, session.inspect(name))
        routes.append(Route(client, storage_endpoint, port, authority(value)))
        execute(
            name,
            "/bin/sh",
            "-c",
            f"mkdir -p {target}; /bin/busybox mount -t tmpfs -o ro,nodev,nosuid,size=4k unavailable {target}",
        )
        result = client.request(
            {
                "kind": "exec",
                "argv": [
                    "/bin/workspace-probe",
                    "mount",
                    str(port),
                    target,
                    "/data",
                    "",
                ],
            },
            f"mount-{port}",
        )
        assert result["kind"] == "exec", result
        session.wait(
            lambda: f" {target} fuse.sshfs " in execute(name, "cat", "/proc/mounts"),
            timeout=10,
        )
        return client

    def stop(name):
        value = session.inspect(name)
        path = root / "attempts" / value["attempt"] / "status.json"
        owned = json.loads(path.read_text())["runtime"]["process"]
        session.command("stop", name)
        session.wait(lambda: not process(owned), timeout=15)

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
        for name in ("parent", "child"):
            session.command(
                "run",
                "-d",
                "--name",
                name,
                "--prepared",
                args.prepared,
                "--memory-mib",
                256,
            )
        storage_endpoint = Endpoint(root, session.inspect("storage"))
        workspace = json.loads(
            session.command("workspace", "create", "shared", "--storage", "storage")
        )
        session.wait(
            lambda: (
                json.loads(session.command("workspace", "inspect", workspace["id"]))[
                    "workspace"
                ]["state"]["kind"]
                == "ready"
            )
        )
        reader, writer = attach("parent"), attach("child", write=True)
        session.execute(
            "workspace",
            "attach",
            "shared",
            "--instance",
            "parent",
            "--attempt",
            reader["execution"]["attempt"],
            "--target",
            "/workspaces/illegal",
            "--write",
            expected=1,
        )
        mount("parent", reader, 2500)
        mount("child", writer, 2501)
        execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/alpha/result",
            "retained",
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "retained"
        execute(
            "parent",
            "/bin/sh",
            "-c",
            "echo forbidden > /workspaces/alpha/forbidden",
            success=False,
        )
        checked(
            "controller grants admit one writer and a server-enforced reader with live publication"
        )
        session.crash_daemon()
        session.start()
        assert attachment(writer)["execution"]["id"] == writer["execution"]["id"]
        assert execute("parent", "cat", "/workspaces/alpha/result") == "retained"
        checked(
            "controller restart preserves live storage sessions and original grant identities"
        )
        stop("child")
        wait_grant(writer, "revoked")
        session.command("start", "child")
        recovered = session.wait(
            lambda: (
                value
                if (value := attachment(writer))["execution"]["id"]
                != writer["execution"]["id"]
                and value["execution"]["grant"]["kind"] == "active"
                else None
            ),
            timeout=20,
        )
        assert (
            recovered["id"] == writer["id"]
            and recovered["execution"]["generation"] > writer["execution"]["generation"]
        )
        mount("child", recovered, 2502)
        execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/alpha/result",
            "replacement",
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "replacement"
        checked(
            "confirmed client VM termination revokes old authority before fresh execution renewal"
        )
        session.command("workspace", "detach", writer["id"], "--revoke")
        wait_grant(writer, "revoked")
        session.wait(
            lambda: (
                Endpoint(root, session.inspect("child")).request(
                    {"kind": "exec_status", "exec_id": "mount-2502"}
                )["state"]["kind"]
                == "exited"
            )
        )
        execute(
            "child",
            "/bin/workspace-probe",
            "assert-disconnected",
            "/workspaces/alpha/result",
        )
        assert session.inspect("child")["observed"]["kind"] == "running"
        next_writer = attach("child", write=True, target="/workspaces/new")
        mount("child", next_writer, 2503, target="/workspaces/new")
        execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/new/result",
            "fenced",
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "fenced"
        execute(
            "child",
            "/bin/workspace-probe",
            "assert-disconnected",
            "/workspaces/alpha/result",
        )
        checked(
            "public revocation fences a mounted writer before admitting replacement on its still-live VM"
        )
        stop("storage")
        session.command("start", "storage")
        old_reader, old_writer = reader, next_writer
        reader = session.wait(
            lambda: (
                value
                if (value := attachment(old_reader))["execution"]["id"]
                != old_reader["execution"]["id"]
                and value["execution"]["grant"]["kind"] == "active"
                else None
            ),
            timeout=20,
        )
        next_writer = session.wait(
            lambda: (
                value
                if (value := attachment(old_writer))["execution"]["id"]
                != old_writer["execution"]["id"]
                and value["execution"]["grant"]["kind"] == "active"
                else None
            ),
            timeout=20,
        )
        storage_endpoint = Endpoint(root, session.inspect("storage"))
        assert reader["execution"]["grant"]["storage_attempt"] == storage_endpoint.id
        assert (
            reader["execution"]["grant"]["storage_attempt"]
            != old_reader["execution"]["grant"]["storage_attempt"]
        )
        mount("parent", reader, 2504, target="/workspaces/recovered")
        mount("child", next_writer, 2505, target="/workspaces/recovered")
        assert execute("parent", "cat", "/workspaces/recovered/result") == "fenced"
        execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/recovered/result",
            "storage-restarted",
        )
        assert (
            execute("parent", "cat", "/workspaces/recovered/result")
            == "storage-restarted"
        )
        execute(
            "parent",
            "/bin/workspace-probe",
            "assert-disconnected",
            "/workspaces/alpha/result",
        )
        checked(
            "storage VM restart retains data and renews grants for surviving client executions"
        )
        for value in (reader, next_writer):
            session.command("workspace", "detach", value["id"], "--revoke")
            wait_grant(value, "revoked")
        for name in ("child", "parent"):
            stop(name)
            session.command("rm", name)
        assert (
            execute(
                "storage", "cat", f"/storage/workspaces/{workspace['id']}/data/result"
            )
            == "storage-restarted"
        )
        session.command("workspace", "rm", workspace["id"])
        session.wait(
            lambda: (
                json.loads(session.command("workspace", "inspect", workspace["id"]))[
                    "workspace"
                ]["state"]["kind"]
                == "removed"
            )
        )
        stop("storage")
        session.command("rm", "storage")
        session.command("volume", "rm", "data")
        checked(
            "client removal retains files until explicit deletion after grant release"
        )
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = repr(error)
        raise
    finally:
        for route in routes:
            try:
                route.close()
            except Exception as error:
                report["cleanup_errors"].append(repr(error))
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for value in json.loads(session.command("ps", "--json")):
                    stop(value["id"])
            except Exception as error:
                report["cleanup_errors"].append(repr(error))
        try:
            session.stop_daemon()
            identities = observer.stop()
            report["process_identities"] = identities
            report["live_processes"] = [item for item in identities if process(item)]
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
