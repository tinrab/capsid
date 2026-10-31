#!/usr/bin/env python3
"""Qualify CLI-owned workspace grants, data routes, and mounts in three real VMs."""

import argparse
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process, resources, terminate_owned
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites
from test_workspace_service import constant

REPO = Path(__file__).resolve().parent.parent


class Budget:
    def __init__(self, observers, root, report_dir, *, extra_identities=()):
        self.observers, self.paths = observers, [root, report_dir]
        self.extra_identities = extra_identities
        self.stop = threading.Event()
        self.errors = []
        self.peak_vms = self.peak_rss_kib = 0
        self.peak_guest_mib = 0
        self.vmm_configs = {}
        self.minimum_free_bytes = min(
            shutil.disk_usage(path).free for path in self.paths
        )
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def run(self):
        try:
            while not self.stop.wait(0.05):
                recorded = list(self.extra_identities)
                for observer in list(self.observers):
                    recorded.extend(list(observer.identities.values()))
                live = {
                    (value["pid"], value["start_ticks"]): value
                    for value in recorded
                    if process(value)
                }.values()
                rss = resources(os.getpid())["rss_kib"]
                vms = 0
                guest_mib = 0
                for value in live:
                    try:
                        sample = resources(value["pid"])
                        if sample["start_ticks"] != value["start_ticks"]:
                            continue
                        rss += sample["rss_kib"]
                        if (
                            Path(f"/proc/{value['pid']}/comm").read_text().strip()
                            == "firecracker"
                        ):
                            key = (value["pid"], value["start_ticks"])
                            if key not in self.vmm_configs:
                                argv = (
                                    Path(f"/proc/{value['pid']}/cmdline")
                                    .read_bytes()
                                    .decode()
                                    .rstrip("\0")
                                    .split("\0")
                                )
                                config = json.loads(
                                    Path(
                                        argv[argv.index("--config-file") + 1]
                                    ).read_text()
                                )["machine-config"]
                                assert config["vcpu_count"] == 1, (
                                    "one-vCPU fixture ceiling exceeded"
                                )
                                self.vmm_configs[key] = config["mem_size_mib"]
                            guest_mib += self.vmm_configs[key]
                            vms += 1
                    except (FileNotFoundError, ProcessLookupError, KeyError):
                        if process(value):
                            raise
                self.peak_vms = max(self.peak_vms, vms)
                self.peak_rss_kib = max(self.peak_rss_kib, rss)
                self.peak_guest_mib = max(self.peak_guest_mib, guest_mib)
                self.minimum_free_bytes = min(
                    self.minimum_free_bytes,
                    *(shutil.disk_usage(path).free for path in self.paths),
                )
                assert vms <= 3, "three-VMM workflow ceiling exceeded"
                assert guest_mib <= 3 * 1024, (
                    "three-GiB configured guest memory ceiling exceeded"
                )
                assert rss <= 8 * 1024**2, "eight-GiB runtime memory budget exceeded"
                assert self.minimum_free_bytes >= 20 * 1024**3, (
                    "disk headroom exhausted"
                )
        except BaseException as error:
            self.errors.append(repr(error))

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        assert not self.thread.is_alive(), "resource observer did not stop"
        return {
            "peak_live_vms": self.peak_vms,
            "peak_runtime_rss_kib": self.peak_rss_kib,
            "peak_configured_guest_memory_mib": self.peak_guest_mib,
            "minimum_free_bytes": self.minimum_free_bytes,
            "errors": self.errors,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--fault-cases",
        action="store_true",
        help="require a fault-injection executable and exercise lost replies and recovery",
    )
    args = parser.parse_args()
    if not args.diagnostic_unjailed:
        parser.error("requires explicit --diagnostic-unjailed")
    if reason := prerequisites(True):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    guest_assets = args.prepared.parent / "workspace-builder.json"
    job_layout = args.prepared.parent / "application.oci.tar"
    if not guest_assets.is_file() or not job_layout.is_file():
        parser.error(
            "rebuild workspace fixtures with --agent-mounts --builder-assets to qualify initial jobs"
        )
    assert shutil.disk_usage(args.report_dir.parent).free >= 23 * 1024**3
    args.report_dir.mkdir(parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-workspace-cli-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, True, guest_assets=guest_assets
    )
    observer = NodeObserver(session)
    budget = Budget([observer], root, args.report_dir)
    report = {
        "result": "failed",
        "scope": "CLI/controller-owned grants, authenticated VMM data routes, and guest-agent mounts; three VMs on one Linux host",
        "cell_sha256": digest(session.cell),
        "prepared_sha256": digest(args.prepared),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets_sha256": digest(guest_assets),
        "job_layout_sha256": digest(job_layout),
        "checks": [],
        "cleanup_errors": [],
        "forced_cleanup": [],
        "vm_limit": 3,
        "configured_guest_memory_mib": 1024,
        "fault_cases": args.fault_cases,
    }

    def checked(message):
        report["checks"].append(message)
        print(f"PASS: {message}", flush=True)

    def execute(name, *argv, success=True):
        return session.command("exec", name, "--", *argv, expected=0 if success else 1)

    def attachment(value):
        return json.loads(session.command("workspace", "attachment", value["id"]))

    def wait_mount(value, *, state="mounted", fresh=None):
        return session.wait(
            lambda: (
                result
                if (result := attachment(value))["execution"]["mount"]["kind"] == state
                and (fresh is None or result["execution"]["id"] != fresh)
                else None
            ),
            timeout=30,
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

    try:
        if args.fault_cases:
            from workspace_fault_cases import WorkspaceFaults

            metadata = json.loads(
                subprocess.check_output(
                    [str(session.cell), "version", "--json"],
                    env=session.environment,
                    text=True,
                    timeout=10,
                )
            )
            assert metadata.get("fault_injection"), (
                "--fault-cases requires a build with --features fault-injection"
            )
            report["fault_driver_sha256"] = digest(
                Path(__file__).with_name("workspace_fault_cases.py")
            )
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
            "--writable-mib",
            64,
            "--mount",
            "volume=data,target=/storage",
            "--",
            *(
                [
                    "/bin/sh",
                    "-c",
                    "while :; do /bin/cell-workspace serve /storage /dev/vdd /bin/sftp-server & "
                    "server=$!; echo $server > /state/workspace-service.pid; "
                    "wait $server || :; /bin/busybox sleep 1; done",
                ]
                if args.fault_cases
                else [
                    "/bin/cell-workspace",
                    "serve",
                    "/storage",
                    "/dev/vdd",
                    "/bin/sftp-server",
                ]
            ),
        )
        for name in ("parent",):
            argv = (
                [
                    "--",
                    "/bin/sh",
                    "-c",
                    "if test -f /state/require-workspace; then "
                    "cat /workspaces/alpha/result > /state/boot-read || exit 73; "
                    "fi; exec /app/hello long",
                ]
                if name == "parent"
                else []
            )
            session.command(
                "run",
                "-d",
                "--name",
                name,
                "--prepared",
                args.prepared,
                "--memory-mib",
                256,
                "--writable-mib",
                64,
                *argv,
            )
        parent_attempt = session.inspect("parent")["attempt"]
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
        session.command(
            "run",
            "-d",
            "--name",
            "child",
            "--prepared",
            args.prepared,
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
                for value in json.loads(
                    session.command("workspace", "inspect", "shared")
                )["attachments"]
                if value["instance"] == child["id"]
            )
        )
        reader = attach("parent")
        assert execute("parent", "cat", "/workspaces/alpha/result") == "first"
        checked(
            "initial CLI workspace declaration is mounted before the child's first application write"
        )
        execute(
            "parent",
            "/bin/sh",
            "-c",
            "echo forbidden > /workspaces/alpha/denied",
            success=False,
        )
        checked(
            "CLI attachments install live reader and writer mounts without manual routes, grants, or mount commands"
        )
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(2)
            peer.connect(
                str(
                    root
                    / "attempts"
                    / parent_attempt
                    / "vm"
                    / f"vsock.sock_{constant('CLIENT_PORT')}"
                )
            )
            packet = json.dumps(
                {
                    "version": constant("MOUNT_VERSION"),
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
            expected=1,
        )
        session.execute("workspace", "rm", workspace["id"], expected=1)
        checked(
            "guest-selected foreign grants, a second writer, and deletion of protected files are rejected"
        )
        if args.fault_cases:
            reader, writer = WorkspaceFaults(session, root, report, checked).run(
                reader, writer
            )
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
        checked(
            "controller restart restores mounts with fresh fenced grants while client VMs remain running"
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
        checked(
            "busy graceful detach retains ownership and a running parent can reattach retained data"
        )
        execute("parent", "/bin/sh", "-c", "touch /state/require-workspace")
        stop("parent")
        session.command("start", "parent")
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        assert session.inspect("parent")["attempt"] != parent_attempt
        assert execute("parent", "cat", "/state/boot-read") == "first"
        checked(
            "client restart restores required mounts before the application's first file read"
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
        checked(
            "public revocation fences a still-live writer before replacement admission"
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
        checked(
            "storage VM restart retains files and restores client mounts against its new execution"
        )
        stop("parent")
        stop("storage")
        session.command("start", "parent", expected=1, timeout=90)
        blocked = session.inspect("parent")
        assert blocked["observed"]["kind"] == "failed", blocked
        assert blocked["observed"]["stage"] == "workspaces", blocked
        assert "workspace startup deadline expired" in blocked["observed"]["reason"]
        assert session.command("logs", "parent") == ""
        stop("parent")
        session.command("start", "storage")
        session.command("start", "parent")
        reader = wait_mount(reader, fresh=reader["execution"]["id"])
        assert execute("parent", "cat", "/state/boot-read") == "retained"
        checked(
            "unavailable storage prevents application launch and fails within the startup deadline; restart restores required files"
        )
        stop("child")
        session.command("rm", "child")
        session.wait(
            lambda: attachment(replacement)["execution"]["grant"]["kind"] == "revoked",
            timeout=20,
        )
        assert execute("parent", "cat", "/workspaces/alpha/result") == "retained"
        session.command(
            "image", "import", job_layout, "--name", "workspace-job", timeout=300
        )
        group = json.loads(
            session.command(
                "job-group", "create", "workspace-jobs", "--concurrency", 1, "--json"
            )
        )["group"]["id"]
        job = args.report_dir / "workspace-job.toml"
        job.write_text(
            'name="workspace-job"\nkind="job"\nimage="workspace-job"\negress="none"\n'
            'entrypoint="/bin/sh"\ncommand=["-c", "/bin/workspace-probe publish /workspaces/job/job-result job-first-write"]\n'
            '[[workspaces]]\nworkspace="shared"\ntarget="/workspaces/job"\naccess="read_write"\n'
            '[resources]\ncpu=1\nmemory="256MiB"\nwritable="64MiB"\n'
        )
        session.command("job-group", "submit", group, job)
        session.command(
            "job-group", "wait", group, "--timeout-seconds", 120, timeout=140
        )
        assert (
            execute("parent", "cat", "/workspaces/alpha/job-result")
            == "job-first-write"
        )
        session.command("workspace", "rm", "shared", expected=1)
        session.command("job-group", "rm", group)
        session.wait(
            lambda: (
                json.loads(session.command("job-group", "inspect", group))["group"][
                    "state"
                ]
                == "removed"
            ),
            timeout=30,
        )
        session.wait(
            lambda: all(
                value["execution"]["grant"]["kind"] == "revoked"
                for value in json.loads(
                    session.command("workspace", "inspect", "shared")
                )["attachments"]
                if value["access"] == "read_write"
            ),
            timeout=30,
        )
        checked(
            "ordinary grouped job uses its declared workspace on first execution and leaves files after group removal"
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
                        for value in json.loads(session.command("ps", "--json"))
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
        checked(
            "cancelling required-mount startup prevents launch and a lost creation reply cannot resurrect the removed client"
        )
        detach(reader)
        stop("parent")
        session.command("rm", "parent")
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
            "child removal retains files until explicit workspace deletion releases storage references"
        )
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = repr(error)
        report["traceback"] = traceback.format_exc()
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            try:
                for value in json.loads(session.command("ps", "--json")):
                    stop(value["id"])
            except BaseException as error:
                report["cleanup_errors"].append(repr(error))
        try:
            session.stop_daemon()
        except BaseException as error:
            report["cleanup_errors"].append(repr(error))
        deadline = time.monotonic() + 15
        while (
            any(process(item) for item in list(observer.identities.values()))
            and time.monotonic() < deadline
        ):
            threading.Event().wait(0.05)
        try:
            report["process_identities"] = observer.stop()
        except BaseException as error:
            report["cleanup_errors"].append(repr(error))
            report["process_identities"] = list(observer.identities.values())
        try:
            report["forced_cleanup"], report["live_processes"] = terminate_owned(
                report["process_identities"]
            )
        except BaseException as error:
            report["cleanup_errors"].append(repr(error))
            report["live_processes"] = [
                item for item in report["process_identities"] if process(item)
            ]
        report["resources"] = budget.close()
        report["daemon_startups"] = session.daemon_startups
        if (
            report["cleanup_errors"]
            or report["forced_cleanup"]
            or report.get("live_processes")
            or report["resources"]["errors"]
        ):
            report["result"] = "failed"
        report["state_root"] = str(root)
        if report["result"] == "pass":
            shutil.rmtree(root)
            report["state_root"] = None
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    print(json.dumps(report, indent=2))
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
