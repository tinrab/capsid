#!/usr/bin/env python3
"""Exercise attempt-bound remote logs and exec over actual outbound mTLS channels."""

import argparse
import fcntl
import http.client
import json
import os
import shutil
import signal
import ssl
import subprocess
import tarfile
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_driver import command as driver_command
from acceptance_driver import start_worker
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack
from test_exec_sessions import Terminal

REPO = Path(__file__).resolve().parent.parent
LOOP = "while :; do /bin/busybox sleep 0.2; done"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-ra-", default_dir="/var/tmp"))
    node = root / "node"
    unpack(args.archive.resolve(), node)
    with tarfile.open(args.older) as archive:
        manifest = json.load(archive.extractfile("release.json"))
        older = root / "old-cell"
        older.write_bytes(archive.extractfile("bin/cell").read())
    assert digest(older) == manifest["files"]["bin/cell"]["sha256"]
    older.chmod(0o700)
    cell = node / "bin/cell"
    if args.cell:
        cell = root / "candidate-cell"
        shutil.copyfile(args.cell.resolve(), cell)
        cell.chmod(0o700)
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        cell, state, report_dir, True, node / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "w", daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker)]
    agents, terminals = [], []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "one Linux kernel; enrolled outbound mTLS channels; real Firecracker VM logs and exec; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=45):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected attachment state did not arrive")

    def run(binary, *arguments):
        return driver_command(
            binary, *arguments, timeout=45, env=session.environment
        ).stdout

    def start_agent(legacy=False):
        return start_worker(
            older if legacy else cell,
            worker,
            report_dir,
            agents,
            node_id,
            session,
            wait,
        )

    def inspect():
        return json.loads(session.command("inspect", "remote"))

    def snapshot(attempt):
        return json.loads(
            (worker.root / "attempts" / attempt / "status.json").read_bytes()
        )

    def api(method, path, body=None):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def tls(path, body, authenticated=True):
        member = json.loads((worker.root / "membership.json").read_bytes())
        context = ssl.create_default_context(cadata=member["cluster"]["ca_certificate"])
        if authenticated:
            certificate, key = root / "client.pem", root / "client-key.pem"
            certificate.write_text(member["certificate"]["certificate"])
            key.write_text(member["key"])
            certificate.chmod(0o600)
            key.chmod(0o600)
            context.load_cert_chain(certificate, key)
        host, port = member["cluster"]["endpoint"].rsplit(":", 1)
        connection = http.client.HTTPSConnection(
            host, int(port), context=context, timeout=10
        )
        try:
            connection.request(
                "POST", path, json.dumps(body), {"Content-Type": "application/json"}
            )
            response = connection.getresponse()
            result = response.status, response.read()
            return result
        finally:
            connection.close()

    def terminal(*arguments):
        result = Terminal(session, "remote", *arguments)
        terminals.append(result)
        return result

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        node_id = json.loads(
            run(
                older,
                "node",
                "join",
                "--state-dir",
                worker.root,
                "--enrollment-file",
                grant,
            )
        )["node"]
        agent = start_agent(legacy=True)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command(
            "run",
            "-d",
            "--node",
            node_id,
            "--name",
            "remote",
            "--entrypoint",
            "/bin/sh",
            "--egress",
            "none",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "base",
            "--",
            "-c",
            "n=0; while :; do n=$((n+1)); echo tick-$n; /bin/busybox sleep 0.2; done",
        )
        instance = wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )
        attempt = instance["attempt"]
        owned = snapshot(attempt)["vmm"]["process"]
        disk = worker.root / "instances" / instance["id"] / "private.ext4"
        inode = disk.stat().st_ino
        error = session.execute("logs", "remote", expected=1)
        assert "attachment_version" in error.stderr
        checked(
            "preceding_agent_keeps_running_vm_and_reports_attachment_upgrade_requirement"
        )
        agent.terminate()
        agent.wait(timeout=15)
        agent = start_agent()
        output = wait(
            lambda: (
                text if "tick-" in (text := session.command("logs", "remote")) else None
            )
        )
        assert output and process(owned) and disk.stat().st_ino == inode
        selected_logs = api(
            "GET", f"/v1/instances/{instance['id']}/logs?attempt={attempt}&offset=0"
        )
        assert (
            selected_logs[0] == 200
            and selected_logs[1]["next_offset"] > selected_logs[1]["offset"]
        )
        assert (
            api(
                "GET",
                f"/v1/instances/{instance['id']}/logs?attempt={attempt}&serial=true",
            )[0]
            == 200
        )
        checked(
            "agent_upgrade_preserves_vm_and_disk_and_exposes_attempt_selected_live_log_chunks"
        )

        request = str(uuid.uuid4())
        command = 'n=0; if [ -e /tmp/exec-count ]; then n=$(/bin/busybox cat /tmp/exec-count); fi; n=$((n+1)); echo "$n" > /tmp/exec-count; echo once-$n; echo separate-error >&2; exit 17'
        first = session.execute(
            "exec",
            "remote",
            "--request-id",
            request,
            "--attempt",
            attempt,
            "--",
            "/bin/sh",
            "-c",
            command,
            expected=17,
        )
        replay = session.execute(
            "exec",
            "remote",
            "--request-id",
            request,
            "--attempt",
            attempt,
            "--",
            "/bin/sh",
            "-c",
            command,
            expected=17,
        )
        assert (
            first.stdout == replay.stdout == "once-1\n"
            and "separate-error" in replay.stderr
        )
        checked(
            "remote_exec_preserves_exit_stdout_stderr_and_guest_request_replay_without_duplicate_side_effects"
        )

        piped = subprocess.run(
            [
                str(cell),
                "--socket",
                str(session.socket_path),
                "exec",
                "-i",
                "remote",
                "--",
                "/bin/busybox",
                "cat",
            ],
            input=b"binary\x00remote\xff\n",
            capture_output=True,
            timeout=15,
            check=False,
        )
        assert piped.returncode == 0 and piped.stdout == b"binary\x00remote\xff\n", (
            piped.stdout,
            piped.stderr,
        )
        checked(
            "interactive_pipe_preserves_binary_input_output_and_eof_over_reverse_tls_channel"
        )

        shell = terminal("--", "/bin/sh")
        shell.write(b"echo PTY_READY; /bin/busybox stty size\n")
        shell.until(b"25 91\r\n")
        shell.resize(41, 117)
        shell.process.send_signal(signal.SIGWINCH)
        shell.write(b"/bin/busybox sleep 0.2; /bin/busybox stty size\n")
        shell.until(b"41 117\r\n")
        shell.write(b"exit 23\n")
        shell.finish(23)
        checked(
            "remote_pty_preserves_initial_size_resize_exit_and_local_terminal_restoration"
        )

        request = str(uuid.uuid4())
        command = 'n=0; if [ -e /tmp/stream-count ]; then n=$(/bin/busybox cat /tmp/stream-count); fi; n=$((n+1)); echo "$n" > /tmp/stream-count; echo DETACH_READY-$n; while [ ! -e /tmp/stream-release ]; do /bin/busybox sleep 0.1; done; echo RECOVERED-$n; exit 19'
        detached = terminal(
            "--request-id",
            request,
            "--attempt",
            attempt,
            "--",
            "/bin/sh",
            "-c",
            command,
        )
        detached.until(b"DETACH_READY-1\r\n")
        detached.process.kill()
        detached.process.wait(timeout=5)
        session.stop_daemon()
        assert process(owned)
        session.start()
        agent.terminate()
        agent.wait(timeout=15)
        agent = start_agent()
        resumed = terminal(
            "--request-id",
            request,
            "--attempt",
            attempt,
            "--",
            "/bin/sh",
            "-c",
            command,
        )
        resumed.until(b"DETACH_READY-1\r\n")
        session.command(
            "exec", "remote", "--", "/bin/busybox", "touch", "/tmp/stream-release"
        )
        resumed.finish(19)
        assert b"RECOVERED-1\r\n" in resumed.output
        assert (
            process(owned)
            and snapshot(attempt)["vmm"]["process"] == owned
            and disk.stat().st_ino == inode
        )
        checked(
            "detached_exec_survives_controller_and_agent_restarts_and_reattaches_to_the_original_command_and_vm"
        )

        bad = str(uuid.uuid4())
        status, _ = api(
            "POST",
            f"/v1/instances/{instance['id']}/exec",
            {
                "request_id": str(uuid.uuid4()),
                "expected_attempt": bad,
                "argv": ["/bin/busybox", "touch", "/tmp/wrong-attempt"],
            },
        )
        assert status == 409
        session.execute(
            "exec",
            "remote",
            "--attempt",
            bad,
            "--",
            "/bin/busybox",
            "touch",
            "/tmp/wrong-attempt",
            expected=1,
        )
        session.command(
            "exec", "remote", "--", "/bin/sh", "-c", "test ! -e /tmp/wrong-attempt"
        )
        status, _ = api(
            "POST",
            f"/v1/instances/{instance['id']}/exec",
            {"request_id": str(uuid.uuid4()), "argv": ["/bin/true"]},
        )
        assert status == 409
        checked(
            "wrong_or_missing_attempt_preconditions_reject_remote_command_creation_without_side_effects"
        )

        saved = json.loads((worker.root / "agent-status.json").read_bytes())
        epoch = api("GET", "/v1/health")[0]
        assert epoch == 200
        bad_session = {
            "node": node_id,
            "agent": saved["agent"],
            "controller_epoch": 999999,
        }
        assert tls("/worker/v1/attachments", {"session": bad_session})[0] in (409, 503)
        assert (
            tls(
                "/worker/v1/attachments", {"session": bad_session}, authenticated=False
            )[0]
            == 403
        )
        checked(
            "worker_attachment_listener_requires_client_identity_and_the_current_authenticated_session"
        )

        saturated = []
        report["channel_samples"] = []
        for index in range(8):
            command_line = f"echo SATURATED-{index}; " + (
                "/bin/busybox yes pressure" if index == 0 else LOOP
            )
            channel = terminal("--", "/bin/sh", "-c", command_line)
            saturated.append(channel)
            channel.until(f"SATURATED-{index}\r\n".encode())
            assert fcntl.fcntl(channel.slave, fcntl.F_GETFL) == channel.flags, (
                "CLI changed shared terminal descriptor flags while attached"
            )
            usage = api("GET", "/v1/health")[1]["remote_attachment_channels"]
            report["channel_samples"].append(usage)
            assert usage["active"] == index + 1, (
                usage,
                [p.process.poll() for p in saturated],
            )
        status, overflow = api(
            "POST",
            f"/v1/instances/{instance['id']}/exec",
            {
                "request_id": str(uuid.uuid4()),
                "expected_attempt": attempt,
                "argv": ["/bin/busybox", "touch", "/tmp/capacity-overflow"],
            },
        )
        assert status == 503, (status, overflow)
        started = time.monotonic()
        session.command("stop", "remote")
        assert not process(owned) and time.monotonic() - started < 15
        for channel in saturated:
            if channel.process.poll() is None:
                channel.process.kill()
                channel.process.wait(timeout=5)
        checked(
            "eight_active_channels_and_a_backpressured_reader_cannot_block_control_or_exceed_the_worker_attachment_limit"
        )
        session.command("start", "remote")
        replacement = wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )
        assert replacement["attempt"] != attempt
        session.execute(
            "exec",
            "remote",
            "--request-id",
            request,
            "--attempt",
            attempt,
            "--",
            "/bin/sh",
            "-c",
            command,
            expected=1,
        )
        session.command(
            "exec", "remote", "--", "/bin/busybox", "cat", "/tmp/stream-count"
        )
        session.command(
            "exec", "remote", "--", "/bin/sh", "-c", "test ! -e /tmp/capacity-overflow"
        )
        checked(
            "a_replaced_attempt_rejects_old_exec_replay_instead_of_creating_a_command_in_the_new_vm"
        )
        session.command("stop", "remote")
        session.command("rm", "remote")
        assert not (worker.root / "controller.db").exists()
        wait(lambda: not list((worker.root / "attempts").glob("*/status.json")))
        checked(
            "ordinary_remote_removal_collects_all_execution_files_without_a_worker_controller_database"
        )

        session.command(
            "run",
            "-d",
            "--node",
            node_id,
            "--name",
            "remote",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
            "base",
            "--",
            "-c",
            LOOP,
        )
        revocable = wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )
        revocable_vm = snapshot(revocable["attempt"])["vmm"]["process"]
        channel = terminal("--", "/bin/sh", "-c", "echo REVOKE_READY; " + LOOP)
        channel.until(b"REVOKE_READY\r\n")
        agent.send_signal(signal.SIGSTOP)
        try:
            session.command("cluster", "revoke", node_id)
            channel.process.wait(timeout=8)
        finally:
            if agent.poll() is None:
                agent.send_signal(signal.SIGCONT)
        assert channel.process.returncode != 0 and process(revocable_vm)
        channel.finish(1)
        assert session.health()
        checked(
            "revocation_closes_an_active_attachment_without_terminating_accepted_vm_execution_or_controller_control"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain actual failure and cleanup evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for terminal_session in terminals:
                if terminal_session.process.poll() is None:
                    terminal_session.process.kill()
                    terminal_session.process.wait(timeout=5)
                terminal_session.close()
            report["terminal_results"] = [
                {
                    "returncode": t.process.returncode,
                    "output_tail": bytes(t.output[-2048:]).decode(errors="replace"),
                }
                for t in terminals
            ]
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            for path in (worker.root / "attempts").glob("*/status.json"):
                saved = json.loads(path.read_bytes())
                if saved.get("vmm", {}).get("kind") == "running" and process(
                    saved["vmm"]["process"]
                ):
                    os.kill(saved["vmm"]["process"]["pid"], signal.SIGTERM)
            wait(
                lambda: all(
                    not process(json.loads(p.read_bytes())["supervisor"])
                    for p in (worker.root / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
            session.stop_daemon()
            report["processes"] = [p for observer in observers for p in observer.stop()]
            assert all(not process(p) for p in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain execution for inspection
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
