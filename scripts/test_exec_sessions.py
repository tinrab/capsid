#!/usr/bin/env python3
"""Exercise interactive exec through the real CLI, Unix API, vsock, and guest PTY."""

import argparse
import fcntl
import json
import os
import pty
import select
import shutil
import signal
import struct
import subprocess
import sys
import termios
import time
import traceback
import uuid
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


class Terminal:
    def __init__(self, session, *arguments):
        self.master, self.slave = pty.openpty()
        self.resize(25, 91)
        self.original = termios.tcgetattr(self.slave)
        self.flags = fcntl.fcntl(self.slave, fcntl.F_GETFL)
        self.output = bytearray()
        self.process = subprocess.Popen(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "exec",
                "-it",
                *arguments,
            ],
            stdin=self.slave,
            stdout=self.slave,
            stderr=subprocess.PIPE,
            env=session.environment,
        )

    def resize(self, rows, columns):
        fcntl.ioctl(
            self.slave, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0)
        )

    def write(self, data):
        os.write(self.master, data)

    def until(self, marker, timeout=8):
        start = len(self.output)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if marker in self.output[start:]:
                return bytes(self.output[start:])
            if select.select([self.master], [], [], 0.05)[0]:
                self.output.extend(os.read(self.master, 65536))
            if marker in self.output[start:]:
                return bytes(self.output[start:])
            if self.process.poll() is not None:
                raise AssertionError(
                    (
                        self.process.returncode,
                        bytes(self.output),
                        self.process.stderr.read(),
                    )
                )
        raise TimeoutError((marker, bytes(self.output)))

    def finish(self, expected):
        code = self.process.wait(timeout=8)
        error = self.process.stderr.read()
        while select.select([self.master], [], [], 0)[0]:
            self.output.extend(os.read(self.master, 65536))
        assert code == expected, (code, bytes(self.output), error)
        assert termios.tcgetattr(self.slave) == self.original, (
            "CLI did not restore terminal settings"
        )
        assert fcntl.fcntl(self.slave, fcntl.F_GETFL) == self.flags, (
            "CLI did not restore input descriptor flags"
        )
        return error

    def close(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGHUP)
            self.process.wait(timeout=8)
        if self.process.stderr is not None:
            self.output.extend(b"\nCLI STDERR: " + self.process.stderr.read())
        self.process.stderr.close()
        os.close(self.master)
        os.close(self.slave)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--assets",
        type=Path,
        help="also verify streaming in a converted non-root OCI image",
    )
    parser.add_argument(
        "--identity", type=Path, default=REPO / "fixtures/oci/identity.oci.tar"
    )
    parser.add_argument(
        "--older-runtime",
        type=Path,
        help="optional management-v2 runtime built before streaming exec",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-exec-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    terminals, checks = [], []
    clean = False
    evidence = {}
    driver_sha256 = digest(Path(__file__))
    prepared_manifest = json.loads(args.prepared.read_text())
    guest_assets = (
        json.loads(args.assets.read_text()) if args.assets is not None else None
    )
    os.environ["CELL_EXEC_HOST_ONLY"] = "must-not-enter-guest"

    def command(*arguments, data=b"", expected=0):
        result = subprocess.run(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "exec",
                "-i",
                *arguments,
            ],
            input=data,
            capture_output=True,
            timeout=15,
            env=session.environment,
        )
        assert result.returncode == expected, (
            result.returncode,
            result.stdout,
            result.stderr,
        )
        return result

    def create(exec_id, argv, tty=False):
        connection = session.send(
            "/v1/instances/hello/exec-sessions",
            {
                "request_id": exec_id,
                "argv": argv,
                "overrides": {},
                "options": {"tty": tty, "stdin": True},
            },
        )
        try:
            response = connection.getresponse()
            result = json.loads(response.read())
            assert response.status == 200, result
            return result
        finally:
            connection.close()

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "hello",
            "-e",
            "VALUE=image",
            "-w",
            "/state",
            "--prepared",
            args.prepared,
        )
        initial = session.inspect("hello")
        session.wait(
            lambda: session.inspect("hello")["observed"].get("application_ready")
        )

        result = command(
            "hello",
            "--",
            "sh",
            "-c",
            "echo stdout; echo stderr >&2; exit 23",
            expected=23,
        )
        assert result.stdout == b"stdout\n" and b"stderr\n" in result.stderr, result
        checks.append("streamed_stdout_stderr_and_actual_exit_status")

        result = command(
            "hello",
            "--",
            "sh",
            "-c",
            '/bin/busybox id -u; pwd; echo "$VALUE|${CELL_EXEC_HOST_ONLY-unset}"',
        )
        assert result.stdout == b"0\n/state\nimage|unset\n", result
        result = command(
            "hello",
            "-u",
            "1001:1002",
            "-w",
            "/",
            "-e",
            "VALUE=exec",
            "--",
            "sh",
            "-c",
            '/bin/busybox id -u; /bin/busybox id -g; pwd; echo "$VALUE"',
        )
        assert result.stdout == b"1001\n1002\n/\nexec\n", result
        checks.append(
            "streaming_exec_inherits_guest_context_and_honors_image_local_overrides"
        )

        data = bytes(range(256)) * 2048
        result = command("hello", "--", "cat", data=data)
        assert result.stdout == data, (len(result.stdout), result.stderr)
        assert b"exceeded retained history" not in result.stderr
        evidence["binary_round_trip_bytes"] = len(data)
        checks.append("binary_pipe_input_backpressure_and_eof")

        result = command(
            "hello",
            "--",
            "sh",
            "-c",
            "/bin/busybox head -c 1048576 /dev/zero; cat",
            data=data,
        )
        assert result.stdout == bytes(1048576) + data, (
            len(result.stdout),
            result.stderr,
        )
        checks.append("simultaneous_output_and_blocked_input_do_not_deadlock")

        with open(os.devnull, "rb") as stdin:
            slow = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "exec",
                    "-i",
                    "hello",
                    "--",
                    "/bin/busybox",
                    "head",
                    "-c",
                    "1048576",
                    "/dev/zero",
                ],
                stdin=stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=session.environment,
            )
            time.sleep(3)
            stdout, stderr = slow.communicate(timeout=15)
        assert slow.returncode == 0 and stdout == bytes(1048576), (
            slow.returncode,
            len(stdout),
            stderr,
        )
        checks.append(
            "slow_reader_backpressure_preserves_all_output_without_stream_timeout"
        )

        source = root / "stdin.bin"
        source.write_bytes(data)
        with source.open("rb") as stdin:
            result = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "exec",
                    "-i",
                    "hello",
                    "--",
                    "cat",
                ],
                stdin=stdin,
                capture_output=True,
                timeout=15,
                env=session.environment,
            )
        assert result.returncode == 0 and result.stdout == data, result.stderr
        checks.append("regular_file_stdin")

        initial_size = Terminal(session, "hello", "--", "/bin/busybox", "stty", "size")
        terminals.append(initial_size)
        initial_size.finish(0)
        assert initial_size.output == b"25 91\r\n", initial_size.output
        checks.append("initial_terminal_size_applied_before_process_execution")

        request = str(uuid.uuid4())
        argv = [
            "sh",
            "-c",
            "echo once >> /state/backpressure-once; echo INPUT_BLOCKED; sleep 2; cat > /state/backpressure; echo INPUT_DONE",
        ]
        with source.open("rb") as stdin:
            blocked = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "exec",
                    "-i",
                    "hello",
                    "--request-id",
                    request,
                    "--",
                    *argv,
                ],
                stdin=stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=session.environment,
            )
            assert select.select([blocked.stdout], [], [], 8)[0], (
                "blocked-input command did not start"
            )
            assert blocked.stdout.readline() == b"INPUT_BLOCKED\n"
            time.sleep(0.1)
            blocked.send_signal(signal.SIGHUP)
            _, stderr = blocked.communicate(timeout=8)
            assert blocked.returncode == 1 and b"hung up" in stderr, (
                blocked.returncode,
                stderr,
            )
        result = command("hello", "--request-id", request, "--", *argv)
        assert b"INPUT_DONE\n" in result.stdout, result
        assert (
            session.command("exec", "hello", "--", "cat", "/state/backpressure-once")
            == "once\n"
        )
        checks.append(
            "disconnect_with_full_input_buffer_releases_attachment_without_replaying_command"
        )

        signalled = subprocess.Popen(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "exec",
                "-i",
                "hello",
                "--",
                "sh",
                "-c",
                "echo SIGNAL_READY; exec sleep 30",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        assert select.select([signalled.stdout], [], [], 8)[0], (
            "signal command did not start"
        )
        assert signalled.stdout.readline() == b"SIGNAL_READY\n"
        signalled.send_signal(signal.SIGINT)
        _, stderr = signalled.communicate(timeout=8)
        assert signalled.returncode == 130, (signalled.returncode, stderr)
        checks.append(
            "external_sigint_is_forwarded_to_pipe_command_and_actual_signal_exit_reported"
        )

        shell = Terminal(
            session,
            "hello",
            "-e",
            "PS1=",
            "--",
            "sh",
            "-c",
            "echo SHELL_READY; exec sh",
        )
        terminals.append(shell)
        shell.until(b"SHELL_READY")
        shell.write(b"test -t 0 && test -t 1 && test -t 2 && printf 'ALL_%s\\n' TTYS\n")
        shell.until(b"ALL_TTYS\r\n")
        shell.write(b"/bin/busybox stty size\n")
        shell.until(b"25 91\r\n")
        shell.write(b"trap '/bin/busybox stty size' WINCH; printf 'TRAP_%s\\n' READY\n")
        shell.until(b"TRAP_READY\r\n")
        shell.resize(41, 117)
        shell.process.send_signal(signal.SIGWINCH)
        for attempt in range(20):
            shell.write(b"/bin/busybox stty size\n")
            try:
                shell.until(b"41 117\r\n", timeout=0.2)
                break
            except TimeoutError:
                if attempt == 19:
                    raise
        checks.append("guest_controlling_terminal_and_window_resize")

        shell.write(b"sleep 30\n")
        time.sleep(0.15)
        shell.write(b"\x03")
        shell.write(b"printf 'INTERRUPT%s\\n' ED\n")
        shell.until(b"INTERRUPTED\r\n", timeout=3)
        shell.write(b"\x04")
        shell.finish(0)
        checks.append(
            "ctrl_c_targets_foreground_job_ctrl_d_exits_shell_and_terminal_restored"
        )

        request = str(uuid.uuid4())
        argv = [
            "sh",
            "-c",
            "echo once >> /state/once; echo DETACH_READY; sleep 1; echo finished > /state/finished; exit 17",
        ]
        detached = Terminal(session, "hello", "--request-id", request, "--", *argv)
        terminals.append(detached)
        detached.until(b"DETACH_READY")
        detached.process.send_signal(signal.SIGHUP)
        detached.finish(1)
        session.wait(
            lambda: (
                session.command(
                    "exec",
                    "hello",
                    "--",
                    "sh",
                    "-c",
                    "test ! -f /state/finished || cat /state/finished",
                )
                == "finished\n"
            )
        )
        reattached = Terminal(session, "hello", "--request-id", request, "--", *argv)
        terminals.append(reattached)
        reattached.finish(17)
        assert session.command("exec", "hello", "--", "cat", "/state/once") == "once\n"
        checks.append(
            "disconnect_keeps_command_alive_and_same_request_reattaches_without_replay"
        )

        conflict = command(
            "hello", "--request-id", request, "--", "echo", "different", expected=1
        )
        assert b"different command settings" in conflict.stderr
        conflict = session.execute(
            "exec", "hello", "--request-id", request, "--", *argv, expected=1
        )
        assert "streaming command" in conflict.stderr
        checks.append("request_identity_conflicts_and_cross_mode_reuse_rejected")

        request = str(uuid.uuid4())
        argv = [
            "sh",
            "-c",
            "echo once >> /state/restart; echo RESTART_READY; sleep 2; echo RESTART_DONE; exit 19",
        ]
        restarting = Terminal(session, "hello", "--request-id", request, "--", *argv)
        terminals.append(restarting)
        restarting.until(b"RESTART_READY")
        session.crash_daemon()
        restarting.finish(1)
        session.start()
        resumed = Terminal(session, "hello", "--request-id", request, "--", *argv)
        terminals.append(resumed)
        resumed.finish(19)
        assert (
            session.command("exec", "hello", "--", "cat", "/state/restart") == "once\n"
        )
        assert session.inspect("hello")["attempt"] == initial["attempt"]
        checks.append(
            "controller_crash_restores_local_terminal_and_preserves_guest_session"
        )

        request = str(uuid.uuid4())
        argv = [
            "sh",
            "-c",
            "/bin/busybox head -c 262144 /dev/zero; echo done > /state/overflow",
        ]
        assert create(request, argv)["kind"] == "exec_session"
        # An unclaimed command first backpressures output so a delayed initial
        # attachment cannot lose its prefix. After the bounded grace, it drains.
        time.sleep(0.2)
        assert (
            session.command(
                "exec",
                "hello",
                "--",
                "sh",
                "-c",
                "test ! -f /state/overflow || echo premature",
            )
            == ""
        )
        time.sleep(30)
        session.wait(
            lambda: (
                session.command(
                    "exec",
                    "hello",
                    "--",
                    "sh",
                    "-c",
                    "test ! -f /state/overflow || cat /state/overflow",
                )
                == "done\n"
            )
        )
        result = command("hello", "--request-id", request, "--", *argv)
        assert 0 < len(result.stdout) <= 65536 and set(result.stdout) == {0}
        assert b"exceeded retained history" in result.stderr, result.stderr
        evidence["detached_retained_bytes"] = len(result.stdout)
        checks.append("detached_output_drains_with_bounded_history_and_explicit_gap")

        result = command(
            "hello", "--request-id", request, "--output-offset", "262144", "--", *argv
        )
        assert (
            result.stdout == b"" and b"exceeded retained history" not in result.stderr
        ), result
        result = command(
            "hello",
            "--request-id",
            request,
            "--output-offset",
            "262145",
            "--",
            *argv,
            expected=1,
        )
        assert b"output offset is ahead" in result.stderr, result.stderr
        checks.append(
            "resume_offset_avoids_output_replay_and_future_offsets_are_rejected"
        )

        connection = UnixHTTP(session.socket_path)
        connection.request(
            "GET",
            f"/v1/instances/hello/exec-sessions/{uuid.uuid4()}/attach",
            headers={"Connection": "upgrade", "Upgrade": "cell-exec-v1"},
        )
        response = connection.getresponse()
        assert response.status == 404 and b"unknown command" in response.read()
        connection.close()
        checks.append("unknown_attachment_never_creates_a_command")

        for _ in range(16):
            result = create(str(uuid.uuid4()), ["sleep", "60"])
            assert result["kind"] == "exec_session", result
        result = create(
            str(uuid.uuid4()), ["sh", "-c", "echo forbidden > /state/overcapacity"]
        )
        assert result["kind"] == "error" and "concurrency limit" in result["message"], (
            result
        )
        assert (
            session.execute(
                "exec", "hello", "--", "cat", "/state/overcapacity", expected=1
            ).stdout
            == ""
        )
        assert session.inspect("hello")["observed"]["kind"] == "running"
        checks.append(
            "session_concurrency_bounded_before_side_effects_and_management_responsive"
        )

        session.command("stop", "hello")
        session.command("rm", "hello")
        assert json.loads(session.command("ps", "--json")) == []
        assert not list((root / "attempts").iterdir())
        checks.append("instance_stop_collects_attached_and_detached_commands")

        if args.older_runtime is not None:
            old = root / "old-prepared"
            old.mkdir()
            manifest = json.loads(args.prepared.read_text())
            for name in ("kernel", "runtime", "application"):
                source = (
                    args.older_runtime
                    if name == "runtime"
                    else args.prepared.parent / manifest[name]["path"]
                )
                shutil.copyfile(source, old / name)
                manifest[name] = {
                    "path": name,
                    "sha256": digest(source),
                    "size_bytes": source.stat().st_size,
                }
            (old / "prepared.json").write_text(json.dumps(manifest))
            session.command(
                "run", "-d", "--name", "older", "--prepared", old / "prepared.json"
            )
            result = command(
                "older",
                "--",
                "sh",
                "-c",
                "echo forbidden > /state/unsupported",
                expected=1,
            )
            assert b"does not support streaming exec" in result.stderr, result.stderr
            result = session.execute(
                "exec", "older", "--", "cat", "/state/unsupported", expected=1
            )
            assert result.stdout == "" and "No such file" in result.stderr, result
            evidence["older_runtime_sha256"] = manifest["runtime"]["sha256"]
            checks.append(
                "older_guest_capability_rejection_happens_before_command_creation"
            )
            session.command("stop", "older")
            session.command("rm", "older")

        if args.assets is not None:
            session.command("image", "import", args.identity, "--name", "identity")
            session.command("run", "-d", "--name", "image", "identity")
            result = command(
                "image",
                "--",
                "sh",
                "-c",
                'id -u; id -g; id -G; pwd; echo "$VALUE|${CELL_EXEC_HOST_ONLY-unset}"; cat /extra-only',
            )
            lines = result.stdout.decode().splitlines()
            assert lines[:2] == ["1001", "1002"] and set(
                map(int, lines[2].split())
            ) == {1002, 1003}, lines
            assert lines[3:] == ["/workspace", "image|unset", "supplementary-access"], (
                lines
            )
            checks.append(
                "converted_oci_streaming_inherits_named_user_supplementary_groups_environment_and_workdir"
            )
            nonroot = Terminal(
                session,
                "image",
                "--",
                "sh",
                "-c",
                "test -t 0 && test -t 1 && test -t 2 || exit 99; id -u; pwd; cat /extra-only; exit 13",
            )
            terminals.append(nonroot)
            nonroot.finish(13)
            assert (
                b"1001\r\n/workspace\r\nsupplementary-access\r\n" in nonroot.output
            ), nonroot.output
            checks.append(
                "converted_oci_nonroot_controlling_terminal_and_inherited_group_access"
            )
            evidence["identity_archive_sha256"] = digest(args.identity)
            session.command("stop", "image")
            session.command("rm", "image")
        clean = True
    finally:
        for terminal in terminals:
            terminal.close()
        for index, terminal in enumerate(terminals):
            (args.report_dir / f"terminal-{index}.log").write_bytes(terminal.output)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    for name in ("status.json", "serial-log.json", "supervisor.json"):
                        path = root / "attempts" / instance["attempt"] / name
                        if path.exists():
                            shutil.copyfile(
                                path, args.report_dir / f"{instance['attempt']}-{name}"
                            )
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "evidence": evidence,
            "host_kernel": os.uname().release,
            "cell_sha256": digest(session.cell),
            "driver_sha256": driver_sha256,
            "prepared": prepared_manifest,
            "guest_assets": guest_assets,
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm all VMMs and helpers stopped before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} streaming exec checks through real KVM")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
