#!/usr/bin/env python3
"""Exercise SSH contexts against real daemons, OpenSSH, HTTP upgrades, and KVM."""

import json
import os
import select
import shutil
import signal
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process, remember, stat
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, UnixHTTP
from host_prerequisites import prerequisites
from ssh_fixture import SshFixture


def transport_processes(root=None):
    records = {}
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            command = path.read_bytes()
            if b"capsid-ssh-" not in command and (
                root is None or str(root).encode() not in command
            ):
                continue
            fields = stat(path.parent.name)
            if fields[0] != "Z":
                record = {"pid": int(path.parent.name), "start_ticks": int(fields[19])}
                records[(record["pid"], record["start_ticks"])] = record
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
    return records


def ordinary_user():
    if os.geteuid() == 0:
        return "needs an ordinary user: sshd refuses a locked root, and no file mode keeps root out"
    return prerequisites()


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    parser.add_argument(
        "--readiness-probe",
        action="store_true",
        help="configure HTTP readiness for the forwarded instance; default tests an instance without a probe",
    )
    args = parser.parse_args()
    with suite(
        args,
        "capsid-remote-",
        requires=ordinary_user,
        topology="real loopback SSH server and two separate daemon stores on one host",
        forwarding_readiness_probe=args.readiness_probe,
    ) as report:
        root, directory = report.root, report.directory
        report["guest_assets"] = json.loads(args.assets.read_bytes())
        shutil.copyfile(__file__, directory / "driver.py")
        for name in ["node", "decoy", "client-bin", "config"]:
            (root / name).mkdir(mode=0o700)
        identities, clients = {}, []
        preexisting_transports = transport_processes()

        @report.defer
        def no_process_remains():
            deadline = time.monotonic() + 10
            while True:
                remaining = {
                    key: value
                    for key, value in transport_processes(root).items()
                    if key not in preexisting_transports
                }
                identities.update(remaining)
                if not remaining or time.monotonic() >= deadline:
                    break
                time.sleep(0.05)
            report["observed_processes"] = list(identities.values())
            if remaining:
                report["transport_cleanup_error"] = list(remaining.values())
                raise AssertionError("SSH transport processes outlived the suite")
            if report.passed:
                report.check(
                    "ssh_children_remote_helpers_and_private_connection_masters_terminate_after_cli_cleanup"
                )
            assert not any(process(record) for record in identities.values()), (
                "an owned process outlived the suite"
            )

        node = CliSession(
            args.capsid,
            root / "node",
            directory,
            args.assets,
        )
        decoy = CliSession(
            args.capsid,
            root / "decoy",
            directory,
            args.assets,
        )
        # Keep the two daemon log sequences separate.
        decoy.report_dir = directory / "decoy"
        decoy.report_dir.mkdir(mode=0o700)
        client = root / "client-bin/capsid"
        shutil.copyfile(args.capsid, client)
        client.chmod(0o700)
        (root / "client-bin/ssh").symlink_to(shutil.which("ssh"))
        fixture = SshFixture(root / "ssh")

        @report.defer
        def stop_nodes():
            try:
                node.socket_path.chmod(0o600)
                if node.daemon is None or node.daemon.poll() is not None:
                    node.start()
                remember(node.root, identities, ("attempts",))
                for value in node.json("ps"):
                    node.command("stop", value["id"])
                    node.command("rm", value["id"])
            finally:
                node.stop_daemon()
                decoy.stop_daemon()
                fixture.stop()

        @report.defer
        def stop_clients():
            for child in clients:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
                for stream in [child.stdin, child.stdout, child.stderr]:
                    if stream:
                        stream.close()

        env = dict(
            os.environ,
            CAPSID_CONFIG_DIR=str(root / "config"),
            PATH=str(root / "client-bin"),
        )

        def command(*argv, expected=0, input=None):
            result = subprocess.run(
                [str(client), *map(str, argv)],
                capture_output=True,
                input=input,
                text=isinstance(input, str) or input is None,
                env=env,
                timeout=90,
                check=False,
            )
            accepted = expected if isinstance(expected, frozenset) else {expected}
            if result.returncode not in accepted:
                raise AssertionError(
                    (argv, result.returncode, result.stdout, result.stderr)
                )
            return result

        def remote(*argv, expected=0, input=None):
            result = command(
                "--context", "server", *argv, expected=expected, input=input
            )
            assert "server" in (
                result.stderr
                if isinstance(result.stderr, str)
                else result.stderr.decode()
            )
            return result

        node.start()
        decoy.start()
        fixture.start()
        assert (
            json.loads(command("--json", "context", "ls").stdout)["active"] == "local"
        )
        command(
            "context",
            "add",
            "server",
            "--endpoint",
            "ssh://capsid-test",
            "--remote-socket",
            node.socket_path,
            "--remote-capsid",
            node.capsid,
            "--ssh-config",
            fixture.client_config,
        )
        command("context", "add", "decoy", "--endpoint", f"unix://{decoy.socket_path}")
        command("context", "use", "decoy")
        assert json.loads(remote("--json", "ps").stdout) == []
        assert json.loads(command("--json", "ps").stdout) == []
        assert (root / "config/contexts.json").stat().st_mode & 0o777 == 0o600
        command("--context", "server", "--socket", decoy.socket_path, "ps", expected=2)
        command("--context", "server", "doctor", expected=FAILURE)
        report.check(
            "explicit_context_overrides_active_default_and_conflicting_or_host_local_targets_fail_explicitly"
        )

        quoted = root / "remote ' executable"
        quoted.symlink_to(node.capsid)
        command(
            "context",
            "add",
            "quoted",
            "--endpoint",
            "ssh://capsid-test",
            "--remote-socket",
            node.socket_path,
            "--remote-capsid",
            quoted,
            "--ssh-config",
            fixture.client_config,
        )
        assert json.loads(command("--context", "quoted", "--json", "ps").stdout) == []
        report.check(
            "remote_helper_executes_a_literal_quoted_executable_path_through_the_actual_login_shell"
        )

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(
                pool.map(
                    lambda n: command(
                        "context",
                        "add",
                        f"node{n}",
                        "--endpoint",
                        f"unix://{root}/n{n}.sock",
                    ),
                    range(8),
                )
            )
        assert (
            len(json.loads(command("--json", "context", "ls").stdout)["contexts"]) == 12
        )
        report.check(
            "concurrent_cli_context_updates_preserve_all_entries_and_private_file_permissions"
        )

        assert remote("ssh", "--", "printf host-session").stdout == "host-session"
        assert decoy.json("ps") == []
        report.check(
            "host_ssh_uses_the_context_identity_without_a_daemon_or_guest_shell"
        )

        # Import a caller-owned layout through the byte-upload API.
        source = root / "client-only-image"
        shutil.copytree(args.layout.resolve(strict=True), source)
        remote("image", "import", source, "--name", "app")
        assert node.json("image", "ls")
        assert decoy.json("image", "ls") == []
        assert not shutil.which("firecracker", path=env["PATH"])
        report.check(
            "caller_oci_layout_transfers_to_selected_server_with_no_local_vmm_tools_or_daemon_selection"
        )

        request = str(uuid.uuid4())
        remote(
            "run",
            "-d",
            "--name",
            "remote",
            "--request-id",
            request,
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            "app",
            "--",
            "-c",
            "echo remote-ready; while :; do sleep 1; done",
        )
        live = node.wait(
            lambda: (
                value
                if (value := node.inspect("remote"))["observed"]["kind"] == "running"
                else None
            )
        )
        remember(node.root, identities, ("attempts",))
        assert "remote-ready" in remote("logs", "remote").stdout
        assert (
            remote(
                "exec",
                "remote",
                "--",
                "/bin/sh",
                "-c",
                "printf guest-session; exit 17",
                expected=17,
            ).stdout
            == "guest-session"
        )
        report.check(
            "run_inspect_logs_and_noninteractive_exec_use_real_remote_vm_and_preserve_exit_status"
        )

        trace = directory / "client.strace"
        traced = subprocess.run(
            [
                shutil.which("strace"),
                "-f",
                "-e",
                "trace=%file,connect,execve,ioctl",
                "-o",
                str(trace),
                str(client),
                "--context",
                "server",
                "--json",
                "ps",
            ],
            capture_output=True,
            text=True,
            env=env,
            timeout=30,
            check=False,
        )
        assert traced.returncode == 0, traced.stderr
        calls = trace.read_text()
        assert '"/dev/kvm"' not in calls
        assert "KVM_" not in calls
        assert str(node.root / "controller.db") not in calls
        assert str(decoy.socket_path) not in calls
        assert '"ssh"' in calls or '/ssh"' in calls
        report.check(
            "traced_remote_cli_opens_neither_local_kvm_nor_node_database_nor_decoy_socket"
        )

        payload = (bytes(range(256)) + b"\x00ssh-stream\xff") * 8192
        streamed = remote(
            "exec", "-i", "remote", "--", "/bin/busybox", "cat", input=payload
        )
        assert streamed.stdout == payload
        report.check(
            "binary_stdin_stdout_http_upgrade_preserves_backpressure_and_eof_over_ssh"
        )

        import fcntl
        import pty
        import struct
        import termios

        master, slave = pty.openpty()
        try:
            fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 25, 91, 0, 0))
            original = termios.tcgetattr(slave)
            with (directory / "terminal.err").open("wb") as error:
                terminal = subprocess.Popen(
                    [
                        str(client),
                        "--context",
                        "server",
                        "exec",
                        "-it",
                        "remote",
                        "--",
                        "/bin/busybox",
                        "stty",
                        "size",
                    ],
                    stdin=slave,
                    stdout=slave,
                    stderr=error,
                    env=env,
                )
                clients.append(terminal)
                assert terminal.wait(timeout=15) == 0
            output = os.read(master, 65536)
            assert output == b"25 91\r\n", output
            assert termios.tcgetattr(slave) == original
        finally:
            os.close(master)
            os.close(slave)
        report.check(
            "interactive_guest_pty_receives_laptop_terminal_dimensions_and_restores_local_terminal"
        )

        session_id = str(uuid.uuid4())
        execution = [
            "exec",
            "-i",
            "remote",
            "--request-id",
            session_id,
            "--",
            "/bin/sh",
            "-c",
            "echo once >> /tmp/reconnect-count; echo EXEC_STARTED; while [ ! -e /tmp/finish-exec ]; do sleep 1; done; echo EXEC_FINISHED",
        ]
        with (directory / "disconnected-exec.err").open("wb") as error:
            active = subprocess.Popen(
                [str(client), "--context", "server", *execution],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=error,
                env=env,
            )
            clients.append(active)
            deadline = time.monotonic() + 15
            output = b""
            while b"EXEC_STARTED" not in output and time.monotonic() < deadline:
                if select.select([active.stdout], [], [], 0.1)[0]:
                    output += os.read(active.stdout.fileno(), 65536)
            assert b"EXEC_STARTED" in output, output
            fixture.disconnect()
            assert active.wait(timeout=15) != 0
        assert (
            remote("exec", "remote", "--", "/bin/cat", "/tmp/reconnect-count").stdout
            == "once\n"
        )
        remote("exec", "remote", "--", "/bin/busybox", "touch", "/tmp/finish-exec")
        resumed = remote(*execution)
        assert "EXEC_STARTED" in resumed.stdout and "EXEC_FINISHED" in resumed.stdout
        assert (
            remote("exec", "remote", "--", "/bin/cat", "/tmp/reconnect-count").stdout
            == "once\n"
        )
        report.check(
            "actual_ssh_session_loss_disconnects_attachment_and_same_request_reattaches_without_reexecuting_guest_command"
        )

        source_file = root / "caller-file"
        source_file.write_bytes(payload)
        upload = str(uuid.uuid4())
        remote("cp", source_file, "remote:/tmp/remote-file", "--request-id", upload)
        destination = root / "download"
        remote("cp", "remote:/tmp/remote-file", destination)
        assert destination.read_bytes() == payload
        remote("cp", source_file, "remote:/tmp/remote-file", "--request-id", upload)
        report.check(
            "bidirectional_file_copy_and_upload_receipts_transfer_caller_bytes_over_remote_http_upgrade"
        )

        node_port = unused_port()
        program = "/bin/busybox mkdir -p /tmp/www; echo forwarded > /tmp/www/data; exec /bin/busybox httpd -f -p 8080 -h /tmp/www"
        remote(
            "run",
            "-d",
            "--name",
            "http",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            *(["--readiness-http", "8080:/data"] if args.readiness_probe else []),
            "-p",
            f"{node_port}:8080",
            "app",
            "--",
            "-c",
            program,
        )
        node.wait(lambda: fetch(node_port) == b"forwarded\n")
        remember(node.root, identities, ("attempts",))
        forwarding_log = directory / "forward.err"
        with forwarding_log.open("wb") as error:
            forwarding = subprocess.Popen(
                [str(client), "--context", "server", "forward", "http", "0:8080"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=error,
                env=env,
            )
        clients.append(forwarding)

        def local_port():
            for line in forwarding_log.read_text().splitlines():
                if line.startswith("forwarding "):
                    return int(line.split()[1].rsplit(":", 1)[1])
            return None

        port = node.wait(local_port)
        node.wait(lambda: fetch(port) == b"forwarded\n")
        remote("cp", source_file, "http:/tmp/www/large")
        import socket

        with socket.create_connection(("127.0.0.1", port), timeout=10) as stream:
            stream.sendall(
                b"GET /large HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
            )
            stream.shutdown(socket.SHUT_WR)
            response = b""
            while part := stream.recv(65536):
                response += part
            assert response.split(b"\r\n\r\n", 1)[1] == payload
        # Any port may be forwarded but the guest API's.
        old_http = node.inspect("http")
        connection = UnixHTTP(node.socket_path)
        try:
            connection.request(
                "GET",
                f"/v1/instances/{old_http['id']}/tcp/7377",
                headers={"Connection": "upgrade", "Upgrade": "capsid-tcp-v1"},
            )
            response = connection.getresponse()
            refusal = response.read()
            assert b"rejected the forwarding" in refusal, (response.status, refusal)
        finally:
            connection.close()
        remote("stop", "http")
        remote("rm", "http")
        remote(
            "run",
            "-d",
            "--name",
            "http",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--egress",
            "none",
            "--entrypoint",
            "/bin/sh",
            "-p",
            f"{node_port}:8080",
            "app",
            "--",
            "-c",
            program,
        )
        node.wait(lambda: fetch(node_port) == b"forwarded\n")
        assert node.inspect("http")["id"] != old_http["id"]
        assert fetch(port) is None
        forwarding.send_signal(signal.SIGINT)
        assert forwarding.wait(timeout=15) == 0
        remote("stop", "http")
        remote("rm", "http")
        report.check(
            "explicit_laptop_loopback_forwarding_preserves_large_half_closed_streams_and_cannot_retarget_a_reused_instance_name"
        )

        command("context", "use", "server")
        assert json.loads(command("--json", "ps").stdout)[0]["id"] == live["id"]
        assert (
            json.loads(command("--socket", decoy.socket_path, "--json", "ps").stdout)
            == []
        )
        node.crash_daemon()
        node.start()
        assert (
            json.loads(remote("--json", "inspect", "remote").stdout)["attempt"]
            == live["attempt"]
        )
        report.check(
            "active_remote_context_and_explicit_local_socket_remain_distinct_across_controller_restart"
        )

        # A new CLI must authenticate again and reject a changed host key.
        fixture.rotate_host_key()
        rejected = remote("--json", "ps", expected=FAILURE)
        assert "HOST IDENTIFICATION HAS CHANGED" in rejected.stderr
        assert node.inspect("remote")["attempt"] == live["attempt"]
        fixture.trust_host()
        assert (
            json.loads(remote("--json", "inspect", "remote").stdout)["attempt"]
            == live["attempt"]
        )
        report.check(
            "changed_host_keys_fail_verification_without_fallback_or_workload_restart"
        )

        fixture.authorized.write_text("")
        denied = remote("--json", "ps", expected=FAILURE)
        assert "Permission denied" in denied.stderr
        fixture.authorized.write_bytes(fixture.key.with_suffix(".pub").read_bytes())
        assert (
            json.loads(remote("--json", "ps").stdout)[0]["attempt"] == live["attempt"]
        )
        report.check(
            "failed_ssh_authentication_does_not_fall_back_to_active_or_local_daemon"
        )

        # The same process identity lacks permission; rootless sshd uses this account.
        node.socket_path.chmod(0)
        denied = remote("--json", "ps", expected=FAILURE)
        assert (
            "remote daemon socket" in denied.stderr and "socket access" in denied.stderr
        )
        node.socket_path.chmod(0o600)
        report.check(
            "remote_unix_socket_permissions_fail_with_an_actionable_server_path"
        )

        # An unavailable target must not redirect a mutation to the decoy daemon.
        fixture.stop()
        remote("stop", "remote", expected=FAILURE)
        assert node.inspect("remote")["observed"]["kind"] == "running"
        assert decoy.json("ps") == []
        fixture.start()
        remote("stop", "remote")
        remote("cp", "remote:/tmp/remote-file", root / "stopped-download")
        assert (root / "stopped-download").read_bytes() == payload
        remote("rm", "remote")
        remember(node.root, identities, ("attempts",))
        node.wait(lambda: all(not process(record) for record in identities.values()))
        report.check(
            "ssh_outage_preserves_workload_and_target_then_stopped_copy_and_removal_confirm_cleanup"
        )
        report.succeed()


if __name__ == "__main__":
    main()
