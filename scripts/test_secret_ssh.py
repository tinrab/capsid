#!/usr/bin/env python3
"""Verify managed secrets through actual pinned OpenSSH contexts using private RAM-backed state."""

import argparse
import hashlib
import http.client
import http.server
import json
import os
import shutil
import signal
import socket
import socketserver
import subprocess
import threading
import time
import traceback
import uuid
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import scratch as test_scratch
from cli_session import UnixHTTP
from node_observer import NodeObserver
from remote_node_probe import live
from ssh_fixture import SshFixture

REPO = Path(__file__).resolve().parent.parent


@contextmanager
def drop_secret_reply(path, upstream):
    """Lose one committed reply; retain only its nonsecret request and reference."""
    dropped, errors = [], []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_arguments):
            pass

        def do_GET(self):
            self.forward()

        def do_POST(self):
            self.forward()

        def forward(self):
            connection = UnixHTTP(upstream)
            try:
                size = int(self.headers.get("Content-Length", "0"))
                assert 0 <= size <= 65536
                body = self.rfile.read(size)
                headers = {
                    name: self.headers[name]
                    for name in [
                        "content-type",
                        "x-cell-secret-request",
                        "x-cell-secret-expected",
                    ]
                    if name in self.headers
                }
                connection.request(self.command, self.path, body, headers)
                response = connection.getresponse()
                reply = response.read(65537)
                assert len(reply) <= 65536
                if (
                    self.command == "POST"
                    and self.path == "/v1/secrets/lost"
                    and response.status == 200
                    and not dropped
                ):
                    dropped.append(
                        {
                            "request_id": self.headers["x-cell-secret-request"],
                            "metadata": json.loads(reply),
                        }
                    )
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                self.send_response(response.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)
            except Exception:  # noqa: BLE001 - expose fixture errors after owned-server cleanup
                errors.append(traceback.format_exc())
                self.close_connection = True
            finally:
                connection.close()

    with socketserver.UnixStreamServer(str(path), Handler) as server:
        path.chmod(0o600)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        thread.start()
        try:
            yield SimpleNamespace(dropped=dropped, errors=errors)
        finally:
            server.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive()
            path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--tools", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    source = args.cell.resolve(strict=True)
    checks, daemons, transports = [], [], {}
    values = [("ssh-secret-fixture-" + uuid.uuid4().hex).encode() for _ in range(4)] + [
        os.urandom(65536)
    ]
    result = {"result": "running", "actual_separate_host": False, "storage": "tmpfs"}
    with test_scratch.TemporaryDirectory(prefix="cs-", dir="/dev/shm") as temporary:
        root = Path(temporary)
        remote, decoy = root / "r", root / "l"
        keys = root / "keys"
        keys.mkdir(mode=0o700)
        master, local_key = keys / "remote.key", keys / "local.key"
        client_dir = root / "client"
        client_dir.mkdir()
        client = client_dir / "cell"
        shutil.copyfile(source, client)
        client.chmod(0o700)
        (client_dir / "ssh").symlink_to(shutil.which("ssh"))
        scratch = root / "tmp"
        scratch.mkdir(mode=0o700)
        client_env = {
            **os.environ,
            "CELL_CONFIG_DIR": str(root / "config"),
            "TMPDIR": str(scratch),
            "PATH": str(client_dir),
        }
        client_env.pop("CELL_GUEST_ASSETS", None)
        server_env = {
            **os.environ,
            "PATH": str(args.tools.resolve(strict=True))
            + os.pathsep
            + os.environ["PATH"],
        }
        server_env.pop("CELL_GUEST_ASSETS", None)
        fixture = SshFixture(root / "ssh")
        session = SimpleNamespace(root=remote, daemon=None)
        observer = NodeObserver(session)
        active = None

        def wait(probe, timeout=30):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                value = probe()
                if value:
                    return value
                time.sleep(0.05)
            raise AssertionError(
                "SSH secret acceptance did not reach the expected state"
            )

        watching = threading.Event()

        def scan_transports():
            while not watching.wait(0.02):
                for entry in Path("/proc").glob("[0-9]*/cmdline"):
                    try:
                        if os.fsencode(root) not in entry.read_bytes():
                            continue
                        pid = int(entry.parent.name)
                        if pid == os.getpid():
                            continue
                        fields = (
                            (entry.parent / "stat")
                            .read_text()
                            .rsplit(") ", 1)[1]
                            .split()
                        )
                        identity = {"pid": pid, "start_ticks": int(fields[19])}
                        transports[(pid, identity["start_ticks"])] = identity
                    except (FileNotFoundError, ProcessLookupError, PermissionError):
                        pass

        watcher = threading.Thread(target=scan_transports, daemon=True)
        watcher.start()

        def run(arguments, data=b"", success=True, endpoint="server"):
            command = [
                str(client),
                *(["--context", endpoint] if endpoint else []),
                *map(str, arguments),
            ]
            completed = subprocess.run(
                command,
                input=data,
                capture_output=True,
                env=client_env,
                timeout=60,
                check=False,
            )
            assert all(
                value not in completed.stdout + completed.stderr for value in values
            )
            assert (completed.returncode == 0) is success, completed.stderr.decode(
                errors="replace"
            )
            return completed.stdout

        def local(arguments, data=b""):
            completed = subprocess.run(
                [
                    str(source),
                    "--socket",
                    str(remote / "api.sock"),
                    *map(str, arguments),
                ],
                input=data,
                capture_output=True,
                env=server_env,
                timeout=20,
                check=True,
            )
            assert all(
                value not in completed.stdout + completed.stderr for value in values
            )
            return completed.stdout

        def start(node, selected):
            log = root / f"daemon-{len(daemons)}.log"
            with log.open("wb") as output:
                child = subprocess.Popen(
                    [
                        str(source),
                        "--socket",
                        str(node / "api.sock"),
                        "daemon",
                        "--state-dir",
                        str(node),
                        "--secret-key-file",
                        str(selected),
                        "--diagnostic-unjailed",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=output,
                    env=server_env,
                )
            daemons.append(child)

            def healthy():
                assert child.poll() is None, log.read_text()
                connection = UnixHTTP(node / "api.sock")
                try:
                    connection.request("GET", "/v1/health")
                    return connection.getresponse().status == 200
                except (OSError, http.client.HTTPException):
                    return False
                finally:
                    connection.close()

            wait(healthy)
            if node == remote:
                session.daemon = child
            return child

        def reference(metadata):
            return f"{metadata['reference']['id']}:{metadata['reference']['revision']}"

        def checked(name):
            checks.append(name)

        try:
            for selected in [master, local_key]:
                subprocess.run(
                    [str(source), "secret", "keygen", "--output", str(selected)],
                    env=server_env,
                    capture_output=True,
                    check=True,
                )
            master_bytes = master.read_bytes()
            active = start(remote, master)
            start(decoy, local_key)
            fixture.start()
            quoted = root / "remote ' cell"
            quoted.symlink_to(source)
            for name, sock in [
                ("server", remote / "api.sock"),
                ("loss", root / "loss.sock"),
            ]:
                run(
                    [
                        "context",
                        "add",
                        name,
                        "--endpoint",
                        "ssh://cell-test",
                        "--remote-socket",
                        sock,
                        "--remote-cell",
                        quoted,
                        "--ssh-config",
                        fixture.client_config,
                    ],
                    endpoint=None,
                )
            run(
                [
                    "context",
                    "add",
                    "decoy",
                    "--endpoint",
                    f"unix://{decoy / 'api.sock'}",
                ],
                endpoint=None,
            )
            run(["context", "use", "decoy"], endpoint=None)
            assert json.loads(run(["secret", "ls", "--json"], endpoint=None)) == []
            forbidden = root / "forbidden.key"
            run(["secret", "keygen", "--output", forbidden], success=False)
            assert not forbidden.exists()
            checked(
                "pinned_ssh_context_uses_a_quoted_remote_helper_overrides_the_local_default_and_refuses_remote_keygen"
            )

            create = str(uuid.uuid4())
            put = ["secret", "put", "database", "--request-id", create, "--json"]
            first = json.loads(run(put, values[0]))
            assert json.loads(run(put, values[0])) == first
            run(put, values[1], success=False)
            updated = json.loads(
                run(
                    [
                        "secret",
                        "put",
                        "database",
                        "--expect",
                        reference(first),
                        "--json",
                    ],
                    values[1],
                )
            )
            assert json.loads(run(put, values[0])) == first
            assert json.loads(run(["secret", "inspect", "database"])) == updated
            run(
                ["secret", "put", "database", "--expect", reference(first)],
                values[0],
                success=False,
            )
            assert json.loads(run(["secret", "ls", "--json"], endpoint=None)) == []
            checked(
                "ssh_raw_secret_create_compare_and_set_update_and_old_request_replay_preserve_the_remote_catalogue_only"
            )

            binary_request = str(uuid.uuid4())
            binary_put = [
                "secret",
                "put",
                "binary",
                "--request-id",
                binary_request,
                "--json",
            ]
            binary = json.loads(run(binary_put, values[4]))
            assert json.loads(run(binary_put, values[4])) == binary
            changed = values[4][:-1] + bytes([values[4][-1] ^ 1])
            run(binary_put, changed, success=False)
            run(["secret", "put", "too-large"], values[4] + b"x", success=False)
            assert "too-large" not in {
                item["name"] for item in json.loads(local(["secret", "ls", "--json"]))
            }
            checked(
                "exact_64k_binary_bytes_replay_over_ssh_and_changed_or_oversized_input_is_refused"
            )

            loss_request = str(uuid.uuid4())
            loss_put = ["secret", "put", "lost", "--request-id", loss_request, "--json"]
            with drop_secret_reply(root / "loss.sock", remote / "api.sock") as proxy:
                run(loss_put, values[2], success=False, endpoint="loss")
                assert len(proxy.dropped) == 1 and not proxy.errors
                lost = proxy.dropped[0]["metadata"]
                assert json.loads(run(loss_put, values[2], endpoint="loss")) == lost
                result["lost_create"] = proxy.dropped[0]
            update_request = str(uuid.uuid4())
            loss_update = [
                "secret",
                "put",
                "lost",
                "--expect",
                reference(lost),
                "--request-id",
                update_request,
                "--json",
            ]
            with drop_secret_reply(root / "loss.sock", remote / "api.sock") as proxy:
                run(loss_update, values[3], success=False, endpoint="loss")
                assert len(proxy.dropped) == 1 and not proxy.errors
                accepted = proxy.dropped[0]["metadata"]
                assert (
                    json.loads(run(loss_update, values[3], endpoint="loss")) == accepted
                )
                result["lost_update"] = proxy.dropped[0]
            assert json.loads(run(loss_put, values[2])) == lost
            assert json.loads(run(["secret", "inspect", "lost"])) == accepted
            checked(
                "committed_secret_create_and_update_replies_can_be_lost_over_ssh_and_retried_without_rewinding_the_current_revision"
            )

            trace_tool = shutil.which("strace")
            assert trace_tool is not None
            trace = root / "client.trace"
            traced = subprocess.run(
                [
                    trace_tool,
                    "-f",
                    "-e",
                    "trace=%file,connect,execve,ioctl",
                    "-o",
                    str(trace),
                    str(client),
                    "--context",
                    "server",
                    "secret",
                    "inspect",
                    "database",
                ],
                env=client_env,
                capture_output=True,
                timeout=20,
                check=True,
            )
            assert json.loads(traced.stdout) == updated
            calls = trace.read_bytes()
            for forbidden_path in [
                master,
                local_key,
                remote / "controller.db",
                decoy / "controller.db",
                Path("/dev/kvm"),
            ]:
                assert os.fsencode(forbidden_path) not in calls
            assert b"cell-ssh-" in calls and os.fsencode(scratch) in calls
            assert b'"/tmp/cell-ssh-' not in calls and master_bytes not in calls
            assert all(value not in calls for value in values)
            checked(
                "client_syscall_trace_uses_ram_scratch_and_reads_no_daemon_database_host_key_or_kvm_device"
            )

            fixture.rotate_host_key()
            run(
                ["secret", "put", "database", "--expect", reference(updated)],
                values[0],
                success=False,
            )
            assert json.loads(local(["secret", "inspect", "database"])) == updated
            assert json.loads(run(["secret", "ls", "--json"], endpoint=None)) == []
            fixture.trust_host()
            assert json.loads(run(["secret", "inspect", "database"])) == updated
            checked(
                "changed_ssh_host_key_is_refused_without_local_fallback_or_secret_mutation_until_the_fixture_pin_is_replaced"
            )

            script = (
                'printf "%s" "$TOKEN" | /bin/busybox sha256sum > /tmp/ssh-secret-proof; '
                "while :; do /bin/busybox sleep 1; done"
            )
            run(
                [
                    "run",
                    "-d",
                    "--prepared",
                    REPO / "fixtures/hello/prepared.json",
                    "--egress",
                    "none",
                    "--name",
                    "ssh-secret",
                    "--secret-env",
                    "TOKEN=" + reference(first),
                    "--readiness-file",
                    "/tmp/ssh-secret-proof",
                    "--",
                    "/bin/sh",
                    "-c",
                    script,
                ]
            )
            instance = json.loads(run(["inspect", "ssh-secret"]))
            assert (
                run(["exec", "ssh-secret", "--", "/bin/cat", "/tmp/ssh-secret-proof"])
                .decode()
                .split()[0]
                == hashlib.sha256(values[0]).hexdigest()
            )
            assert "TOKEN" not in instance["spec"]["env"]
            assert instance["spec"]["secret_environment"]["TOKEN"] == first["reference"]
            checked(
                "ssh_client_without_local_vmm_tools_runs_and_executes_a_remote_kvm_application_with_an_immutable_secret_reference"
            )
            run(["stop", "ssh-secret"])
            run(["rm", "ssh-secret"])
            active.terminate()
            assert active.wait(timeout=15) == 0
            active = start(remote, master)
            assert json.loads(run(put, values[0])) == first
            assert json.loads(run(binary_put, values[4])) == binary
            assert json.loads(run(["secret", "inspect", "database"])) == updated
            checked(
                "remote_daemon_restart_retains_ssh_replay_identity_and_binary_values_without_a_client_key_copy"
            )
            for owned in [remote, decoy, root / "config", root / "ssh"]:
                for path in owned.rglob("*"):
                    if path.is_file():
                        data = path.read_bytes()
                        assert master_bytes not in data and all(
                            value not in data for value in values
                        )
            for log in root.glob("daemon-*.log"):
                assert master_bytes not in log.read_bytes() and all(
                    value not in log.read_bytes() for value in values
                )
            assert master.read_bytes() == master_bytes
            checked(
                "daemon_state_contexts_ssh_configuration_traces_and_logs_exclude_managed_values_and_the_host_encryption_key"
            )
            result["result"] = "pass"
        finally:
            error = traceback.format_exc() if result["result"] != "pass" else None
            if active is not None and active.poll() is None:
                try:
                    local(["stop", "ssh-secret"])
                except subprocess.CalledProcessError:
                    pass
            for child in daemons:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
            fixture.stop()
            for identity in observer.stop():
                transports[(identity["pid"], identity["start_ticks"])] = identity
            watching.set()
            watcher.join(timeout=5)
            assert not watcher.is_alive()
            for identity in transports.values():
                if live(identity):
                    os.kill(identity["pid"], signal.SIGTERM)
            wait(lambda: all(not live(identity) for identity in transports.values()))
            result.update(
                {
                    "checks": checks,
                    "processes_ended": list(transports.values()),
                    "daemons_ended": [
                        {"pid": child.pid, "exit_code": child.returncode}
                        for child in daemons
                    ],
                    "ssh_server_exit": fixture.server.returncode
                    if fixture.server
                    else None,
                    "error": error,
                }
            )
            args.report.write_text(json.dumps(result, indent=2) + "\n")
    assert not root.exists()
    result["scratch_removed"] = True
    args.report.write_text(json.dumps(result, indent=2) + "\n")
    assert result["result"] == "pass", result.get("error")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
