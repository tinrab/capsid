#!/usr/bin/env python3
"""Qualify an installed node over SSH, with explicit distinct-host and fixture modes."""

import argparse
import fcntl
import hashlib
import http.server
import json
import os
import select
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import threading
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_process import process
from acceptance_remote import distinct, identity, own_ssh
from release_bundle import digest, static_elf
from remote_node_probe import layout
from ssh_fixture import SshFixture
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent


class Guard(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"client-port-guard\n"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def workflow(args, root, fixture):
    client = root / "client-bin/cell"
    probe = (REPO / "scripts/remote_node_probe.py").read_text()
    token = uuid.uuid4().hex
    checksum = digest(args.archive)
    remote_root, remote_prefix, remote_state, unit = layout(token)
    checks, local_processes, children = [], {}, []
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(client),
        "archive_sha256": checksum,
        "driver_sha256": digest(Path(__file__)),
        "node_probe_sha256": hashlib.sha256(probe.encode()).hexdigest(),
        "fixture": fixture,
        "actual_separate_machine": False,
        "node_mutations_started": False,
        "last_session_logout_exercised": False,
        "token": token,
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "probe.py").write_text(probe)
    transport_tmp = root / "transport"
    transport_tmp.mkdir(mode=0o700)
    private_config = root / "ssh_config"
    controls = set()
    environment = dict(
        os.environ,
        PATH=str(root / "client-bin"),
        CELL_CONFIG_DIR=str(root / "config"),
        TMPDIR=str(transport_tmp),
    )
    guard, forwarding, observing = None, None, False
    next_observe = 0

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def remember():
        for record in own_ssh(private_config, controls):
            local_processes[(record["pid"], record["start_ticks"])] = record

    def run(argv, *, expected=0, stdin=None, observe=True, timeout=150):
        nonlocal next_observe, observing
        child = subprocess.Popen(
            [str(client), *map(str, argv)],
            stdin=stdin or subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=environment,
            start_new_session=True,
        )
        children.append(child)
        deadline = time.monotonic() + timeout
        while True:
            try:
                stdout, stderr = child.communicate(timeout=0.1)
                break
            except subprocess.TimeoutExpired:
                remember()
                if (
                    observe
                    and not observing
                    and report["node_mutations_started"]
                    and time.monotonic() >= next_observe
                ):
                    observing = True
                    try:
                        node("observe")
                    finally:
                        observing = False
                        next_observe = time.monotonic() + 0.5
                if time.monotonic() >= deadline:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.communicate()
                    raise
        remember()
        if child.returncode != expected:
            raise AssertionError(
                f"cell {argv[:4]} exited {child.returncode}:\n{stdout.decode(errors='replace')}\n{stderr.decode(errors='replace')}"
            )
        return stdout

    def remote(*argv, **kwargs):
        return run(["--context", "server", *argv], **kwargs)

    def node(mode, extra=None, stdin=None):
        command = shlex.join(
            ["python3", "-c", probe, mode, token, checksum, json.dumps(extra or {})]
        )
        return json.loads(remote("ssh", "--", command, stdin=stdin, observe=False))

    def wait(predicate, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.1)
        raise TimeoutError("expected installed remote-node state was not observed")

    def definition(path, release, port, bind):
        path.write_text(
            'name="web"\nkind="service"\nimage="app"\nentrypoint="/bin/sh"\n'
            f'command=["-c",{json.dumps(SERVER)}]\npublish=["{bind}:{port}:8080"]\negress="none"\nrestart="never"\n'
            f'[environment]\nVALUE="{release}"\n[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n'
            '[readiness]\nkind="http"\nport=8080\npath="/data"\ninterval_ms=100\ntimeout_ms=100\n'
        )

    try:
        source_config = Path(args.ssh_config).resolve(strict=True)
        if any(ord(c) < 32 for c in str(source_config)):
            raise ValueError("SSH config path must not contain control characters")
        include = str(source_config).replace("\\", "\\\\").replace('"', '\\"')
        private_config = root / "ssh_config"
        private_config.write_text(
            "Host *\n  BatchMode yes\n  StrictHostKeyChecking yes\n  ConnectTimeout 10\n"
            "  ConnectionAttempts 1\n  ControlMaster no\n  ControlPath none\n  ControlPersist no\n"
            "  ClearAllForwardings yes\n  RequestTTY no\n  ForwardAgent no\n  ForwardX11 no\n"
            f'Include "{include}"\n'
        )
        context = [
            "context",
            "add",
            "server",
            "--endpoint",
            args.endpoint,
            "--ssh-config",
            args.ssh_config,
            "--remote-cell",
            remote_prefix / "bin/cell",
            "--remote-socket",
            remote_state / "api.sock",
        ]
        context[context.index("--ssh-config") + 1] = private_config
        run(context, observe=False)
        report["endpoint"] = args.endpoint
        server = node("preflight")
        client_identity = identity()
        report["client_identity"], report["server_identity"] = client_identity, server
        if not fixture and not distinct(client_identity, server):
            report["result"] = "blocked"
            report["blocker"] = (
                "distinct boot and machine identities are required; no node files were created"
            )
            return report, 77
        if (
            server["system"] != "Linux"
            or server["architecture"] != "x86_64"
            or server["python"] < [3, 11, 0]
            or not server["kvm"]
            or not server["user_manager"]
        ):
            raise RuntimeError(f"server prerequisites failed: {server}")
        if not fixture and server["linger"] != "yes":
            report["result"] = "blocked"
            report["blocker"] = (
                "a persistent user manager is required; configure server lingering before acceptance"
            )
            return report, 77
        report["actual_separate_machine"] = not fixture and distinct(
            client_identity, server
        )
        checked(
            "server_identity_kvm_python_and_user_manager_preflight_pass_before_installation"
        )
        if args.preflight_only:
            report["result"] = "preflight_pass"
            return report, 0

        inputs = root / "inputs"
        image, spec, upload = (
            inputs / "caller-image.tar",
            inputs / "caller-service.toml",
            inputs / "caller-upload",
        )
        shutil.copyfile(REPO / "fixtures/oci/hello.oci.tar", image)
        upload.write_bytes(bytes(range(256)) * 4096)
        present = node("paths", {"paths": [str(image), str(spec), str(upload)]})
        assert not any(present.values()), present
        report["client_files_absent_on_server"] = True
        assert not shutil.which("firecracker", path=environment["PATH"])
        if fixture:
            try:
                with open("/dev/kvm", "rb+", buffering=0) as device:
                    fcntl.ioctl(device.fileno(), 0xAE00, 0)
            except OSError:
                report["client_kvm_unavailable"] = True
            else:
                raise AssertionError("fixture did not hide client KVM")
        checked(
            "caller_files_are_absent_on_server_and_client_path_contains_no_vm_tools"
        )
        report["node_mutations_started"] = True
        prepared = node("prepare")
        report["remote_root"] = prepared["root"]
        with args.archive.open("rb") as source:
            transfer = node("receive", stdin=source)
        assert (
            transfer["sha256"] == checksum
            and transfer["size_bytes"] == args.archive.stat().st_size
        )
        installed = node("install")
        assert installed["activated"] and installed["release"] == checksum
        assert json.loads(remote("ps", "--json")) == []
        checked(
            "archive_bytes_bootstrap_and_activate_the_verified_installed_service_over_host_ssh"
        )
        remote("image", "import", image, "--name", "app")
        bind = "127.0.0.2" if fixture else "127.0.0.1"
        for _ in range(10):
            port = node("port", {"host": bind})["port"]
            try:
                guard = http.server.ThreadingHTTPServer(("127.0.0.1", port), Guard)
                break
            except OSError:
                continue
        if guard is None:
            raise RuntimeError(
                "could not reserve a client port distinct from the server publication"
            )
        threading.Thread(target=guard.serve_forever, daemon=True).start()
        definition(spec, "one", port, bind)
        assert not node("paths", {"paths": [str(spec)]})[str(spec)]
        request = str(uuid.uuid4())
        first = json.loads(remote("deploy", spec, "--request-id", request, "--json"))
        instance, attempt = first["instance"]["id"], first["instance"]["attempt"]
        report["initial_selection"] = {
            "workload": first["workload"]["id"],
            "instance": instance,
            "attempt": attempt,
            "request": request,
        }
        publisher = first["publication"]["process"]
        assert node("http", {"host": bind, "port": port}) == {
            "status": 200,
            "body": "one\n",
        }
        assert fetch(port) == b"client-port-guard\n"
        checked(
            "caller_only_image_and_toml_transfer_as_bytes_and_publication_binds_on_server"
        )
        remote("cp", upload, f"{instance}:/tmp/upload")
        destination = inputs / "download"
        remote("cp", f"{instance}:/tmp/upload", destination)
        assert destination.read_bytes() == upload.read_bytes()
        assert remote("exec", instance, "--", "/bin/cat", "/tmp/starts") == b"once\n"
        assert b"release=one" in remote("logs", instance)
        checked(
            "installed_remote_exec_logs_and_binary_copy_work_with_client_only_paths"
        )
        for trial in range(3):
            forwarding_log = args.report_dir / f"forward-{trial}.log"
            with forwarding_log.open("wb") as output:
                forwarding = subprocess.Popen(
                    [str(client), "--context", "server", "forward", instance, "0:8080"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=output,
                    env=environment,
                    start_new_session=True,
                )
            children.append(forwarding)

            def forward_port():
                remember()
                for line in forwarding_log.read_text().splitlines():
                    if line.startswith("Forwarding "):
                        return int(line.split()[1].rsplit(":", 1)[1])
                return None

            local = wait(forward_port)
            wait(lambda: fetch(local) == b"one\n")
            assert local != port
            report["addresses"] = {
                "server_bind": bind,
                "server_port": port,
                "client_guard": port,
                "client_forward": local,
            }
            forwarding.send_signal(signal.SIGINT)
            try:
                assert forwarding.wait(timeout=15) == 0
            except subprocess.TimeoutExpired:
                report["forward_signal_state"] = {
                    line.split(":", 1)[0]: line.split(":", 1)[1].strip()
                    for line in Path(f"/proc/{forwarding.pid}/status")
                    .read_text()
                    .splitlines()
                    if line.startswith(
                        ("SigBlk:", "SigIgn:", "SigCgt:", "State:", "Threads:")
                    )
                }
                report["forward_wait_channel"] = (
                    Path(f"/proc/{forwarding.pid}/wchan").read_text().strip()
                )
                raise
        report["forward_interrupt_rounds"] = 3
        checked(
            "explicit_client_loopback_forward_reaches_server_while_same_numbered_client_port_stays_distinct"
        )

        before = node("observe")
        disconnected = subprocess.Popen(
            [str(client), "--context", "server", "logs", "-f", instance],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=environment,
            start_new_session=True,
        )
        children.append(disconnected)
        received = b""
        deadline = time.monotonic() + 10
        while b"release=one" not in received:
            if (
                time.monotonic() >= deadline
                or not select.select([disconnected.stdout], [], [], 1)[0]
            ):
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "remote logs did not establish an SSH attachment"
                    )
                continue
            data = os.read(disconnected.stdout.fileno(), 4096)
            if not data:
                raise RuntimeError("remote log attachment ended before interruption")
            received += data
        wait(lambda: own_ssh(private_config, controls))
        remember()
        for record in own_ssh(private_config, controls):
            if process(record):
                os.kill(record["pid"], signal.SIGTERM)
        os.killpg(disconnected.pid, signal.SIGTERM)
        disconnected.communicate(timeout=15)
        assert disconnected.returncode != 0
        time.sleep(0.2)
        replay = json.loads(remote("deploy", spec, "--request-id", request, "--json"))
        assert (
            replay["instance"]["attempt"] == attempt
            and replay["publication"]["process"] == publisher
        )
        after = node("observe")
        assert all(
            record in after["live_processes"] for record in before["live_processes"]
        )
        assert remote("exec", instance, "--", "/bin/cat", "/tmp/starts") == b"once\n"
        assert json.loads(run(["context", "ls", "--json"]))["active"] == "local"
        checked(
            "client_ssh_loss_preserves_actual_server_processes_and_replayed_deploy_cannot_duplicate_execution_or_retarget"
        )
        node("restart")
        wait(
            lambda: (
                json.loads(remote("workload", "inspect", "web"))["instance"]["attempt"]
                == attempt
            )
        )
        assert node("http", {"host": bind, "port": port})["body"] == "one\n"
        checked("installed_controller_restart_adopts_same_remote_vm_and_publisher")
        definition(spec, "two", port, bind)
        changed = json.loads(remote("deploy", spec, "--json"))
        assert changed["instance"]["attempt"] != attempt
        assert node("http", {"host": bind, "port": port})["body"] == "two\n"
        rolled = json.loads(
            remote("workload", "rollback", "web", first["revision"]["id"], "--json")
        )
        assert rolled["instance"]["spec"]["image"] == first["instance"]["spec"]["image"]
        assert node("http", {"host": bind, "port": port})["body"] == "one\n"
        retained = rolled["instance"]["id"]
        remote("exec", retained, "--", "/bin/sh", "-c", "echo persistent > /tmp/marker")
        remote("stop", retained)
        remote("start", retained)
        assert (
            remote("exec", retained, "--", "/bin/cat", "/tmp/marker") == b"persistent\n"
        )
        remote("workload", "rm", "web")
        assert json.loads(remote("ps", "--json")) == []
        checked(
            "installed_remote_update_pinned_rollback_stop_start_and_workload_removal_complete"
        )
        report["result"] = "diagnostic_pass"
        return report, 0
    except Exception:
        report["error"] = traceback.format_exc()
        return report, 1
    finally:
        if guard is not None:
            guard.shutdown()
            guard.server_close()
        for child in children:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
                child.communicate(timeout=15)
        try:
            if report["node_mutations_started"]:
                cleanup = node("cleanup")
                assert cleanup["removed"] and cleanup.get("all_processes_ended")
                report["remote_cleanup"] = cleanup
                dead = node("verify_dead", {"processes": cleanup["observed_processes"]})
                assert (
                    dead["all_processes_ended"]
                    and dead["boot_id"] == report["server_identity"]["boot_id"]
                )
                report["server_observed_processes"] = cleanup["observed_processes"]
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        remember()
        deadline = time.monotonic() + 12
        while (
            any(process(r) for r in local_processes.values())
            and time.monotonic() < deadline
        ):
            time.sleep(0.1)
        for record in local_processes.values():
            if process(record):
                os.kill(record["pid"], signal.SIGTERM)
        deadline = time.monotonic() + 3
        while (
            any(process(r) for r in local_processes.values())
            and time.monotonic() < deadline
        ):
            time.sleep(0.05)
        if any(process(r) for r in local_processes.values()):
            report["transport_cleanup_error"] = "owned SSH transports remain alive"
            report["result"] = "failed"
        report["observed_processes"] = list(local_processes.values())


def run_mode(args, root, fixture):
    report, code = workflow(args, root, fixture)
    if report.get("cleanup_error") or report.get("transport_cleanup_error"):
        code = 1
    report["state_root"] = None if code in (0, 77) else str(root)
    (args.report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if code == 1:
        print(
            report.get("error")
            or report.get("cleanup_error")
            or report.get("transport_cleanup_error"),
            file=sys.stderr,
        )
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--endpoint")
    target.add_argument("--fixture", action="store_true")
    parser.add_argument("--ssh-config", type=Path)
    parser.add_argument("--preflight-only", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--fixture-child", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not args.fixture and args.ssh_config is None:
        parser.error(
            "--endpoint requires an explicit --ssh-config with verified host keys"
        )
    if args.fixture and args.ssh_config is not None:
        parser.error("--fixture uses its own isolated SSH configuration")
    args.archive = args.archive.resolve(strict=True)
    args.report_dir = args.report_dir.absolute()
    if args.fixture_child:
        root = args.fixture_child
        metadata = json.loads((root / "fixture.json").read_bytes())
        args.endpoint, args.ssh_config = metadata["endpoint"], Path(metadata["config"])
        return run_mode(args, root, True)
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-accept-", default_dir="/var/tmp"))
    (root / "client-bin").mkdir(mode=0o700)
    (root / "inputs").mkdir(mode=0o700)
    with tarfile.open(args.archive, "r:gz") as archive:
        manifest = json.load(archive.extractfile("release.json"))
        cell = archive.extractfile("bin/cell")
        with (root / "client-bin/cell").open("xb") as target_file:
            shutil.copyfileobj(cell, target_file)
    client = root / "client-bin/cell"
    client.chmod(0o700)
    assert digest(client) == manifest["files"]["bin/cell"]["sha256"]
    static_elf(client)
    (root / "client-bin/ssh").symlink_to(shutil.which("ssh"))
    fixture = None
    code = 1
    try:
        if args.fixture:
            fixture = SshFixture(root / "ssh")
            server_path = ":".join(
                dict.fromkeys(
                    str(Path(shutil.which(name)).resolve().parent)
                    for name in ("python3", "systemctl", "loginctl")
                )
            )
            with fixture.server_config.open("a") as stream:
                stream.write(
                    f"SetEnv PATH={server_path}:/run/current-system/sw/bin:/usr/bin:/bin XDG_RUNTIME_DIR=/run/user/{os.getuid()}\n"
                )
            fixture.start()
            (root / "fixture.json").write_text(
                json.dumps(
                    {
                        "endpoint": "ssh://cell-test",
                        "config": str(fixture.client_config),
                    }
                )
            )
            busybox = os.environ["CELL_GUEST_BUSYBOX"]
            script = 'set -eu; bb=$1; inputs=$2; shift 2; "$bb" mount -t tmpfs -o size=128m tmpfs "$inputs"; "$bb" mount --bind /dev/null /dev/kvm; exec "$@"'
            command = [
                "unshare",
                "--user",
                "--map-root-user",
                "--mount",
                "--propagation",
                "private",
                busybox,
                "sh",
                "-c",
                script,
                "cell-client",
                busybox,
                str(root / "inputs"),
                sys.executable,
                str(Path(__file__).resolve()),
                "--fixture",
                "--fixture-child",
                str(root),
                "--archive",
                str(args.archive),
                "--report-dir",
                str(args.report_dir),
            ]
            if args.preflight_only:
                command.append("--preflight-only")
            code = subprocess.run(command, check=False).returncode
        else:
            if args.ssh_config is None:
                parser.error(
                    "--endpoint requires an explicit --ssh-config with verified host keys"
                )
            code = run_mode(args, root, False)
    finally:
        if fixture is not None:
            fixture.stop()
        if code in (0, 77):
            shutil.rmtree(root)
    return code


if __name__ == "__main__":
    sys.exit(main())
