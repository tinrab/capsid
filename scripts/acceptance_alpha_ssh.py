"""Run the alpha application workflows through a real SSH client without KVM."""

import http.client
import json
import os
import shutil
import subprocess
from pathlib import Path

from acceptance_http import fetch_ready, unused_port
from acceptance_process import process
from acceptance_remote import own_ssh
from ssh_fixture import SshFixture


def exercise(context, web_definition, job_definition):
    root = context.root
    fixture = SshFixture(root / "ssh")
    client_bin = root / "client-bin"
    client_bin.mkdir(mode=0o700)
    client = client_bin / "cell"
    shutil.copyfile(context.cell, client)
    client.chmod(0o700)
    (client_bin / "ssh").symlink_to(shutil.which("ssh"))
    environment = dict(
        context.environment,
        PATH=str(client_bin),
        CELL_CONFIG_DIR=str(root / "remote-config"),
    )
    for name in ("CELL_GUEST_ASSETS", "MKE2FS_CONFIG", "CELL_EGRESS"):
        environment.pop(name, None)
    busybox = Path(os.environ["CELL_GUEST_BUSYBOX"]).resolve(strict=True)
    wrapper = [
        str(Path(shutil.which("unshare")).resolve()),
        "--user",
        "--map-root-user",
        "--mount",
        "--propagation",
        "private",
        str(busybox),
        "sh",
        "-c",
        'set -eu; bb=$1; shift; "$bb" mount --bind /dev/null /dev/kvm; exec "$@"',
        "cell-alpha-client",
        str(busybox),
        str(client),
    ]
    controls, observed = set(), {}
    forwarding = None

    def remember():
        for record in own_ssh(fixture.client_config, controls):
            observed[(record["pid"], record["start_ticks"])] = record

    def run(*arguments, **kwargs):
        result = context.command([*wrapper, *arguments], env=environment, **kwargs)
        remember()
        return result

    def remote(*arguments, **kwargs):
        return run("--context", "server", *arguments, **kwargs)

    try:
        fixture.start()
        run(
            "context",
            "add",
            "server",
            "--endpoint",
            "ssh://cell-test",
            "--ssh-config",
            fixture.client_config,
            "--remote-cell",
            context.cell,
            "--remote-socket",
            context.state / "api.sock",
        )
        assert json.loads(remote("ps", "--json").stdout) is not None
        context.checked(
            "ssh_client_uses_only_cell_and_openssh_with_local_kvm_masked_and_no_local_daemon"
        )

        port = unused_port()
        web = root / "remote-web.toml"
        web.write_text(
            web_definition.replace('name = "web"', 'name = "remote-web"').replace(
                '"8080:80"', f'"{port}:80"'
            )
        )
        deployed = json.loads(remote("deploy", web, "--json").stdout)
        instance = deployed["instance"]["id"]
        before = json.loads(remote("inspect", instance).stdout)
        assert context.wait(lambda: fetch_ready(port, "/"))
        remote("logs", instance)
        payload = root / "client-input"
        payload.write_bytes(b"remote-copy\x00\xff")
        remote("cp", payload, f"{instance}:/tmp/remote-input")
        output = root / "client-output"
        remote("cp", f"{instance}:/tmp/remote-input", output)
        assert output.read_bytes() == payload.read_bytes()
        assert (
            remote(
                "exec", "-i", instance, "--", "/bin/cat", data=b"remote-stream\n"
            ).stdout
            == b"remote-stream\n"
        )
        context.checked(
            "same_archive_deploys_real_http_service_and_supports_remote_logs_exec_and_binary_copy"
        )

        forwarded_port = unused_port()
        forwarding = subprocess.Popen(
            [
                *wrapper,
                "--context",
                "server",
                "forward",
                instance,
                f"{forwarded_port}:80",
            ],
            env=environment,
            cwd=root,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        context.wait(lambda: fetch_ready(forwarded_port, "/"))
        connection = http.client.HTTPConnection("127.0.0.1", forwarded_port, timeout=3)
        connection.request("GET", "/")
        response = connection.getresponse()
        assert response.status == 200
        response.read()
        remember()
        assert own_ssh(fixture.client_config, controls), (
            "expected a live SSH data channel"
        )
        fixture.disconnect()
        try:
            connection.request("GET", "/")
            connection.getresponse()
        except (OSError, http.client.HTTPException):
            pass
        else:
            raise AssertionError("the explicitly disconnected SSH stream remained live")
        finally:
            connection.close()
        context.wait(lambda: fetch_ready(forwarded_port, "/"))
        forwarding.terminate()
        forwarding.wait(timeout=15)
        forwarding.stderr.close()
        forwarding = None
        context.checked(
            "ssh_forward_exposes_the_declared_guest_port_on_client_loopback"
        )

        assert (
            json.loads(remote("inspect", instance).stdout)["attempt"]
            == before["attempt"]
        )
        context.control("restart", context.unit)
        context.wait(lambda: context.local_ready())
        assert (
            json.loads(remote("inspect", instance).stdout)["attempt"]
            == before["attempt"]
        )
        assert fetch_ready(port, "/")
        context.checked(
            "ssh_reconnect_and_controller_restart_preserve_the_same_application_attempt"
        )

        trusted = fixture.known_hosts.read_bytes()
        fixture.known_hosts.write_text(
            f"[127.0.0.1]:{fixture.port} " + fixture.key.with_suffix(".pub").read_text()
        )
        refused = remote("ps", "--json", expected=1)
        assert b"server" in refused.stderr
        assert (
            b"host key" in refused.stderr.lower()
            or b"host identification" in refused.stderr.lower()
        )
        fixture.known_hosts.write_bytes(trusted)
        remote("ps", "--json")
        context.checked(
            "ssh_host_key_mismatch_is_refused_and_restoring_the_pinned_key_reconnects"
        )

        job = root / "remote-job.toml"
        job.write_text(
            job_definition.replace('name = "hello-job"', 'name = "remote-job"')
        )
        completed = json.loads(remote("deploy", job, "--json").stdout)
        repeated = json.loads(remote("deploy", job, "--json").stdout)
        assert completed["job_submission"] == repeated["job_submission"]
        remote("workload", "rm", "remote-job")
        remote("workload", "rm", "remote-web")
        context.checked(
            "same_finite_job_definition_runs_over_ssh_and_reapply_preserves_its_result"
        )
    finally:
        if forwarding is not None:
            if forwarding.poll() is None:
                forwarding.terminate()
                forwarding.wait(timeout=15)
            forwarding.stderr.close()
        remember()
        fixture.stop()
        context.wait(lambda: not any(process(record) for record in observed.values()))
        context.report["remote_observed_processes"] = list(observed.values())
        context.report["client_local_kvm_masked"] = True
        context.report["remote_fixture_same_physical_host"] = True
