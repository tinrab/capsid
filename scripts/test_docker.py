#!/usr/bin/env python3
"""Run instances in Docker containers through the Cell CLI and daemon.

With `--isolation gvisor`, every instance runs under the daemon's gVisor
runtime, which must pass its startup probe.
"""

import argparse
import fcntl
import json
import os
import pty
import signal
import struct
import subprocess
import sys
import termios
import urllib.request
from pathlib import Path

import scratch
from cli_session import CliSession
from cluster_fixture import free_endpoint

REPO = Path(__file__).resolve().parent.parent
IMAGE = "docker.io/library/alpine:3.22"
# CDI injects the host's glibc nvidia-smi, so GPU checks need a glibc image.
GPU_IMAGE = "docker.io/library/debian:13-slim"


def containers():
    """Names of Cell containers on this Docker host."""
    output = subprocess.run(
        [
            "docker",
            "ps",
            "--all",
            "--filter",
            "label=cell.instance",
            "--format",
            "{{.Names}}",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return set(output.split())


def volumes():
    output = subprocess.run(
        ["docker", "volume", "ls", "--quiet"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return set(output.split())


def container_volumes(root):
    """Volumes mounted by the containers of the Cell node at `root`.

    Other software on the Docker host may create volumes at any time, so the
    leak check follows only these.
    """
    ids = subprocess.run(
        ["docker", "ps", "--all", "--quiet", "--filter", f"label=cell.root={root}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    if not ids:
        return set()
    output = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            "{{range .Mounts}}{{if .Name}}{{.Name}} {{end}}{{end}}",
            *ids,
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return set(output.split())


def launch(session, *argv, expected=0, timeout=300, isolation="standard"):
    return session.execute(
        "run",
        "--runtime",
        "docker",
        "--isolation",
        isolation,
        "--egress",
        "none",
        *argv,
        expected=expected,
        timeout=timeout,
    )


def running(name, session):
    """Whether the instance's container is running."""
    container = f"cell-{session.inspect(name)['id']}"
    output = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.Running}}", container],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return output.strip() == "true"


def interactive(session, name, command):
    """Run `exec -it` on a pseudo-terminal and return what the terminal showed."""
    primary, secondary = pty.openpty()
    fcntl.ioctl(secondary, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 0, 0))
    process = subprocess.Popen(
        [
            str(session.cell),
            "--socket",
            str(session.socket_path),
            "exec",
            "-it",
            name,
            "--",
            "/bin/sh",
            "-c",
            command,
        ],
        stdin=secondary,
        stdout=secondary,
        stderr=secondary,
        env=session.environment,
    )
    os.close(secondary)
    output = b""
    try:
        while True:
            try:
                chunk = os.read(primary, 4096)
            except OSError:
                break
            if not chunk:
                break
            output += chunk
    finally:
        os.close(primary)
        process.wait(timeout=30)
    return process.returncode, output.decode(errors="replace")


def image_loaded(manifest):
    return (
        subprocess.run(
            ["docker", "image", "inspect", manifest], capture_output=True, check=False
        ).returncode
        == 0
    )


def observed(session, name):
    return session.inspect(name)["observed"]["kind"]


def fetch(endpoint):
    with urllib.request.urlopen(f"http://{endpoint}/", timeout=5) as response:
        return response.read().decode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument(
        "--isolation", choices=["standard", "gvisor"], default="standard"
    )
    parser.add_argument(
        "--gvisor-runtime",
        default="runsc",
        help="the Docker runtime for gVisor; runc checks only Cell's plumbing",
    )
    parser.add_argument("--gvisor-gpu-runtime", default="runsc-nvidia")
    parser.add_argument(
        "--gpu",
        action="store_true",
        help="also check GPU assignment; needs a GPU and a CDI spec",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    gvisor = args.isolation == "gvisor"
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    before = containers()
    # Docker bind-mounts state below this root, so the daemon must see it.
    base = Path(scratch.mkdtemp(prefix="cell-docker-", default_dir="/var/tmp"))
    root = base / "state"
    root.mkdir(mode=0o700)
    key = base / "secret.key"
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        diagnostic_unjailed=True,
        guest_assets=args.assets,
        daemon_args=[
            "--docker-socket",
            args.docker_socket,
            "--secret-key-file",
            key,
            *(["--gvisor-runtime", args.gvisor_runtime] if gvisor else []),
            *(
                ["--gvisor-gpu-runtime", args.gvisor_gpu_runtime]
                if gvisor and args.gpu
                else []
            ),
        ],
    )
    subprocess.run(
        [session.cell, "secret", "keygen", "--output", key],
        capture_output=True,
        check=True,
        timeout=10,
    )
    checks = []

    def check(name):
        checks.append(name)
        print(f"PASS: {name}", flush=True)

    def run(session, *argv, **options):
        return launch(session, *argv, isolation=args.isolation, **options)

    try:
        session.start()
        if gvisor:
            node = json.loads(session.command("node", "inspect"))
            assert "gvisor" in node["capabilities"], node
            check("gvisor_runtime_passes_its_probe")
        refused = session.execute(
            "run",
            "--runtime",
            "firecracker",
            "--isolation",
            "gvisor",
            "--rm",
            IMAGE,
            "--",
            "true",
            expected=None,
        )
        assert refused.returncode != 0, refused
        assert "gvisor isolation requires the docker runtime" in refused.stderr, refused
        check("firecracker_refuses_gvisor_isolation")

        session.command("pull", "--runtime", "docker", IMAGE, timeout=600)
        check("image_pulls_and_loads_into_docker")

        if args.gpu:
            session.command("pull", "--runtime", "docker", GPU_IMAGE, timeout=600)
            listed = run(
                session, "--rm", "--gpus", "1", GPU_IMAGE, "--", "nvidia-smi", "-L"
            )
            assert listed.stdout.startswith("GPU 0:"), listed
            check("a_gpu_reaches_the_container")

            node = json.loads(session.command("node", "inspect"))
            gpus = node["capacity"]["gpus"]
            for index in range(gpus):
                run(
                    session,
                    "-d",
                    "--name",
                    f"gpu-{index}",
                    "--gpus",
                    "1",
                    GPU_IMAGE,
                    "--",
                    "sleep",
                    "600",
                )
            waiter = subprocess.Popen(
                [
                    session.cell,
                    "--socket",
                    session.socket_path,
                    "run",
                    "--runtime",
                    "docker",
                    "--isolation",
                    args.isolation,
                    "--egress",
                    "none",
                    "-d",
                    "--name",
                    "gpu-waiter",
                    "--gpus",
                    "1",
                    GPU_IMAGE,
                    "--",
                    "sleep",
                    "600",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=session.environment,
            )
            try:
                waiter.wait(timeout=10)
                raise AssertionError("a run got a GPU that another instance holds")
            except subprocess.TimeoutExpired:
                pass
            session.command("stop", "gpu-0", timeout=120)
            try:
                waiter.wait(timeout=10)
                raise AssertionError("a stopped instance released its GPU")
            except subprocess.TimeoutExpired:
                pass
            session.command("rm", "gpu-0", timeout=120)
            assert waiter.wait(timeout=180) == 0, waiter.communicate()
            session.wait(
                lambda: observed(session, "gpu-waiter") == "running", timeout=60
            )
            for name in [f"gpu-{index}" for index in range(1, gpus)] + ["gpu-waiter"]:
                session.command("stop", name, timeout=120)
                session.command("rm", name, timeout=120)
            check("gpus_stay_assigned_until_removal")

        result = run(
            session,
            "--rm",
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            "echo hello; exit 3",
            expected=None,
        )
        assert result.returncode == 3, result
        assert "hello" in result.stdout, result
        check("run_reports_output_and_exit_code")

        stored = subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "secret",
                "put",
                "token",
                "--json",
            ],
            input=b"secret-value",
            capture_output=True,
            check=True,
            timeout=30,
        )
        reference = json.loads(stored.stdout)["reference"]
        reference = f"{reference['id']}:{reference['revision']}"
        result = run(
            session,
            "--rm",
            "--secret-env",
            f"TOKEN={reference}",
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            'test "$TOKEN" = secret-value && echo secret-ok',
        )
        assert "secret-ok" in result.stdout, result
        check("secret_environment_reaches_the_container")

        session.command(
            "volume", "create", "data", "--size", "64MiB", "--runtime", "docker"
        )
        mount = "volume=data,target=/data,mode=rw"
        run(
            session,
            "--rm",
            "--mount",
            mount,
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            "echo persisted > /data/value",
        )
        result = run(
            session, "--rm", "--mount", mount, IMAGE, "--", "cat", "/data/value"
        )
        assert result.stdout.strip() == "persisted", result
        session.command("volume", "rm", "data", timeout=120)
        session.wait(lambda: "data" not in session.command("volume", "ls"), timeout=60)
        check("docker_volumes_outlive_their_containers")

        endpoint = free_endpoint()
        server = (
            "echo served > /served; echo starting web; while true; do "
            "{ printf 'HTTP/1.0 200 OK\\r\\n\\r\\n'; cat /served; } | nc -l -p 8080; done"
        )
        run(
            session,
            "-d",
            "--name",
            "web",
            "-p",
            f"{endpoint}:8080",
            "--readiness-http",
            "8080:/",
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            server,
        )
        session.wait(lambda: observed(session, "web") == "running", timeout=60)
        assert session.wait(lambda: fetch(endpoint), timeout=30).strip() == "served"
        check("published_port_reaches_the_container")

        listed = session.command("ps")
        runtime = "docker+gvisor" if gvisor else "docker"
        assert any(
            line.split("\t")[0] == "web"
            and line.split("\t")[1] in ("running", "ready")
            and line.split("\t")[2] == runtime
            for line in listed.splitlines()
        ), listed
        if gvisor and args.gvisor_runtime != "runc":
            kernel = session.command("exec", "web", "--", "dmesg")
            assert "Starting gVisor" in kernel, kernel
            check("instances_run_on_the_gvisor_kernel")
        assert "starting web" in session.command("logs", "web")
        assert (
            session.command("exec", "web", "--", "cat", "/served").strip() == "served"
        )
        check("logs_and_exec_reach_the_container")

        code, screen = interactive(session, "web", "tty; echo interactive done")
        assert code == 0 and "/dev/pts/" in screen and "interactive done" in screen, (
            code,
            screen,
        )
        check("interactive_sessions_get_a_terminal")

        session.command("exec", "web", "--", "/bin/sh", "-c", "echo kept > /kept.txt")
        session.command("stop", "web", timeout=120)
        assert observed(session, "web") == "stopped"
        upload = base / "upload.txt"
        upload.write_text("uploaded\n")
        session.command("cp", upload, "web:/uploaded.txt", timeout=180)
        download = base / "download.txt"
        session.command("cp", "web:/kept.txt", download, timeout=180)
        assert download.read_text() == "kept\n", download.read_text()
        check("copy_reaches_a_stopped_container")
        session.command("start", "web", timeout=120)
        session.wait(lambda: observed(session, "web") == "running", timeout=60)
        assert (
            session.command("exec", "web", "--", "cat", "/kept.txt").strip() == "kept"
        )
        assert (
            session.command("exec", "web", "--", "cat", "/uploaded.txt").strip()
            == "uploaded"
        )
        assert session.wait(lambda: fetch(endpoint), timeout=30).strip() == "served"
        check("stop_and_start_keep_container_files")

        session.crash_daemon()
        session.start()
        session.wait(lambda: observed(session, "web") == "running", timeout=60)
        assert (
            session.command("exec", "web", "--", "cat", "/kept.txt").strip() == "kept"
        )
        check("a_restarted_daemon_adopts_a_running_container")

        attempt = session.inspect("web")["attempt"]
        status = json.loads((root / "attempts" / attempt / "status.json").read_text())
        os.kill(status["supervisor"]["pid"], signal.SIGKILL)
        session.wait(lambda: not running("web", session), timeout=60)
        session.wait(
            lambda: observed(session, "web") not in ("running", "pending"), timeout=60
        )
        check("a_container_without_its_supervisor_is_stopped")

        run(
            session,
            "-d",
            "--name",
            "flaky",
            "--restart",
            "on_failure",
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            "sleep 1; exit 1",
        )
        first = session.inspect("flaky")["attempt"]
        session.wait(lambda: session.inspect("flaky")["attempt"] != first, timeout=120)
        check("failed_containers_restart_by_policy")

        owned = container_volumes(root.resolve())
        assert owned, "the containers mount no docker volumes"
        for name in ("web", "flaky"):
            session.command("stop", name, timeout=120)
            session.command("rm", name, timeout=120)
        session.wait(lambda: not (containers() - before), timeout=60)
        session.wait(lambda: not (owned & volumes()), timeout=60)
        check("removal_deletes_the_container_and_its_volumes")

        manifest = json.loads(session.command("image", "inspect", IMAGE))
        manifest = manifest["preparation"]["state"]["image"]["manifest"]
        session.command("image", "prune", "--all", timeout=120)
        session.stop_daemon()
        session.start()
        session.wait(lambda: not image_loaded(manifest), timeout=60)
        check("pruned_images_leave_docker")
    finally:
        session.stop_daemon()
        leaked = containers() - before
        if leaked:
            subprocess.run(["docker", "rm", "-f", *leaked], check=False)
        (args.report_dir / "report.json").write_text(
            json.dumps(
                {"checks": checks, "leaked_containers": sorted(leaked)}, indent=2
            )
            + "\n"
        )
    return 0 if not leaked else 1


if __name__ == "__main__":
    sys.exit(main())
