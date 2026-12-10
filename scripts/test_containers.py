#!/usr/bin/env python3
"""Run instances in containers through the Capsid CLI and daemon.

`--runtime` chooses Docker or gVisor. The suite runs jailed as root and
unjailed otherwise; an unjailed gVisor instance mounts no volumes.
"""

import fcntl
import json
import os
import pty
import struct
import subprocess
import termios
import urllib.request
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_process import kill, process
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import free_endpoint

IMAGE = "docker.io/library/alpine:3.22"
# CDI injects the host's glibc nvidia-smi, so GPU checks need a glibc image.
GPU_IMAGE = "docker.io/library/debian:13-slim"


def containers():
    """Names of Capsid containers on this Docker host."""
    output = subprocess.run(
        [
            "docker",
            "ps",
            "--all",
            "--filter",
            "label=capsid.instance",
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
    """Volumes mounted by the containers of the Capsid node at `root`.

    Other software on the Docker host may create volumes at any time, so the
    leak check follows only these.
    """
    ids = subprocess.run(
        ["docker", "ps", "--all", "--quiet", "--filter", f"label=capsid.root={root}"],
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


def launch(session, *argv, expected=0, timeout=300, runtime="docker"):
    return session.execute(
        "run",
        "--runtime",
        runtime,
        "--egress",
        "none",
        *argv,
        expected=expected,
        timeout=timeout,
    )


def running(name, session, root):
    """Whether the instance's container or sandbox is running."""
    instance = session.inspect(name)
    if instance["spec"]["runtime"] == "gvisor":
        status = root / "attempts" / instance["attempt"] / "status.json"
        record = json.loads(status.read_text())["runtime"].get("process")
        return record is not None and bool(process(record))
    container = f"capsid-{instance['id']}"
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
            str(session.capsid),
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
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--runtime", choices=["docker", "gvisor"], default="docker")
    parser.add_argument(
        "--gpu",
        action="store_true",
        help="also check GPU assignment; needs a GPU and a CDI spec",
    )
    args = parser.parse_args()
    gvisor = args.runtime == "gvisor"
    jailed = os.geteuid() == 0
    before = set() if gvisor else containers()
    # Docker bind-mounts state below this root, so the daemon must see it.
    with suite(
        args, "capsid-ct-", requires=None, runtime=args.runtime, jailed=jailed
    ) as report:
        base = report.root

        @report.defer
        def remove_leaked():
            leaked = set() if gvisor else containers() - before
            if leaked:
                subprocess.run(["docker", "rm", "-f", *leaked], check=False)
            report["leaked_containers"] = sorted(leaked)
            if leaked:
                raise RuntimeError(f"containers outlived the suite: {sorted(leaked)}")

        root = base / "state"
        root.mkdir(mode=0o700)
        key = base / "seal.key"
        session = CliSession(
            args.capsid,
            root,
            report.directory,
            diagnostic_unjailed=not jailed,
            guest_assets=args.assets,
            daemon_args=[
                *([] if gvisor else ["--docker-socket", args.docker_socket]),
                "--seal-file",
                key,
            ],
        )
        report.defer(session.stop_daemon)
        subprocess.run(
            [session.capsid, "keyring", "keygen", "--output", key],
            capture_output=True,
            check=True,
            timeout=10,
        )

        def run(session, *argv, **options):
            return launch(session, *argv, runtime=args.runtime, **options)

        session.start()
        session.command("pull", "--runtime", args.runtime, IMAGE, timeout=600)
        report.check("image_pulls_for_the_runtime")

        if args.gpu:
            session.command("pull", "--runtime", args.runtime, GPU_IMAGE, timeout=600)
            listed = run(
                session, "--rm", "--gpus", "1", GPU_IMAGE, "--", "nvidia-smi", "-L"
            )
            assert listed.stdout.startswith("GPU 0:"), listed
            report.check("a_gpu_reaches_the_container")

            node = session.json("node", "inspect")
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
                    session.capsid,
                    "--socket",
                    session.socket_path,
                    "run",
                    "--runtime",
                    args.runtime,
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
            report.check("gpus_stay_assigned_until_removal")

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
        report.check("run_reports_output_and_exit_code")

        session.json("secret", "put", "token", input="secret-value", timeout=30)
        result = run(
            session,
            "--rm",
            "--secret-env",
            "TOKEN=token",
            IMAGE,
            "--",
            "/bin/sh",
            "-c",
            'test "$TOKEN" = secret-value && echo secret-ok',
        )
        assert "secret-ok" in result.stdout, result
        report.check("secret_environment_reaches_the_container")

        if jailed or not gvisor:
            session.command(
                "volume", "create", "data", "--size", "64MiB", "--runtime", args.runtime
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
            run(
                session,
                "-d",
                "--name",
                "writer",
                "--mount",
                mount,
                IMAGE,
                "--",
                "sleep",
                "600",
            )
            second = run(
                session,
                "--name",
                "second-writer",
                "--mount",
                mount,
                IMAGE,
                "--",
                "true",
                expected=None,
            )
            assert second.returncode != 0, second
            session.command("stop", "writer", timeout=120)
            # The refused attempt left no files, so starting again makes them.
            session.command("start", "second-writer", timeout=120)
            session.wait(
                lambda: observed(session, "second-writer") == "stopped", timeout=60
            )
            for name in ("writer", "second-writer"):
                session.command("rm", name, timeout=120)
            report.check("one_container_writes_a_volume_at_a_time")
            session.command("volume", "rm", "data", timeout=120)
            session.wait(lambda: "data" not in session.command("volume", "ls"), timeout=60)
            report.check("volumes_outlive_their_containers")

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
        report.check("published_port_reaches_the_container")

        listed = session.command("ps")
        assert any(
            line.split("\t")[0] == "web"
            and line.split("\t")[1] in ("running", "ready")
            and line.split("\t")[2] == args.runtime
            for line in listed.splitlines()
        ), listed
        if gvisor:
            kernel = session.command("exec", "web", "--", "dmesg")
            assert "Starting gVisor" in kernel, kernel
            report.check("instances_run_on_the_gvisor_kernel")
        assert "starting web" in session.command("logs", "web")
        assert (
            session.command("exec", "web", "--", "cat", "/served").strip() == "served"
        )
        report.check("logs_and_exec_reach_the_container")

        code, screen = interactive(session, "web", "tty; echo interactive done")
        assert code == 0 and "/dev/pts/" in screen and "interactive done" in screen, (
            code,
            screen,
        )
        report.check("interactive_sessions_get_a_terminal")

        session.command("exec", "web", "--", "/bin/sh", "-c", "echo kept > /kept.txt")
        session.command("stop", "web", timeout=120)
        assert observed(session, "web") == "stopped"
        upload = base / "upload.txt"
        upload.write_text("uploaded\n")
        session.command("cp", upload, "web:/uploaded.txt", timeout=180)
        download = base / "download.txt"
        session.command("cp", "web:/kept.txt", download, timeout=180)
        assert download.read_text() == "kept\n", download.read_text()
        report.check("copy_reaches_a_stopped_container")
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
        report.check("stop_and_start_keep_container_files")

        if gvisor:
            session.command(
                "exec",
                "web",
                "--",
                "/bin/sh",
                "-c",
                "rm /etc/motd; rm -r /etc/apk; mkdir /etc/apk; echo new > /etc/apk/only",
            )
            look = "cat /kept.txt; ls /etc/apk; test -e /etc/motd || echo gone"
            for other in ("gvisor", "firecracker"):
                session.command(
                    "commit", "--runtime", other, "web", "committed", timeout=300
                )
                result = session.execute(
                    "run",
                    "--rm",
                    "--runtime",
                    other,
                    "--egress",
                    "none",
                    "committed",
                    "--",
                    "/bin/sh",
                    "-c",
                    look,
                    timeout=300,
                )
                assert result.stdout.split() == ["kept", "only", "gone"], result
            assert (
                session.command("exec", "web", "--", "cat", "/kept.txt").strip()
                == "kept"
            )
            report.check("a_committed_sandbox_runs_in_gvisor_and_in_a_vm")

        session.crash_daemon()
        session.start()
        session.wait(lambda: observed(session, "web") == "running", timeout=60)
        assert (
            session.command("exec", "web", "--", "cat", "/kept.txt").strip() == "kept"
        )
        report.check("a_restarted_daemon_adopts_a_running_container")

        attempt = session.inspect("web")["attempt"]
        status = json.loads((root / "attempts" / attempt / "status.json").read_text())
        assert kill(status["supervisor"])
        session.wait(lambda: not running("web", session, root), timeout=60)
        session.wait(
            lambda: observed(session, "web") not in ("running", "pending"), timeout=60
        )
        report.check("a_container_without_its_supervisor_is_stopped")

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
        report.check("failed_containers_restart_by_policy")

        instances = [session.inspect(name)["id"] for name in ("web", "flaky")]
        owned = set() if gvisor else container_volumes(root.resolve())
        assert gvisor or owned, "the containers mount no docker volumes"
        for name in ("web", "flaky"):
            session.command("stop", name, timeout=120)
            session.command("rm", name, timeout=120)
        if not gvisor:
            session.wait(lambda: not (containers() - before), timeout=60)
            session.wait(lambda: not (owned & volumes()), timeout=60)
        session.wait(
            lambda: not any((root / "instances" / id).exists() for id in instances),
            timeout=60,
        )
        report.check("removal_deletes_the_instance_and_its_files")

        manifest = session.json("image", "inspect", IMAGE)
        manifest = manifest["preparation"]["state"]["image"]["manifest"]
        session.command("image", "prune", "--all", timeout=120)
        session.stop_daemon()
        session.start()
        if gvisor:
            unpacked = root / "gvisor-images"
            session.wait(
                lambda: not any(entry.is_dir() for entry in unpacked.iterdir()),
                timeout=60,
            )
        else:
            session.wait(lambda: not image_loaded(manifest), timeout=60)
        report.check("pruned_images_leave_the_runtime")
        report.succeed()


if __name__ == "__main__":
    main()
