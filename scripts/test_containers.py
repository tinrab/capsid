#!/usr/bin/env python3
"""Run instances in containers through the Capsid CLI and daemon.

`--runtime` chooses Docker or gVisor. The suite runs jailed as root on the host
and confined otherwise; a confined gVisor instance mounts no volumes.
"""

import json
import subprocess
import urllib.request

from acceptance_arguments import suite_parser
from acceptance_http import free_endpoint
from acceptance_process import kill, process
from acceptance_suite import suite
from cli_session import CliSession, seal_key
from host_prerequisites import jailed, runtime
from node_observer import NodeObserver
from terminal_session import interactive

IMAGE = "docker.io/library/alpine:3.22"


def docker(*argv):
    """The words that a `docker` command prints."""
    result = subprocess.run(
        ["docker", *argv], capture_output=True, text=True, check=True
    )
    return set(result.stdout.split())


def containers():
    """Names of Capsid containers on this Docker host."""
    owned = ("--filter", "label=capsid.instance")
    return docker("ps", "--all", *owned, "--format", "{{.Names}}")


def volumes():
    return docker("volume", "ls", "--quiet")


def container_volumes(root):
    """Volumes mounted by the containers of the Capsid node at `root`.

    Other software on the Docker host may create volumes at any time, so the
    leak check follows only these.
    """
    ids = docker("ps", "--all", "--quiet", "--filter", f"label=capsid.root={root}")
    names = "{{range .Mounts}}{{if .Name}}{{.Name}} {{end}}{{end}}"
    return docker("inspect", "--format", names, *ids) if ids else set()


def running(name, session):
    """Whether the instance's container or sandbox is running."""
    instance = session.inspect(name)
    if instance["spec"]["runtime"] == "gvisor":
        status = session.root / "attempts" / instance["attempt"] / "status.json"
        record = json.loads(status.read_text())["runtime"].get("process")
        return record is not None and bool(process(record))
    container = f"capsid-{instance['id']}"
    return docker("inspect", "--format", "{{.State.Running}}", container) == {"true"}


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


def check_volumes(session, runtime, run, report):
    """Volumes outlive their containers, and one container at a time writes one."""
    session.command("volume", "create", "data", "--size", "64MiB", "--runtime", runtime)
    mount = "volume=data,target=/data,mode=rw"
    run(
        "--rm",
        "--mount",
        mount,
        IMAGE,
        "--",
        "/bin/sh",
        "-c",
        "echo persisted > /data/value",
    )
    result = run("--rm", "--mount", mount, IMAGE, "--", "cat", "/data/value")
    assert result.stdout.strip() == "persisted", result
    run("-d", "--name", "writer", "--mount", mount, IMAGE, "--", "sleep", "600")
    second = run(
        "--name", "second-writer", "--mount", mount, IMAGE, "--", "true", expected=None
    )
    assert second.returncode != 0, second
    session.command("stop", "writer")
    # The refused attempt left no files, so starting again makes them.
    session.command("start", "second-writer")
    session.wait(lambda: observed(session, "second-writer") == "stopped", timeout=60)
    for name in ("writer", "second-writer"):
        session.command("rm", name)
    report.check("one container writes a volume at a time")
    session.command("volume", "rm", "--yes", "data")
    session.wait(lambda: "data" not in session.command("volume", "ls"), timeout=60)
    report.check("volumes outlive their containers")


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "docker-socket")
    parser.add_argument("--runtime", choices=["docker", "gvisor"], default="docker")
    args = parser.parse_args()
    gvisor = args.runtime == "gvisor"
    # Docker bind-mounts state below the scratch directory, so its daemon must
    # see it.
    with suite(
        args,
        requires=lambda: runtime(args.runtime, args.docker_socket),
        runtime=args.runtime,
        jailed=jailed(),
    ) as report:
        before = set() if gvisor else containers()

        @report.defer
        def remove_leaked():
            leaked = set() if gvisor else containers() - before
            if leaked:
                subprocess.run(["docker", "rm", "-f", *leaked], check=False)
            report["leaked_containers"] = sorted(leaked)
            if leaked:
                raise RuntimeError(f"containers outlived the suite: {sorted(leaked)}")

        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            daemon_args=(
                *(() if gvisor else ("--docker-socket", args.docker_socket)),
                *("--seal-file", seal_key(args.capsid, report.root / "seal.key")),
            ),
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)

        def run(*argv, expected=0):
            selected = ("--runtime", args.runtime, "--egress", "none")
            return session.execute("run", *selected, *argv, expected=expected)

        session.start()
        session.command("pull", "--runtime", args.runtime, IMAGE, timeout=600)
        report.check("an image pulls for the runtime")

        result = run(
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
        report.check("run reports the output and the exit code")

        session.json("secret", "put", "token", input="secret-value")
        result = run(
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
        report.check("secret environment reaches the container")

        if jailed() or not gvisor:
            check_volumes(session, args.runtime, run, report)

        endpoint = free_endpoint()
        server = (
            "echo served > /served; echo starting web; while true; do "
            "{ printf 'HTTP/1.0 200 OK\\r\\n\\r\\n'; cat /served; } | nc -l -p 8080; done"
        )
        run(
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
        report.check(
            "a published port reaches the container",
            session.wait(lambda: fetch(endpoint), timeout=30).strip() == "served",
        )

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
            report.check("instances run on the gVisor kernel")
        assert "starting web" in session.command("logs", "web")
        assert (
            session.command("exec", "web", "--", "cat", "/served").strip() == "served"
        )
        report.check("logs and exec reach the container")

        code, screen = interactive(
            session,
            "exec",
            "-it",
            "web",
            "--",
            "/bin/sh",
            "-c",
            "tty; echo interactive done",
        )
        assert code == 0 and "/dev/pts/" in screen and "interactive done" in screen, (
            code,
            screen,
        )
        report.check("interactive sessions get a terminal")

        session.command("exec", "web", "--", "/bin/sh", "-c", "echo kept > /kept.txt")
        session.command("stop", "web")
        assert observed(session, "web") == "stopped"
        upload = report.root / "upload.txt"
        upload.write_text("uploaded\n")
        session.command("cp", upload, "web:/uploaded.txt")
        download = report.root / "download.txt"
        session.command("cp", "web:/kept.txt", download)
        assert download.read_text() == "kept\n", download.read_text()
        report.check("a copy reaches a stopped container")
        session.command("start", "web")
        session.wait(lambda: observed(session, "web") == "running", timeout=60)
        assert (
            session.command("exec", "web", "--", "cat", "/kept.txt").strip() == "kept"
        )
        assert (
            session.command("exec", "web", "--", "cat", "/uploaded.txt").strip()
            == "uploaded"
        )
        assert session.wait(lambda: fetch(endpoint), timeout=30).strip() == "served"
        report.check("stop and start keep container files")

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
                session.command("commit", "--runtime", other, "web", "committed")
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
                )
                assert result.stdout.split() == ["kept", "only", "gone"], result
            report.check(
                "a committed sandbox runs in gVisor and in a VM",
                session.command("exec", "web", "--", "cat", "/kept.txt").strip()
                == "kept",
            )

        session.crash_daemon()
        session.start()
        session.wait(lambda: observed(session, "web") == "running", timeout=60)
        report.check(
            "a restarted daemon adopts a running container",
            session.command("exec", "web", "--", "cat", "/kept.txt").strip() == "kept",
        )

        attempt = session.inspect("web")["attempt"]
        status = json.loads(
            (session.root / "attempts" / attempt / "status.json").read_text()
        )
        assert kill(status["supervisor"])
        session.wait(lambda: not running("web", session), timeout=60)
        session.wait(
            lambda: observed(session, "web") not in ("running", "pending"), timeout=60
        )
        report.check("a container without its supervisor is stopped")

        run(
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
        session.wait(lambda: session.inspect("flaky")["attempt"] != first)
        report.check("failed containers restart by policy")

        instances = [session.inspect(name)["id"] for name in ("web", "flaky")]
        owned = set() if gvisor else container_volumes(session.root.resolve())
        assert gvisor or owned, "the containers mount no docker volumes"
        for name in ("web", "flaky"):
            session.command("stop", name)
            session.command("rm", name)
        if not gvisor:
            session.wait(lambda: not (containers() - before), timeout=60)
            session.wait(lambda: not (owned & volumes()), timeout=60)
        session.wait(
            lambda: (
                not any(
                    (session.root / "instances" / instance).exists()
                    for instance in instances
                )
            ),
            timeout=60,
        )
        report.check("removal deletes the instance and its files")

        manifest = session.json("image", "inspect", IMAGE)
        manifest = manifest["preparation"]["state"]["image"]["manifest"]
        session.command("image", "prune", "--all")
        session.stop_daemon()
        session.start()
        if gvisor:
            unpacked = session.root / "gvisor-images"
            session.wait(
                lambda: not any(entry.is_dir() for entry in unpacked.iterdir()),
                timeout=60,
            )
        else:
            session.wait(lambda: not image_loaded(manifest), timeout=60)
        report.check("pruned images leave the runtime")
        report.succeed()


if __name__ == "__main__":
    main()
