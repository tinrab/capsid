#!/usr/bin/env python3
"""The host runtime and `capsid run --local`, without root or KVM.

A daemon offers the host runtime only with `--allow-host-runtime`, and a
project uses it only when its profile lists `host`. An instance in it is an
ordinary process of the daemon's user on the host's network: the guest agent
is PID 1 of its own PID namespace, the process sees uid 0, and a published
port is bound by the application itself. The runtime refuses what it cannot
provide: egress policies, ports that differ on the two sides, and users other
than root, and checkpoints. Readiness checks, logs, exec, `cp`, stop, start,
removal, and jobs work as in the other runtimes, and an instance keeps its
files across a restart. `run --local` starts a daemon of its own, imports a
layout, runs it in the foreground with its exit status, and leaves no daemon
or instance behind; a second run of the Python layout uses its interpreter.
"""

import os
import shutil
import subprocess
from pathlib import Path

import scratch
from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_http import fetch, unused_port
from acceptance_report import Report
from cli_session import CliSession
from host_prerequisites import block

SYSCTLS = {
    "/proc/sys/kernel/unprivileged_userns_clone": "1",
    "/proc/sys/kernel/apparmor_restrict_unprivileged_userns": "0",
}


def user_namespaces():
    for path, wanted in SYSCTLS.items():
        if Path(path).is_file() and Path(path).read_text().strip() != wanted:
            return f"unprivileged user namespaces are off: {path}"
    if Path("/proc/sys/user/max_user_namespaces").read_text().strip() == "0":
        return "unprivileged user namespaces are off: max_user_namespaces is 0"
    return None


def processes():
    """Every process this user can see, as (pid, argv)."""
    found = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            argv = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        found.append(
            (int(entry.name), [part.decode(errors="replace") for part in argv])
        )
    return found


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        "layout",
        "diagnostic-unjailed",
        python_layout=PYTHON_LAYOUT,
    )
    args = parser.parse_args()
    if reason := user_namespaces():
        return block(reason)
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    # Short enough for the guest channel sockets below the state directory.
    root = Path(scratch.mkdtemp(prefix="capsid-h-", default_dir="/var/tmp"))
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        args.capsid.resolve(),
        state,
        output,
        True,
        args.assets.resolve(),
        default_egress="public",
    )
    report = Report(output, capsid=session.capsid)
    checked = report.checked
    port = unused_port()
    dev = ("--project", "dev")
    host = ("--runtime", "host", "--entrypoint", "/bin/sh")

    try:
        session.start()
        session.command(
            "profile",
            "set",
            "hosted",
            "--runtimes",
            "host/standard",
            "--host-ports",
            f"{port}-{port}",
        )
        session.command("project", "create", "dev", "--profile", "hosted")
        session.command(
            *dev,
            "image",
            "import",
            args.layout,
            "--name",
            "base",
            "--runtime",
            "host",
            timeout=300,
        )
        session.refused(
            *dev,
            "run",
            *host,
            "base",
            "--",
            "-c",
            "true",
            contains="--allow-host-runtime",
        )
        checked("a_daemon_offers_the_host_runtime_only_when_allowed")

        session.stop_daemon()
        session.daemon_args = ("--allow-host-runtime",)
        session.start()
        session.command(
            "image",
            "import",
            args.layout,
            "--name",
            "base",
            "--runtime",
            "host",
            timeout=300,
        )
        session.refused(
            "run",
            *host,
            "base",
            "--",
            "-c",
            "true",
            contains="capsid project set default --profile",
        )
        checked("a_project_uses_it_only_when_its_profile_lists_host")

        result = session.execute(
            *dev,
            "run",
            *host,
            "base",
            "--",
            "-c",
            "echo pid=$$ uid=$(id -u) init=$(cat /proc/1/comm); exit 7",
            expected=7,
            timeout=120,
        )
        assert "pid=" in result.stdout and "uid=0" in result.stdout, result.stdout
        assert "init=agent" in result.stdout, result.stdout
        checked("the_agent_is_pid_one_and_the_process_sees_root_and_its_status_returns")

        session.refused(
            *dev,
            "run",
            *host,
            "--egress",
            "none",
            "base",
            "--",
            "-c",
            "true",
            contains="use public egress",
        )
        session.refused(
            *dev,
            "run",
            *host,
            "-p",
            f"{port}:80",
            "base",
            "--",
            "-c",
            "true",
            contains=f"80 cannot become {port}",
        )
        session.refused(
            *dev,
            "run",
            *host,
            "--user",
            "1000",
            "base",
            "--",
            "-c",
            "true",
            contains="run the process as user 0",
        )
        checked("it_refuses_egress_policies_differing_ports_and_other_users")

        session.command(
            *dev,
            "run",
            "-d",
            "--name",
            "web",
            *host,
            "-p",
            f"{port}:{port}",
            "--readiness-file",
            "/www/index.html",
            "base",
            "--",
            "-c",
            "echo serving; mkdir -p /www; "
            "[ -f /www/index.html ] || echo first > /www/index.html; "
            f"exec /bin/busybox httpd -f -p {port} -h /www",
            timeout=120,
        )
        assert fetch(port) == b"first\n"
        assert "serving" in session.command(*dev, "logs", "web")
        servers = [
            pid
            for pid, argv in processes()
            if argv[:2] == ["/bin/busybox", "httpd"] and str(port) in argv
        ]
        assert len(servers) == 1, servers
        server = Path(f"/proc/{servers[0]}")
        assert server.stat().st_uid == os.getuid()
        assert os.readlink(server / "ns/net") == os.readlink("/proc/self/ns/net")
        assert os.readlink(server / "ns/pid") != os.readlink("/proc/self/ns/pid")
        checked("the_application_is_a_process_of_this_user_on_the_host_network")

        exec_result = session.command(
            *dev,
            "exec",
            "web",
            "--",
            "/bin/sh",
            "-c",
            "echo second > /www/index.html; echo ok",
        )
        assert exec_result.strip() == "ok", exec_result
        copied = root / "copied.html"
        session.command(*dev, "cp", "web:/www/index.html", copied)
        assert copied.read_text() == "second\n"
        copied.write_text("third\n")
        session.command(*dev, "cp", copied, "web:/www/copy.html")
        assert fetch(port, "/copy.html") == b"third\n"
        session.refused(
            *dev,
            "checkpoint",
            "create",
            "web",
            contains="checkpoints and moves take a Firecracker sandbox",
        )
        session.command(*dev, "stop", "web", timeout=60)
        session.command(*dev, "start", "web", timeout=120)
        assert session.wait(lambda: fetch(port) == b"second\n", 30)
        checked("logs_exec_cp_stop_and_start_work_and_keep_the_files")

        instance = session.json(*dev, "inspect", "web")["id"]
        session.command(*dev, "stop", "web", timeout=60)
        session.command(*dev, "rm", "web", timeout=60)
        session.wait(lambda: not (state / "instances" / instance).exists(), 30)
        checked("removal_deletes_the_unpacked_root")

        job = root / "job.toml"
        job.write_text(
            'name = "once"\nkind = "job"\nimage = "base"\nruntime = "host"\n'
            'egress = "public"\nentrypoint = "/bin/sh"\n'
            'argv = ["-c", "echo job-ran; exit 0"]\n'
        )
        deployed = session.json(*dev, "deploy", job, timeout=300)
        result = deployed["job_submission"]["state"]["result"]
        assert result["outcome"] == {"kind": "code", "value": 0}, deployed
        assert "job-ran" in session.command(*dev, "logs", deployed["instance"]["id"])
        checked("a_job_runs_to_completion")

        session.stop_daemon()
        local = root / "l"
        environment = {**session.environment, "CAPSID_LOCAL_STATE": str(local)}
        environment.pop("CAPSID_EGRESS", None)
        run = subprocess.run(
            [
                str(session.capsid),
                "run",
                "--local",
                "--guest-assets",
                str(args.assets.resolve()),
                "--layout",
                str(args.layout.resolve()),
                "--entrypoint",
                "/bin/sh",
                "base",
                "--",
                "-c",
                "echo local; exit 5",
            ],
            capture_output=True,
            text=True,
            timeout=300,
            env=environment,
            check=False,
        )
        (output / "local.log").write_text(run.stdout + run.stderr)
        assert run.returncode == 5, (run.returncode, run.stderr)
        assert run.stdout.strip().splitlines()[-1] == "local", run.stdout
        assert not list((local / "instances").iterdir())
        assert not [pid for pid, argv in processes() if str(local) in argv], (
            "the local daemon is still running"
        )
        checked("run_local_runs_a_layout_and_leaves_nothing_running")

        python = subprocess.run(
            [
                str(session.capsid),
                "run",
                "--local",
                "--guest-assets",
                str(args.assets.resolve()),
                "--layout",
                str(args.python_layout.resolve()),
                "python",
                "--",
                "python3",
                "-c",
                "import sqlite3, sys; print('python', sys.version_info[0])",
            ],
            capture_output=True,
            text=True,
            timeout=300,
            env=environment,
            check=False,
        )
        (output / "local-python.log").write_text(python.stdout + python.stderr)
        assert python.returncode == 0, (python.returncode, python.stderr)
        assert "python 3" in python.stdout, python.stdout
        checked("run_local_runs_the_python_layout")
        report.succeed()
    finally:
        session.stop_daemon()
        report.save()
        if report.passed:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
