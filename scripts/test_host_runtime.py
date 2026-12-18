#!/usr/bin/env python3
"""The host runtime and `capsid run --local`, without root.

A daemon offers the host runtime only with `--allow-host-runtime`, and a
project uses it only when its profile lists `host`. An instance in it is an
ordinary process of the daemon's user on the host's network: the guest agent
is PID 1 of its own PID namespace, the process sees uid 0, and a published
port is bound by the application itself. The runtime refuses what it cannot
provide: egress policies, ports that differ on the two sides, and users other
than root, and checkpoints. Readiness checks, logs, exec, `cp`, stop, start,
removal, and jobs work as in the other runtimes, and an instance keeps its
files across a restart. `run --local` starts a daemon of its own, imports a
layout, runs it in a Firecracker VM by default in the foreground with its exit
status, and leaves no daemon or instance behind; a second run, of the Python
layout with `--runtime host`, uses its interpreter.
"""

import os
import subprocess
import uuid
from pathlib import Path

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_http import fetch, unused_port
from acceptance_suite import suite
from cli_session import CliSession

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
        __doc__, "capsid", "assets", "layout", python_layout=PYTHON_LAYOUT
    )
    args = parser.parse_args()
    # Short enough for the guest channel sockets below the state directory.
    with suite(args, "capsid-h-", requires=user_namespaces) as report:
        root, output = report.root, report.directory
        state = root / "s"
        state.mkdir(mode=0o700)
        # The host runtime needs no jailer, so the daemon runs as this user.
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.assets.resolve(),
            default_egress="public",
        )
        report.defer(session.stop_daemon)
        port = unused_port()
        dev = ("--project", "dev")
        host = ("--runtime", "host", "--entrypoint", "/bin/sh")

        session.start()
        session.command(
            "profile",
            "set",
            "hosted",
            "--runtimes",
            "host",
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
        # A queued run waits only while its client asks again, so the run
        # is sent once more, as the same request, after the restart.
        waited = (
            *("run", "-d", "--name", "waited", "--request-id", str(uuid.uuid4())),
            *(*host, "base", "--", "-c", "true"),
        )
        with subprocess.Popen(
            [*(session.capsid, "--socket", session.socket_path, *dev), *waited],
            env=session.environment,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as waiting:
            try:
                listed = session.wait(lambda: session.json(*dev, "pending"), 30)
            finally:
                waiting.kill()
        assert "--allow-host-runtime" in listed[0]["blocked"]["reason"], listed
        report.check("a_daemon_offers_the_host_runtime_only_when_allowed")

        session.stop_daemon()
        session.daemon_args = ("--allow-host-runtime",)
        session.start()
        session.command(*dev, *waited, timeout=120)
        session.wait(
            lambda: (
                session.json(*dev, "inspect", "waited")["observed"]["kind"] == "stopped"
            ),
            60,
            ignored=(AssertionError,),
        )
        session.command(*dev, "rm", "waited")
        report.check("a_waiting_run_starts_once_a_worker_offers_its_runtime")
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
        report.check("a_project_uses_it_only_when_its_profile_lists_host")

        result = session.execute(
            *dev,
            "run",
            *host,
            "base",
            "--",
            "-c",
            "echo uid=$(id -u) init=$(cat /proc/1/comm); exit 7",
            expected=7,
            timeout=120,
        )
        assert "uid=0 init=agent" in result.stdout, result.stdout
        report.check(
            "the_agent_is_pid_one_and_the_process_sees_root_and_its_status_returns"
        )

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
        report.check("it_refuses_egress_policies_differing_ports_and_other_users")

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
        # The supervisor persists the log on its next poll after the output.
        session.wait(
            lambda: "serving" in session.command(*dev, "logs", "web"),
            10,
            description="the host runtime's output in its log",
        )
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
        report.check("the_application_is_a_process_of_this_user_on_the_host_network")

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
        report.check("logs_exec_cp_stop_and_start_work_and_keep_the_files")

        instance = session.json(*dev, "inspect", "web")["id"]
        session.command(*dev, "stop", "web", timeout=60)
        session.command(*dev, "rm", "web", timeout=60)
        session.wait(lambda: not (state / "instances" / instance).exists(), 30)
        report.check("removal_deletes_the_unpacked_root")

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
        report.check("a_job_runs_to_completion")

        session.stop_daemon()
        local = root / "l"
        environment = {**session.environment, "CAPSID_LOCAL_STATE": str(local)}
        environment.pop("CAPSID_EGRESS", None)

        def run_local(name, *argv):
            """`capsid run --local` with its own state, logged as `local-NAME.log`."""
            result = subprocess.run(
                [
                    str(session.capsid),
                    "run",
                    "--local",
                    "--guest-assets",
                    str(args.assets.resolve()),
                    *argv,
                ],
                capture_output=True,
                text=True,
                timeout=300,
                env=environment,
                check=False,
            )
            (output / f"local-{name}.log").write_text(result.stdout + result.stderr)
            return result

        run = run_local(
            "base",
            "--layout",
            str(args.layout.resolve()),
            "--entrypoint",
            "/bin/sh",
            "base",
            "--",
            "-c",
            "uname -r; echo local; exit 5",
        )
        assert run.returncode == 5, (run.returncode, run.stderr)
        lines = run.stdout.strip().splitlines()
        assert lines[-1] == "local", run.stdout
        # A VM boots the guest assets' kernel, not this machine's.
        assert lines[-2] != os.uname().release, run.stdout
        assert not list((local / "instances").iterdir())
        assert not [pid for pid, argv in processes() if str(local) in argv], (
            "the local daemon is still running"
        )
        report.check("run_local_runs_a_layout_in_a_vm_and_leaves_nothing_running")

        python = run_local(
            "python",
            "--runtime",
            "host",
            "--layout",
            str(args.python_layout.resolve()),
            "python",
            "--",
            "python3",
            "-c",
            "import sqlite3, sys; print('python', sys.version_info[0])",
        )
        assert python.returncode == 0, (python.returncode, python.stderr)
        assert "python 3" in python.stdout, python.stdout
        report.check("run_local_runs_the_python_layout_in_the_host_runtime")
        report.succeed()


if __name__ == "__main__":
    main()
