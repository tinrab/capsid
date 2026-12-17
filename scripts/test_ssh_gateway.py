#!/usr/bin/env python3
"""The SSH gateway, driven with OpenSSH against a real sandbox.

A daemon started with `--ssh-listen` serves SSH for certificates of its
projects' SSH authorities. A certificate signs in to the sandbox its login
names; a principal of it with `instance.exec` there runs commands, with their
output, input, and exit status, and a shell on a terminal. A plain key and a
certificate of another authority are refused, and a failure before the
command starts reaches the client as a reason and its category's exit code.
"""

import shutil
import socket
import subprocess

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import Blocked, suite
from cli_session import EXIT_CODES, CliSession


def keygen(*argv):
    return subprocess.run(
        ["ssh-keygen", *map(str, argv)],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )


class Client:
    """OpenSSH's `ssh` against the gateway, with one key and its certificate."""

    def __init__(self, port, key):
        self.port = port
        self.key = key

    def options(self, key=None):
        key = key or self.key
        return [
            *("-F", "/dev/null", "-p", str(self.port)),
            *("-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes"),
            *("-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null"),
            *("-o", "LogLevel=ERROR", "-o", "ConnectTimeout=30"),
            *("-i", str(key)),
        ]

    def run(self, login, command=None, *, tty=False, key=None, input=None, timeout=120):
        """`ssh` to `login`: its shell without `command`, on a terminal with `tty`."""
        argv = ["ssh", *self.options(key), *(["-tt"] if tty else [])]
        argv += [f"{login}@127.0.0.1", *([command] if command is not None else [])]
        return subprocess.run(
            argv,
            input=input,
            capture_output=True,
            text=True,
            timeout=timeout,
        )


def listening(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-ssh-") as report:
        if shutil.which("ssh") is None or shutil.which("ssh-keygen") is None:
            raise Blocked("OpenSSH's ssh and ssh-keygen are not on PATH")

        root = report.root
        state = root / "s"
        state.mkdir(mode=0o700)
        port = unused_port()
        # The leader makes the gateway's host key once the keyring is open.
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        session = CliSession(
            args.capsid.resolve(),
            state,
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--seal-file", seal, "--ssh-listen", f"127.0.0.1:{port}"),
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("image", "import", args.layout, "--name", "base", timeout=300)
        session.command(
            *("run", "-d", "--name", "box", "--memory-mib", "128"),
            *("--writable-mib", "64", "--user", "0:0", "--entrypoint", "/bin/sh"),
            *("base", "--", "-c", "exec sleep 3600"),
            timeout=300,
        )
        session.wait(
            lambda: session.json("inspect", "box")["observed"]["kind"] == "running",
            120,
        )
        session.wait(lambda: listening(port), 60)

        session.command(
            "ca", "create", "ops", "--kind", "ssh",
            "--principal", "alice", "--principal", "bob",
        )  # fmt: skip
        keys = root / "keys"
        keys.mkdir(mode=0o700)
        user = keys / "alice"
        keygen("-q", "-t", "ed25519", "-N", "", "-C", "alice@laptop", "-f", user)
        (keys / "alice-cert.pub").write_text(
            session.command(
                "ca",
                "sign",
                "ops",
                "--public-key",
                f"{user}.pub",
                "--principal",
                "alice",
            )  # fmt: skip
        )
        ssh = Client(port, user)

        denied = ssh.run("box", "true")
        assert denied.returncode == EXIT_CODES["permission_denied"], denied
        assert denied.stderr.startswith("capsid: "), denied.stderr
        assert denied.stderr == (
            "capsid: no principal of the certificate (alice) of ops"
            " may instance.exec on instance box\n"
        ), denied.stderr
        report.check(
            "a_principal_without_a_grant_is_told_why_and_exits_with_its_category"
        )

        session.command(
            "access", "grant", "member", "--on", "instance/box", "--to", "ssh/ops/alice"
        )
        ran = ssh.run("box", "echo out; echo err >&2; exit 7")
        assert ran.returncode == 7, ran
        assert ran.stdout == "out\n", ran.stdout
        assert ran.stderr == "err\n", ran.stderr
        piped = ssh.run("box", "cat; echo done", input="piped input\n")
        assert (piped.returncode, piped.stdout) == (0, "piped input\ndone\n"), piped
        report.check("a_command_runs_with_its_output_input_and_exit_status")

        terminal = ssh.run("box", "/bin/busybox tty; exit 4", tty=True, input="")
        assert terminal.returncode == 4, terminal
        assert terminal.stdout.startswith("/dev/pts/"), terminal.stdout
        shell = ssh.run("box", tty=True, input="echo shell-$((6 * 7))\nexit 5\n")
        assert shell.returncode == 5, shell
        assert "shell-42" in shell.stdout, shell.stdout
        report.check("a_shell_and_a_command_run_on_a_terminal")

        plain = keys / "plain"
        keygen("-q", "-t", "ed25519", "-N", "", "-f", plain)
        refused = ssh.run("box", "true", key=plain)
        assert refused.returncode == 255, refused
        assert "Permission denied" in refused.stderr, refused.stderr
        other = keys / "other-ca"
        keygen("-q", "-t", "ed25519", "-N", "", "-f", other)
        stranger = keys / "stranger"
        keygen("-q", "-t", "ed25519", "-N", "", "-f", stranger)
        keygen("-q", "-s", other, "-I", "stranger", "-n", "alice", f"{stranger}.pub")
        refused = ssh.run("box", "true", key=stranger)
        assert refused.returncode == 255, refused
        report.check("a_plain_key_and_another_authoritys_certificate_are_refused")

        missing = ssh.run("nowhere", "true")
        assert missing.returncode == EXIT_CODES["not_found"], missing
        session.command("stop", "box", timeout=120)
        stopped = ssh.run("box", "true")
        assert stopped.returncode == EXIT_CODES["conflict"], stopped
        assert stopped.stderr.startswith("capsid: "), stopped.stderr
        report.check("a_missing_or_stopped_sandbox_fails_with_its_category")
        report.succeed()


if __name__ == "__main__":
    main()
