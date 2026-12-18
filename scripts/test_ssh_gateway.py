#!/usr/bin/env python3
"""The SSH gateway, driven with OpenSSH against a real sandbox.

A daemon started with `--ssh-listen` serves SSH for certificates of its
projects' SSH authorities. A certificate signs in to the sandbox its login
names; a principal of it with `instance.exec` there runs commands, with their
output, input, and exit status, and a shell on a terminal. A plain key and a
certificate of another authority are refused, and a failure before the
command starts reaches the client as a reason and its category's exit code.
`sftp` and `scp` move files both ways, keeping a mode and a time with
`scp -p`, and `ssh -L` reaches a port the sandbox declares. Clients check the
host key against the line `capsid cluster ssh-host-key` prints, each sign-in
is recorded as activity, and a revoked grant stops the next channel.
"""

import filecmp
import os
import shutil
import socket
import subprocess
import urllib.request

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
    """OpenSSH's `ssh`, `sftp`, and `scp` against the gateway, with one certificate."""

    def __init__(self, port, key, known_hosts):
        self.port = port
        self.key = key
        self.known_hosts = known_hosts

    def options(self, key=None):
        key = key or self.key
        return [
            *("-F", "/dev/null", "-o", f"Port={self.port}"),
            *("-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes"),
            *("-o", "StrictHostKeyChecking=yes"),
            *("-o", f"UserKnownHostsFile={self.known_hosts}"),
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

    def sftp(self, login, batch):
        return subprocess.run(
            ["sftp", *self.options(), "-b", str(batch), f"{login}@127.0.0.1"],
            capture_output=True,
            text=True,
            timeout=120,
        )

    def copy(self, *argv):
        return subprocess.run(
            ["scp", *self.options(), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=300,
        )

    def forward(self, login, local, remote):
        """`ssh -N -L` from `local` to `remote` on the sandbox's loopback."""
        return subprocess.Popen(
            ["ssh", *self.options(), "-N", "-L", f"{local}:localhost:{remote}"]
            + [f"{login}@127.0.0.1"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )


def listening(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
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
            args.assets.resolve(),
            daemon_args=("--seal-file", seal, "--ssh-listen", f"127.0.0.1:{port}"),
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("image", "import", args.layout, "--name", "base", timeout=300)
        session.command(
            *("run", "-d", "--name", "box", "--memory-mib", "128"),
            *("--writable-mib", "64", "--user", "0:0", "--entrypoint", "/bin/sh"),
            "base",
            "--",
            "-c",
            "mkdir -p /srv && echo forwarded > /srv/index.html"
            " && /bin/busybox httpd -p 8080 -h /srv && exec sleep 3600",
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
        known_hosts = keys / "known_hosts"
        known_hosts.write_text(
            session.command(
                *("cluster", "ssh-host-key", "--host", "127.0.0.1"),
                *("--port", port),
            )
        )
        assert known_hosts.read_text().startswith(f"[127.0.0.1]:{port} ssh-ed25519 ")
        ssh = Client(port, user, known_hosts)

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

        files = root / "files"
        files.mkdir()
        (files / "up.txt").write_text("uploaded\n")
        batch = files / "batch"
        batch.write_text(
            "\n".join(
                [
                    "mkdir /work",
                    f"put {files / 'up.txt'} /work/a.txt",
                    "rename /work/a.txt /work/b.txt",
                    "chmod 600 /work/b.txt",
                    "ls -l /work",
                    f"get /work/b.txt {files / 'down.txt'}",
                    "rm /work/b.txt",
                    "rmdir /work",
                ]
            )
            + "\n"
        )
        moved = ssh.sftp("box", batch)
        assert moved.returncode == 0, moved
        assert "-rw-------" in moved.stdout and "b.txt" in moved.stdout, moved.stdout
        assert (files / "down.txt").read_text() == "uploaded\n"
        gone = ssh.run("box", "test -e /work; echo $?")
        assert gone.stdout == "1\n", gone
        report.check("sftp_makes_puts_renames_chmods_lists_gets_and_removes")

        big = files / "big.bin"
        big.write_bytes(os.urandom(3 * 1024 * 1024 + 17))
        assert ssh.copy(big, "box@127.0.0.1:/big.bin").returncode == 0
        assert ssh.copy("box@127.0.0.1:/big.bin", files / "back.bin").returncode == 0
        assert filecmp.cmp(big, files / "back.bin", shallow=False)
        tree = files / "tree"
        (tree / "nested").mkdir(parents=True)
        (tree / "top.txt").write_text("top\n")
        (tree / "nested" / "deep.txt").write_text("deep\n")
        assert ssh.copy("-r", tree, "box@127.0.0.1:/tree").returncode == 0
        copied = ssh.copy("-r", "box@127.0.0.1:/tree", files / "tree-back")
        assert copied.returncode == 0, copied
        compared = filecmp.dircmp(tree, files / "tree-back")
        assert not (compared.diff_files or compared.left_only), compared.report()
        assert (files / "tree-back" / "nested" / "deep.txt").read_text() == "deep\n"
        kept = files / "kept.txt"
        kept.write_text("kept\n")
        kept.chmod(0o640)
        os.utime(kept, (1_700_000_000, 1_700_000_000))
        assert ssh.copy("-p", kept, "box@127.0.0.1:/kept.txt").returncode == 0
        stat = session.json("fs", "stat", "box", "/kept.txt")
        assert stat["mode"] & 0o7777 == 0o640, stat
        assert stat["modified_ms"] == 1_700_000_000_000, stat
        report.check("scp_copies_files_and_trees_both_ways_and_keeps_mode_and_time")

        local = unused_port()
        tunnel = ssh.forward("box", local, 8080)
        try:
            session.wait(lambda: listening(local), 30)
            with urllib.request.urlopen(f"http://127.0.0.1:{local}/", timeout=30) as r:
                assert r.read() == b"forwarded\n"
        finally:
            tunnel.terminate()
            tunnel.wait(timeout=10)
        # Nothing listens on 9090, and 7377 is the guest API's.
        for refused in ("192.0.2.1:8080", "localhost:9090", "localhost:7377"):
            stdio = subprocess.run(
                ["ssh", *ssh.options(), "-W", refused, "box@127.0.0.1"],
                capture_output=True,
                timeout=60,
            )
            assert stdio.returncode == 255, (refused, stdio)
        report.check(
            "ssh_forwards_to_an_undeclared_loopback_port_but_not_to_the_guest_api"
        )

        def connects():
            return [
                entry
                for entry in session.json("activity", "--limit", 1000)
                if entry["route"] == "ssh.connect"
            ]

        session.wait(lambda: connects(), 30)
        entry = connects()[0]
        assert entry["method"] == "SSH" and entry["path"] == "box", entry
        assert entry["principal"]["kind"] == "ssh", entry
        assert entry["principal"]["principal"] == "alice", entry
        assert entry["peer"].startswith("127.0.0.1:"), entry
        report.check("each_sign_in_is_recorded_as_activity_with_the_principal_and_peer")

        session.command(
            "access",
            "revoke",
            "member",
            "--on",
            "instance/box",
            "--from",
            "ssh/ops/alice",
        )
        revoked = ssh.run("box", "true")
        assert revoked.returncode == EXIT_CODES["permission_denied"], revoked
        session.command(
            "access", "grant", "member", "--on", "instance/box", "--to", "ssh/ops/alice"
        )
        report.check("a_revoked_grant_stops_the_next_channel")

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
