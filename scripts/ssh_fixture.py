"""Disposable real OpenSSH server using only the invoking account and owned files."""

import os
import pwd
import shutil
import signal
import socket
import subprocess
import time
from pathlib import Path

import scratch


class SshFixture:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(mode=0o700)
        self.server = None
        self.key = self.root / "identity"
        self.host_key = self.root / "host"
        self.generate(self.key)
        self.generate(self.host_key)
        self.authorized = self.root / "authorized_keys"
        self.authorized.write_bytes(self.key.with_suffix(".pub").read_bytes())
        self.authorized.chmod(0o600)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.port = listener.getsockname()[1]
        self.known_hosts = self.root / "known_hosts"
        self.trust_host()
        self.server_config = self.root / "sshd_config"
        self.server_config.write_text(
            f"Port {self.port}\nListenAddress 127.0.0.1\nHostKey {self.host_key}\n"
            f"PidFile {self.root}/pid\nAuthorizedKeysFile {self.authorized}\n"
            f"AllowUsers {pwd.getpwuid(os.getuid()).pw_name}\n"
            "UsePAM no\nPasswordAuthentication no\nKbdInteractiveAuthentication no\n"
            # The disposable key tree is private, but its /tmp ancestor is shared.
            "StrictModes no\nPermitRootLogin no\nLogLevel ERROR\n"
        )
        self.client_config = self.root / "ssh_config"
        self.client_config.write_text(
            f"Host capsid-test\n  HostName 127.0.0.1\n  Port {self.port}\n"
            f"  User {pwd.getpwuid(os.getuid()).pw_name}\n  IdentityFile {self.key}\n"
            f"  UserKnownHostsFile {self.known_hosts}\n  GlobalKnownHostsFile /dev/null\n"
            "  IdentitiesOnly yes\n  StrictHostKeyChecking yes\n  BatchMode yes\n  LogLevel ERROR\n"
        )

    @staticmethod
    def generate(path):
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path)], check=True
        )

    def trust_host(self):
        self.known_hosts.write_text(
            f"[127.0.0.1]:{self.port} " + self.host_key.with_suffix(".pub").read_text()
        )

    def start(self):
        with (self.root / "sshd.log").open("ab") as log:
            self.server = subprocess.Popen(
                [shutil.which("sshd"), "-D", "-e", "-f", str(self.server_config)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.server.poll() is not None:
                raise RuntimeError((self.root / "sshd.log").read_text())
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.05)
        raise TimeoutError("disposable sshd did not listen")

    def stop(self):
        if self.server and self.server.poll() is None:
            self.disconnect()
            self.server.terminate()
            self.server.wait(timeout=10)

    def disconnect(self):
        """Drop only this disposable server's established sessions, retaining its listener."""
        if not self.server or self.server.poll() is not None:
            return
        found = {self.server.pid}
        records = {}
        changed = True
        while changed:
            changed = False
            for path in Path("/proc").glob("[0-9]*/stat"):
                try:
                    fields = path.read_text().rsplit(") ", 1)[1].split()
                    pid = int(path.parent.name)
                    if int(fields[1]) in found and pid not in found:
                        found.add(pid)
                        records[pid] = int(fields[19])
                        changed = True
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    pass
        for pid, ticks in records.items():
            try:
                if (
                    int(
                        Path(f"/proc/{pid}/stat")
                        .read_text()
                        .rsplit(") ", 1)[1]
                        .split()[19]
                    )
                    == ticks
                ):
                    os.kill(pid, signal.SIGTERM)
            except (FileNotFoundError, ProcessLookupError):
                pass

    def rotate_host_key(self):
        self.stop()
        self.host_key.unlink()
        self.host_key.with_suffix(".pub").unlink()
        self.generate(self.host_key)
        self.start()


if __name__ == "__main__":
    with scratch.TemporaryDirectory(prefix="capsid-ssh-fixture-") as root:
        fixture = SshFixture(Path(root) / "ssh")
        try:
            fixture.start()
            result = subprocess.run(
                [
                    "ssh",
                    "-F",
                    str(fixture.client_config),
                    "capsid-test",
                    "printf fixture-ready",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            assert result.returncode == 0, (
                result.stderr,
                (fixture.root / "sshd.log").read_text(),
            )
            assert result.stdout == "fixture-ready", result
            print("PASS: real rootless OpenSSH authentication and command execution")
        finally:
            fixture.stop()
