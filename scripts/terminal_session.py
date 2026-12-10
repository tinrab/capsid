"""Run CLI commands on a pseudo-terminal, as a person does."""

import fcntl
import os
import pty
import struct
import subprocess
import termios


def interactive(session, *argv):
    """Run a command on a pseudo-terminal, and return its status and what was shown."""
    primary, secondary = pty.openpty()
    fcntl.ioctl(secondary, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 0, 0))
    process = subprocess.Popen(
        [
            str(session.capsid),
            "--socket",
            str(session.socket_path),
            *argv,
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


def interactive_exec(session, name, command):
    return interactive(session, "exec", "-it", name, "--", "/bin/sh", "-c", command)
