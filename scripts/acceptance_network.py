"""Disposable namespace and local network fixture support."""

import json
import os
import select
import struct
import subprocess
import sys

from host_prerequisites import jailed

# The namespace a suite re-executed itself from, so the inner run can tell it is
# inside a disposable namespace and compare against the original.
HOST_NETNS = "CAPSID_HOST_NETNS"


def host_namespace():
    return os.environ.get(HOST_NETNS)


def reenter_namespace(*flags, map_root=None):
    """Go on in a network namespace of the suite's own, and return the one it left.

    The first call replaces the process with the same command under `unshare`;
    the call that follows in there returns. `flags` are further options of
    `unshare`, such as `--mount`. Real root keeps its user namespace unless
    `map_root` is given, so that only the network is private.
    """
    if (original := host_namespace()) is not None:
        assert original != os.readlink("/proc/self/ns/net")
        return original
    if map_root is None:
        map_root = not jailed()
    os.execvpe(
        "unshare",
        [
            "unshare",
            *(["--user", "--map-root-user"] if map_root else []),
            "--net",
            *flags,
            sys.executable,
            *sys.argv,
        ],
        {**os.environ, HOST_NETNS: os.readlink("/proc/self/ns/net")},
    )


def command(*args, input=None):
    result = subprocess.run(
        list(map(str, args)), input=input, capture_output=True, text=True, timeout=15
    )
    if result.returncode:
        raise RuntimeError(f"{args}: {result.stderr}")
    return result.stdout


def links():
    """The interfaces of this namespace by name, as `ip` describes them."""
    return {link["ifname"]: link for link in json.loads(command("ip", "-j", "link"))}


class Namespace:
    """A child process pins one namespace; no persistent /run/netns mounts."""

    def __init__(self):
        self.process = subprocess.Popen(
            [
                "unshare",
                "--net",
                sys.executable,
                "-u",
                "-c",
                "import sys; print('READY',flush=True); sys.stdin.buffer.read()",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if not select.select([self.process.stdout], [], [], 5)[0]:
            self.close()
            raise TimeoutError("network namespace owner did not start")
        if self.process.stdout.readline() != b"READY\n":
            self.close()
            raise RuntimeError("network namespace owner failed")
        self.path = f"/proc/{self.process.pid}/ns/net"

    def prefix(self):
        if self.process.poll() is not None:
            raise RuntimeError("network namespace owner exited")
        return ["nsenter", f"--net={self.path}", "--"]

    def run(self, *args, input=None):
        return command(*self.prefix(), *args, input=input)

    def start(self, *args, **kwargs):
        return subprocess.Popen([*self.prefix(), *map(str, args)], **kwargs)

    def close(self):
        if self.process.stdin and not self.process.stdin.closed:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        for pipe in (self.process.stdout, self.process.stderr):
            if pipe:
                pipe.close()


def ready(process):
    if (
        not select.select([process.stdout], [], [], 5)[0]
        or process.stdout.readline() != b"READY\n"
    ):
        raise RuntimeError("fixture service did not start")


def frame(stream, value):
    data = json.dumps(value).encode()
    stream.sendall(struct.pack("!I", len(data)) + data)


def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        chunk = stream.recv(size - len(data))
        if not chunk:
            raise ConnectionError("private connection closed before acceptance")
        data.extend(chunk)
    return data


def receive(stream):
    size = struct.unpack("!I", exact(stream, 4))[0]
    assert 0 < size <= 65536
    return json.loads(exact(stream, size))
