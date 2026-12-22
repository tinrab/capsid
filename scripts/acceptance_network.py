"""Disposable namespace and local network fixture support."""

import http.server
import json
import os
import select
import socket
import socketserver
import struct
import subprocess
import sys
import threading

from host_prerequisites import jailed

# The namespace a suite re-executed itself from, so the inner run can tell it is
# inside a disposable namespace and compare against the original.
HOST_NETNS = "CAPSID_HOST_NETNS"
POSTGRES = "sha256:aa90e97ee862e558111d34cfb8b2c4bec768c2b039fb791341686928560263b3"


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


def serve_http(log, ipv6=False):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            with open(log, "a") as output:
                output.write(
                    json.dumps(
                        {
                            "peer": self.client_address[0],
                            "destination": self.connection.getsockname()[0],
                            "path": self.path,
                        }
                    )
                    + "\n"
                )
            body = b"CAPSID_PUBLIC\n"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    class IPv6Server(http.server.HTTPServer):
        address_family = socket.AF_INET6

    server_type = IPv6Server if ipv6 else http.server.HTTPServer
    address = "2001:4860:4860::8888" if ipv6 else "0.0.0.0"
    with server_type((address, 18080), Handler) as server:
        print("READY", flush=True)
        server.serve_forever()


def dns_reply(request):
    """The reply to one query, or None for what is not one. Deliberately gives a
    private A record, proving that packet filtering still applies after resolution."""
    if len(request) < 17 or request[4:6] != b"\x00\x01":
        return None
    cursor, labels = 12, []
    while cursor < len(request) and request[cursor]:
        size = request[cursor]
        if size > 63 or cursor + size + 1 >= len(request):
            return None
        labels.append(request[cursor + 1 : cursor + 1 + size])
        cursor += size + 1
    if cursor + 5 > len(request):
        return None
    address = {
        b"public.capsid.test": "93.184.216.34",
        b"private.capsid.test": "10.0.0.1",
    }.get(b".".join(labels).lower())
    ipv4 = request[cursor + 1 : cursor + 5] == b"\x00\x01\x00\x01"
    count = 1 if address and ipv4 else 0
    header = request[:2] + struct.pack("!5H", 0x8180, 1, count, 0, 0)
    answer = b""
    if count:
        answer = (
            b"\xc0\x0c" + struct.pack("!HHIH", 1, 1, 5, 4) + socket.inet_aton(address)
        )
    return header + request[12 : cursor + 5] + answer


class DnsStream(socketserver.StreamRequestHandler):
    def handle(self):
        while len(size := self.rfile.read(2)) == 2:
            reply = dns_reply(self.rfile.read(int.from_bytes(size)))
            if reply is None:
                return
            self.wfile.write(struct.pack("!H", len(reply)) + reply)


def serve_dns(address="172.30.0.1"):
    """A deterministic DNS fixture. A resolver forwards a query over the transport
    it arrived on, so this answers over UDP and TCP."""
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server,
        socketserver.ThreadingTCPServer((address, 53), DnsStream) as streams,
    ):
        server.bind((address, 53))
        threading.Thread(target=streams.serve_forever, daemon=True).start()
        print("READY", flush=True)
        while True:
            request, peer = server.recvfrom(512)
            if (reply := dns_reply(request)) is not None:
                server.sendto(reply, peer)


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
