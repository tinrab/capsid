"""Process control for the egress proxy example and the upstream fixture it reaches."""

import http.server
import json
import select
import socket
import socketserver
import ssl
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path

from acceptance_process import wait_until


def wait_for(probe, timeout=5):
    return wait_until(probe, timeout, 0.02, description="proxy fixture observation")


def command(arguments):
    return subprocess.run(arguments, check=True, capture_output=True, timeout=10)


def line(process, timeout=5):
    if not select.select([process.stdout], [], [], timeout)[0]:
        raise AssertionError("proxy control response timed out")
    value = process.stdout.readline()
    if not value:
        raise AssertionError("proxy ended before a control response")
    return json.loads(value)


def control(process, value):
    process.stdin.write((value + "\n").encode())
    process.stdin.flush()
    return line(process)


def end(process):
    if process is None:
        return
    if process.poll() is None:
        if process.stdin:
            process.stdin.close()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def fixture(config_path):
    config = json.loads(config_path.read_text())
    root = Path(config["root"])
    (root / "namespace-ready").touch()
    wait_for(lambda: (root / "configured").exists())
    ending = threading.Event()
    observing = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_GET(self):
            if self.path.startswith("/v1/") and config.get("broker_token_file"):
                self.broker()
                return
            self.send_response(200)
            self.send_header("X-Seen-Host", self.headers.get("Host", ""))
            if self.path == "/truncated":
                self.send_header("Content-Length", "64")
                self.end_headers()
                self.wfile.write(b"partial")
                self.close_connection = True
                return
            if self.path == "/stall":
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                self.wfile.write(b"d\r\ndata: start\n\n\r\n")
                self.wfile.flush()
                ending.wait(30)
                return
            value = b"allowed-page\n"
            self.send_header("Content-Length", str(len(value)))
            self.end_headers()
            self.wfile.write(value)

        def do_POST(self):
            if self.path == "/mutation":
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 <= length <= 16384:
                    self.send_error(413)
                    return
                if len(self.rfile.read(length)) != length:
                    return
                count = root / "mutation-count"
                count.write_text(
                    str(int(count.read_text()) + 1 if count.exists() else 1)
                )
                self.send_response(200)
                self.send_header("Content-Length", "8")
                self.end_headers()
                self.wfile.write(b"applied\n")
                return
            self.broker()

        def model(self, body):
            """Stream a reply as Anthropic's Messages API does."""
            request = json.loads(body)
            if (
                self.headers.get("anthropic-version") != "2023-06-01"
                or not request.get("stream")
                or not request.get("max_tokens")
            ):
                self.send_error(400)
                return
            prompt = request["messages"][-1]["content"]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.send_header("request-id", "req_fixture")
            self.end_headers()

            def event(kind, data):
                payload = (
                    f"event: {kind}\ndata: {json.dumps({'type': kind, **data})}\n\n"
                )
                payload = payload.encode()
                self.wfile.write(f"{len(payload):x}\r\n".encode() + payload + b"\r\n")
                self.wfile.flush()

            event(
                "message_start",
                {
                    "message": {
                        "id": "msg_fixture",
                        "type": "message",
                        "role": "assistant",
                        "content": [],
                        "model": request["model"],
                        "stop_reason": None,
                        "stop_sequence": None,
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                    }
                },
            )
            event(
                "content_block_start",
                {"index": 0, "content_block": {"type": "text", "text": ""}},
            )
            words = f"answer to {prompt}".split(" ")
            for index, word in enumerate(words):
                text = word if index == 0 else " " + word
                event(
                    "content_block_delta",
                    {"index": 0, "delta": {"type": "text_delta", "text": text}},
                )
                time.sleep(0.05)
            event("content_block_stop", {"index": 0})
            event(
                "message_delta",
                {
                    "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                    "usage": {"output_tokens": len(words)},
                },
            )
            event("message_stop", {})
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

        def broker(self):
            token = Path(config["broker_token_file"]).read_text()
            authenticated = self.headers.get("Authorization") == "Bearer " + token
            stripped = all(
                self.headers.get(name) is None
                for name in [
                    "X-API-Key",
                    "Cookie",
                    "Forwarded",
                    "X-Original-URL",
                ]
            )
            length = int(self.headers.get("Content-Length", "0"))
            if length > 16384:
                self.send_error(413)
                return
            body = self.rfile.read(length)
            observations = root / "broker-observed.json"
            # Concurrent agents call the broker at once.
            with observing:
                previous = (
                    json.loads(observations.read_text())
                    if observations.exists()
                    else {"requests": 0}
                )
                previous.update(
                    {
                        "requests": previous["requests"] + 1,
                        "credential_matches": authenticated,
                        "caller_overrides_removed": stripped,
                        "method": self.command,
                        "path": self.path,
                    }
                )
                observations.write_text(json.dumps(previous))
            if not authenticated or not stripped:
                self.send_error(403)
                return
            if self.path == "/v1/messages":
                self.model(body)
                return
            if self.path == "/v1/redirect":
                self.send_response(302)
                self.send_header("Location", "https://page.fixture.test/v1/stream")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            # These must not pass the broker's response header selection.
            self.send_header("Authorization", "Bearer " + token)
            self.send_header("Set-Cookie", "credential=" + token)
            self.end_headers()
            for index, value in enumerate([b"data: first\n\n", b"data: second\n\n"]):
                self.wfile.write(f"{len(value):x}\r\n".encode() + value + b"\r\n")
                self.wfile.flush()
                if index == 0:
                    if self.path == "/v1/stall":
                        self.close_connection = True
                        (root / "broker-stall-open").touch()
                        self.connection.settimeout(0.2)
                        deadline = time.monotonic() + 20
                        while time.monotonic() < deadline:
                            try:
                                closed = self.connection.recv(1) == b""
                            except TimeoutError:
                                continue
                            except (OSError, ssl.SSLError):
                                closed = True
                            if closed:
                                (root / "broker-stall-closed").touch()
                                return
                        raise TimeoutError("broker stream stayed open after revocation")
                    wait_for(lambda: (root / "broker-continue").exists(), timeout=15)
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

    class Server(http.server.ThreadingHTTPServer):
        daemon_threads = True

        def server_bind(self):
            # HTTPServer otherwise reverse-resolves this synthetic public IP
            # through ambient host DNS before our isolated DNS fixture starts.
            socketserver.TCPServer.server_bind(self)
            self.server_name = "fixture"
            self.server_port = self.server_address[1]

        def handle_error(self, *_args):
            pass

    plain = Server(("1.2.3.4", 80), Handler)
    secure = Server(("1.2.3.4", 443), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(config["certificate"], config["key"])
    secure.socket = context.wrap_socket(secure.socket, server_side=True)
    dns = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    dns.bind(("1.2.3.53", 53))
    dns.settimeout(0.2)
    rebinding = 0

    def resolve():
        nonlocal rebinding
        while not ending.is_set():
            try:
                packet, peer = dns.recvfrom(4096)
            except TimeoutError:
                continue
            offset, labels = 12, []
            while packet[offset]:
                length = packet[offset]
                offset += 1
                labels.append(packet[offset : offset + length].decode("ascii").lower())
                offset += length
            offset += 1
            question = packet[12 : offset + 4]
            name = ".".join(labels)
            with (root / "dns-questions.log").open("a") as questions:
                questions.write(name + "\n")
            addresses = ["1.2.3.4"]
            if name == "rebind.fixture.test":
                rebinding += 1
                addresses = ["1.2.3.4" if rebinding == 1 else "169.254.169.254"]
            elif name == "mixed.fixture.test":
                addresses.append("10.0.0.1")
            elif name == "node.fixture.test":
                addresses = ["1.2.4.1"]
            elif name not in ("page.fixture.test", "wrong.fixture.test"):
                addresses = []
            response = (
                struct.pack(
                    "!HHHHHH",
                    int.from_bytes(packet[:2], "big"),
                    0x8580,
                    1,
                    len(addresses),
                    0,
                    0,
                )
                + question
            )
            for address in addresses:
                response += (
                    b"\xc0\x0c"
                    + struct.pack("!HHIH", 1, 1, 0, 4)
                    + socket.inet_aton(address)
                )
            dns.sendto(response, peer)

    # QUIC-shaped datagrams; restricted guests must never reach this listener.
    datagrams = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    datagrams.bind(("1.2.3.4", 443))
    datagrams.settimeout(0.2)

    def observe_datagrams():
        while not ending.is_set():
            try:
                packet, _ = datagrams.recvfrom(2048)
            except TimeoutError:
                continue
            with (root / "udp-observed.log").open("ab") as observed:
                observed.write(packet[:64].rstrip(b"\n") + b"\n")

    threads = [
        threading.Thread(target=plain.serve_forever),
        threading.Thread(target=secure.serve_forever),
        threading.Thread(target=resolve),
        threading.Thread(target=observe_datagrams),
    ]
    for thread in threads:
        thread.start()
    (root / "serving").touch()
    try:
        sys.stdin.buffer.read()
    finally:
        ending.set()
        plain.shutdown()
        secure.shutdown()
        plain.server_close()
        secure.server_close()
        for thread in threads:
            thread.join(timeout=3)
            assert not thread.is_alive()
        dns.close()
        datagrams.close()
