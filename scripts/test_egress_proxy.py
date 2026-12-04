#!/usr/bin/env python3
"""Exercise the HTTP/CONNECT core in isolated host namespaces, without a VM."""

import argparse
import hashlib
import http.server
import json
import select
import signal
import socket
import socketserver
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def wait_for(probe, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError("proxy fixture observation deadline expired")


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
                            except socket.timeout:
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
            except socket.timeout:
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
            except socket.timeout:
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


def inside(report):
    report.mkdir(parents=True, exist_ok=False)
    proxy = fixture_process = stalled = None
    checks = []
    with tempfile.TemporaryDirectory(prefix="capsid-proxy-", dir="/tmp") as temporary:
        root = Path(temporary)
        root.chmod(0o700)
        certificate, key = root / "fixture.pem", root / "fixture.key"
        command(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=page.fixture.test",
                "-addext",
                "subjectAltName=DNS:page.fixture.test",
                "-keyout",
                str(key),
                "-out",
                str(certificate),
            ]
        )
        fixture_config = root / "fixture.json"
        fixture_config.write_text(
            json.dumps(
                {"root": str(root), "certificate": str(certificate), "key": str(key)}
            )
        )
        with (
            (report / "fixture.log").open("wb") as fixture_log,
            (report / "proxy.log").open("wb") as proxy_log,
        ):
            try:
                command(["ip", "link", "set", "lo", "up"])
                command(["ip", "addr", "add", "1.2.4.1/32", "dev", "lo"])
                fixture_process = subprocess.Popen(
                    [
                        "unshare",
                        "--net",
                        sys.executable,
                        __file__,
                        "--fixture",
                        str(fixture_config),
                    ],
                    stdin=subprocess.PIPE,
                    stdout=fixture_log,
                    stderr=fixture_log,
                )
                wait_for(lambda: (root / "namespace-ready").exists())
                command(
                    [
                        "ip",
                        "link",
                        "add",
                        "fixture0",
                        "type",
                        "veth",
                        "peer",
                        "name",
                        "fixture1",
                    ]
                )
                command(
                    ["ip", "link", "set", "fixture1", "netns", str(fixture_process.pid)]
                )
                command(["ip", "addr", "add", "10.44.0.1/30", "dev", "fixture0"])
                command(["ip", "link", "set", "fixture0", "up"])
                prefix = ["nsenter", f"--net=/proc/{fixture_process.pid}/ns/net", "--"]
                for arguments in [
                    ["ip", "link", "set", "lo", "up"],
                    ["ip", "addr", "add", "10.44.0.2/30", "dev", "fixture1"],
                    ["ip", "link", "set", "fixture1", "up"],
                    ["ip", "addr", "add", "1.2.3.4/32", "dev", "lo"],
                    ["ip", "addr", "add", "1.2.3.53/32", "dev", "lo"],
                ]:
                    command(prefix + arguments)
                command(["ip", "route", "add", "1.2.3.0/24", "via", "10.44.0.2"])
                (root / "configured").touch()
                wait_for(lambda: (root / "serving").exists())
                config = root / "proxy.json"
                config.write_text(
                    json.dumps(
                        {
                            "root": str(root / "state"),
                            "listen": "127.0.0.1:3128",
                            "dns_upstream": "1.2.3.53",
                            "protected": ["127.0.0.1", "10.44.0.1", "1.2.4.1"],
                            "limits": {
                                "concurrent": 2,
                                "requests": 64,
                                "bytes": 262144,
                                "lifetime_seconds": 60,
                                "idle_seconds": 3,
                            },
                        }
                    )
                )
                binary = REPO / "target/debug/examples/egress_proxy"
                proxy = subprocess.Popen(
                    [binary, config],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=proxy_log,
                )
                ready = line(proxy)
                assert ready["event"] == "ready"

                def curl(url, extra=()):
                    return subprocess.run(
                        [
                            "curl",
                            "--silent",
                            "--show-error",
                            "--fail",
                            "--max-time",
                            "6",
                            "--noproxy",
                            "",
                            "--proxy",
                            "http://127.0.0.1:3128",
                            "--cacert",
                            str(certificate),
                            *extra,
                            url,
                        ],
                        capture_output=True,
                        timeout=8,
                    )

                for scheme in ["http", "https"]:
                    result = curl(f"{scheme}://page.fixture.test/")
                    assert result.returncode == 0, result.stderr.decode()
                    assert result.stdout == b"allowed-page\n"
                    checks.append(scheme + "_forwarding")
                for url, extra, status in [
                    ("http://denied.fixture.test/", (), b"403"),
                    (
                        "http://page.fixture.test/",
                        ("-H", "Host: other.fixture.test"),
                        b"400",
                    ),
                    ("http://169.254.169.254/", (), b"400"),
                    ("http://mixed.fixture.test/", (), b"403"),
                    ("http://node.fixture.test/", (), b"403"),
                ]:
                    result = curl(url, extra)
                    assert result.returncode != 0 and status in result.stderr, (
                        result.stderr.decode()
                    )
                checks.append("denied_authority_ip_and_mixed_dns")
                assert curl("http://rebind.fixture.test/").returncode == 0
                rebound = curl("http://rebind.fixture.test/")
                assert rebound.returncode != 0 and b"403" in rebound.stderr, (
                    rebound.stderr.decode()
                )
                checks.append("dns_rebinding_denied")
                wait_for(
                    lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                )
                previous = {
                    value["id"] for value in control(proxy, "operations")["operations"]
                }
                assert curl("http://page.fixture.test/truncated").returncode != 0
                wait_for(
                    lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                )
                truncated = [
                    value
                    for value in control(proxy, "operations")["operations"]
                    if value["id"] not in previous
                ]
                assert len(truncated) == 1
                assert truncated[0]["state"] == {
                    "kind": "closed",
                    "outcome": "uncertain",
                }
                checks.append("truncated_content_length_retains_uncertainty")
                losses = []

                def mutations():
                    count = root / "mutation-count"
                    return int(count.read_text()) if count.exists() else 0

                for stage, outcome in [
                    ("reserve", "cancelled"),
                    ("dispatch", "uncertain"),
                    ("credit", "uncertain"),
                    ("close", "completed"),
                ]:
                    wait_for(
                        lambda: (
                            control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                        )
                    )
                    before = control(proxy, "inspect")["grant"]
                    count = mutations()
                    assert control(proxy, "lose-" + stage)["event"] == "armed"
                    result = curl(
                        "http://page.fixture.test/mutation",
                        ("--data-binary", "fixture"),
                    )
                    if stage == "close":
                        assert result.returncode == 0 and result.stdout == b"applied\n"
                    else:
                        assert result.returncode != 0
                    wait_for(
                        lambda: (
                            control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                        )
                    )
                    lost = control(proxy, "loss")
                    assert lost["stage"] == stage
                    after = control(proxy, "inspect")["grant"]
                    assert after["id"] == before["id"]
                    assert after["usage"]["requests"] == before["usage"]["requests"] + 1
                    assert after["usage"]["bytes"] >= before["usage"]["bytes"]
                    assert mutations() == count + (stage == "close")
                    reopened = control(proxy, "reopen")["grant"]
                    assert reopened["usage"] == after["usage"]
                    operations = control(proxy, "operations")["operations"]
                    operation = next(
                        value
                        for value in operations
                        if value["id"] == lost["reservation"]["id"]
                    )
                    assert operation["state"] == {"kind": "closed", "outcome": outcome}
                    for key in (
                        "id",
                        "grant",
                        "deadline_ms",
                        "target",
                    ):
                        assert operation[key] == lost["reservation"][key]
                    assert operation["bytes"] >= lost["reservation"]["bytes"]
                    # Read-only traffic may wait for the lost cleanup ACK to be
                    # reconciled. The following explicit mutation is sent once.
                    wait_for(lambda: curl("http://page.fixture.test/").returncode == 0)
                    assert mutations() == count + (stage == "close")
                    result = curl(
                        "http://page.fixture.test/mutation",
                        ("--data-binary", "fixture"),
                    )
                    assert result.returncode == 0 and result.stdout == b"applied\n"
                    assert mutations() == count + (stage == "close") + 1
                    losses.append(
                        {
                            "stage": stage,
                            "before": before,
                            "lost": lost,
                            "after_cleanup": after,
                            "reopened": reopened,
                            "retained_operation": operation,
                            "mutations_after_explicit_request": mutations(),
                        }
                    )
                    (report / "loss-recovery.json").write_text(
                        json.dumps(losses, indent=2) + "\n"
                    )
                    checks.append("lost_" + stage + "_reply_reconciled_without_replay")
                stalled = subprocess.Popen(
                    [
                        "curl",
                        "--silent",
                        "--show-error",
                        "--no-buffer",
                        "--noproxy",
                        "",
                        "--proxy",
                        "http://127.0.0.1:3128",
                        "http://page.fixture.test/stall",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                assert select.select([stalled.stdout], [], [], 3)[0]
                assert stalled.stdout.readline() == b"data: start\n"
                started = time.monotonic()
                assert control(proxy, "revoke")["event"] == "revoked"
                stalled.wait(timeout=2)
                assert stalled.returncode != 0
                assert time.monotonic() - started < 2
                wait_for(
                    lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                )
                checks.append("revocation_closes_active_stream_and_releases_handlers")
                stopped = control(proxy, "stop")
                assert (
                    stopped["event"] == "stopped"
                    and stopped["grant"]["usage"]["active"] == 0
                )
                end(proxy)
                end(fixture_process)
                assert proxy.returncode == fixture_process.returncode == 0
                # The kernel removes a network namespace, and the veth pair
                # in it, some time after its last process exits.
                wait_for(
                    lambda: (
                        subprocess.run(
                            ["ip", "link", "show", "fixture0"],
                            capture_output=True,
                            timeout=5,
                        ).returncode
                        != 0
                    )
                )
                summary = {
                    "scope": "host_namespace_proxy_core",
                    "guest_firewall_qualified": False,
                    "vms_started": 0,
                    "checks": checks,
                    "all_processes_ended": True,
                    "fixture_interfaces_reclaimed": True,
                    "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                }
                (report / "summary.json").write_text(
                    json.dumps(summary, indent=2) + "\n"
                )
                print(json.dumps(summary))
            finally:
                end(stalled)
                end(proxy)
                end(fixture_process)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--inside", action="store_true")
    parser.add_argument("--fixture", type=Path)
    args = parser.parse_args()
    if args.fixture:
        fixture(args.fixture)
    elif args.inside:
        inside(args.report_dir.resolve())
    else:
        if args.report_dir is None:
            parser.error("--report-dir is required")
        subprocess.run(
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--mount",
                "--net",
                "--pid",
                "--fork",
                "--mount-proc",
                "--kill-child=SIGKILL",
                sys.executable,
                __file__,
                "--inside",
                "--report-dir",
                str(args.report_dir.resolve()),
            ],
            check=True,
            timeout=120,
        )


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_args: sys.exit(1))
    main()
