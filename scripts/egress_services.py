"""What guests reach, or must not reach, in `test_egress.py`: a page at every
address of the namespace, and with `--names` also a name server and a UDP echo.

Run as a script: `egress_services.py REQUESTS [--names]`, where REQUESTS is the
file that gets a line for each request of the page.
"""

import http.server
import json
import socket
import socketserver
import struct
import sys
import threading

DNS = "93.184.216.53"
PUBLIC = "93.184.216.34"
PAGE_PORT = 18080
ECHO_PORT = 18081
PAGE = b"CAPSID_PUBLIC\n"
# The private address proves that filtering still applies after resolution.
NAMES = {b"public.capsid.test": PUBLIC, b"private.capsid.test": "10.0.0.1"}


class Page(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(sys.argv[1], "a") as requests:
            address = self.connection.getsockname()[0]
            requests.write(json.dumps({"address": address, "path": self.path}) + "\n")
        self.send_response(200)
        self.send_header("Content-Length", str(len(PAGE)))
        self.end_headers()
        self.wfile.write(PAGE)

    def log_message(self, *_args):
        pass


def answer(request):
    """The reply to one query, or None for what is not one."""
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
    address = NAMES.get(b".".join(labels).lower())
    known = address and request[cursor + 1 : cursor + 5] == b"\x00\x01\x00\x01"
    header = request[:2] + struct.pack("!5H", 0x8180, 1, int(bool(known)), 0, 0)
    record = b""
    if known:
        record = struct.pack("!HHHIH", 0xC00C, 1, 1, 5, 4) + socket.inet_aton(address)
    return header + request[12 : cursor + 5] + record


class DnsStream(socketserver.StreamRequestHandler):
    def handle(self):
        while len(size := self.rfile.read(2)) == 2:
            reply = answer(self.rfile.read(int.from_bytes(size)))
            if reply is None:
                return
            self.wfile.write(struct.pack("!H", len(reply)) + reply)


class DnsDatagram(socketserver.BaseRequestHandler):
    def handle(self):
        request, server = self.request
        if (reply := answer(request)) is not None:
            server.sendto(reply, self.client_address)


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        data, server = self.request
        server.sendto(data, self.client_address)


def main():
    servers = [http.server.ThreadingHTTPServer(("0.0.0.0", PAGE_PORT), Page)]
    if "--names" in sys.argv:
        # A resolver forwards a query over the transport it arrived on.
        servers += [
            socketserver.ThreadingTCPServer((DNS, 53), DnsStream),
            socketserver.UDPServer((DNS, 53), DnsDatagram),
            socketserver.UDPServer((PUBLIC, ECHO_PORT), Echo),
        ]
    threads = [threading.Thread(target=server.serve_forever) for server in servers]
    for thread in threads:
        thread.start()
    print("READY", flush=True)
    for thread in threads:
        thread.join()


if __name__ == "__main__":
    main()
