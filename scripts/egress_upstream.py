"""The internet of `test_egress_policies.py`: names in `capsid.test`, and a server
with a certificate that says what each request carried.

Run as a script: `egress_upstream.py DIRECTORY`, which has the certificate
`page.crt` with its key, and gets the names that were asked for in `names`.
"""

import http.server
import json
import socket
import ssl
import sys
import threading
from pathlib import Path

from local_internet import DNS, answer

# What a request brought that a secret could be in.
CREDENTIALS = ("Authorization", "X-Api-Key", "Cookie")


def asked(query):
    """The name of a query, in lower case."""
    labels, cursor = [], 12
    while size := query[cursor]:
        labels.append(query[cursor + 1 : cursor + 1 + size].decode().lower())
        cursor += size + 1
    return ".".join(labels)


class Echo(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if self.headers.get("Upgrade") == "echo":
            self.send_response(101)
            self.send_header("Connection", "Upgrade")
            self.send_header("Upgrade", "echo")
            self.end_headers()
            self.wfile.write(self.rfile.readline())
            self.close_connection = True
            return
        body = json.dumps(
            {name: self.headers.get(name) for name in CREDENTIALS}
        ).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def main():
    directory = Path(sys.argv[1])
    plain = http.server.ThreadingHTTPServer(("0.0.0.0", 80), Echo)
    secure = http.server.ThreadingHTTPServer(("0.0.0.0", 443), Echo)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "page.crt", directory / "page.key")
    secure.socket = context.wrap_socket(
        secure.socket, server_side=True, do_handshake_on_connect=False
    )
    for server in (plain, secure):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as names:
        names.bind((DNS, 53))
        print("READY", flush=True)
        while True:
            query, peer = names.recvfrom(512)
            with (directory / "names").open("a") as seen:
                seen.write(asked(query) + "\n")
            names.sendto(answer(query), peer)


if __name__ == "__main__":
    main()
