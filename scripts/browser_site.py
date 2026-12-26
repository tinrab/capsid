"""A shop at every name in `capsid.test`, where browsers sign in and stay
signed in by a cookie, and on port 8080 a proxy with a password. Run as a script
by `local_internet.World.serve`."""

import base64
import hashlib
import http.client
import http.cookies
import http.server
import socket
import threading
import urllib.parse

from acceptance_websocket import GUID
from local_internet import PROXY, WEB, serve

SHOP = "http://shop.capsid.test/"
OTHER = "http://other.capsid.test/"
PASSWORD = "letmein"
# The color of the page before someone signed in.
COLOR = (18, 52, 86)

SIGN_IN = f"""<!doctype html><title>Sign in</title>
<body style="background: rgb{COLOR}">
<form method="post"><input name="password" type="password"></form>"""

RECEIPT = "one kettle"

PROXY_PORT = 8080
PROXY_PASSWORD = "rented"

SIGNED_IN = "<!doctype html><title>Signed in</title><p>Welcome back."


class Proxy(http.server.BaseHTTPRequestHandler):
    """Takes `ana-` and anything after it as the name, and keeps it as a header."""

    def signed_in(self):
        given = self.headers.get("Proxy-Authorization", "").removeprefix("Basic ")
        self.user, _, password = base64.b64decode(given).decode().partition(":")
        if self.user.startswith("ana-") and password == PROXY_PASSWORD:
            return True
        self.send_response(407)
        self.send_header("Proxy-Authenticate", 'Basic realm="secret realm"')
        self.send_header("Content-Length", "0")
        self.end_headers()
        return False

    def do_GET(self):
        if not self.signed_in():
            return
        url = urllib.parse.urlsplit(self.path)
        site = http.client.HTTPConnection(url.netloc, source_address=(PROXY, 0))
        site.request("GET", url.path or "/", headers={"X-Proxy-User": self.user})
        answer = site.getresponse()
        body = answer.read()
        self.send_response(answer.status)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_CONNECT(self):
        if not self.signed_in():
            return
        host, port = self.path.split(":")
        site = socket.create_connection((host, int(port)), source_address=(PROXY, 0))
        self.send_response(200)
        self.end_headers()
        back = threading.Thread(target=pump, args=(site, self.connection))
        back.start()
        pump(self.connection, site)
        back.join()


def pump(source, sink):
    while data := source.recv(4096):
        sink.sendall(data)
    sink.shutdown(socket.SHUT_WR)


class Shop(http.server.BaseHTTPRequestHandler):
    # A WebSocket needs it.
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if self.path == "/visitor":
            user = self.headers.get("X-Proxy-User", "")
            self.answer(200, f"{self.client_address[0]} {user}")
            return
        if self.path == "/echo":
            key = self.headers["Sec-WebSocket-Key"] + GUID
            accepted = base64.b64encode(hashlib.sha1(key.encode()).digest()).decode()
            self.send_response(101)
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", accepted)
            self.end_headers()
            self.connection.recv(1)
            return
        if self.path == "/receipt":
            attachment = {"Content-Disposition": 'attachment; filename="receipt.txt"'}
            self.answer(200, RECEIPT, attachment)
            return
        cookie = http.cookies.SimpleCookie(self.headers.get("Cookie", ""))
        signed_in = "session" in cookie and cookie["session"].value == "ana"
        self.answer(200, SIGNED_IN if signed_in else SIGN_IN)

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"])).decode()
        given = urllib.parse.parse_qs(body).get("password")
        if given == [PASSWORD]:
            cookie = "session=ana; Max-Age=86400; HttpOnly"
            self.answer(303, "", {"Location": "/", "Set-Cookie": cookie})
        else:
            self.answer(200, SIGN_IN)

    def answer(self, status, text, headers=None):
        body = text.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    # No name server answers in this namespace for the proxy.
    known = socket.getaddrinfo
    socket.getaddrinfo = lambda host, *rest: known(
        WEB if host.endswith(".capsid.test") else host, *rest
    )
    proxy = http.server.ThreadingHTTPServer(("0.0.0.0", PROXY_PORT), Proxy)
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    serve(Shop)
