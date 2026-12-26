"""A shop at every name in `capsid.test`, where browsers sign in and stay
signed in by a cookie. Run as a script by `local_internet.World.serve`."""

import http.cookies
import http.server
import urllib.parse

from local_internet import serve

SHOP = "http://shop.capsid.test/"
OTHER = "http://other.capsid.test/"
PASSWORD = "letmein"
# The color of the page before someone signed in.
COLOR = (18, 52, 86)

SIGN_IN = f"""<!doctype html><title>Sign in</title>
<body style="background: rgb{COLOR}">
<form method="post"><input name="password" type="password"></form>"""

RECEIPT = "one kettle"

SIGNED_IN = "<!doctype html><title>Signed in</title><p>Welcome back."


class Shop(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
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
    serve(Shop)
