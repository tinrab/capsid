"""A fake OpenID Connect provider for sign-in suites.

It serves discovery, a JWKS with one RSA key, the device authorization grant,
an authorization endpoint, and a token endpoint over HTTPS, with a CA and keys
made by `openssl`. The token endpoint answers `authorization_pending` until
the suite approves a user code with `approve`, naming the claims of the ID
token to issue, or declines it with `deny`. The authorization endpoint sends
a browser back at once with a code for the person `browser_person` names, or
with `access_denied` when it names nobody. ID tokens are signed with
`openssl dgst -sha256 -sign`.
"""

import base64
import hashlib
import json
import secrets
import ssl
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit

KEY_ID = "fixture-key"

CODE_LIFETIME = 120

TOKEN_LIFETIME = 300


def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def openssl(*argv, input=None):
    return subprocess.run(
        ["openssl", *map(str, argv)],
        input=input,
        capture_output=True,
        check=True,
        timeout=60,
    ).stdout


class OidcProvider:
    def __init__(self, root, client_id, client_secret):
        self.root = root
        self.client_id = client_id
        self.client_secret = client_secret
        self.ca_file = root / "ca.pem"
        self.signing_key = root / "signing.key"
        self.codes = {}
        self.grants = {}
        self.browser_person = None
        self.lock = threading.Lock()
        self.make_keys()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self.handler())
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(root / "server.pem", root / "server.key")
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.issuer = f"https://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def make_keys(self):
        root = self.root
        openssl(
            "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-keyout", root / "ca.key", "-out", self.ca_file, "-days", "2",
            "-subj", "/CN=fixture provider CA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        )  # fmt: skip
        openssl(
            "req", "-newkey", "rsa:2048", "-nodes",
            "-keyout", root / "server.key", "-out", root / "server.csr",
            "-subj", "/CN=127.0.0.1",
        )  # fmt: skip
        extensions = root / "server.ext"
        extensions.write_text(
            "basicConstraints=CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectAltName=IP:127.0.0.1\n"
        )
        openssl(
            "x509", "-req", "-in", root / "server.csr",
            "-CA", self.ca_file, "-CAkey", root / "ca.key", "-CAcreateserial",
            "-out", root / "server.pem", "-days", "2", "-extfile", extensions,
        )  # fmt: skip
        openssl("genrsa", "-out", self.signing_key, "2048")
        modulus = openssl("rsa", "-in", self.signing_key, "-noout", "-modulus")
        modulus = modulus.decode().strip().removeprefix("Modulus=")
        self.jwk = {
            "kty": "RSA",
            "kid": KEY_ID,
            "use": "sig",
            "alg": "RS256",
            "n": b64url(bytes.fromhex(modulus)),
            "e": "AQAB",
        }

    def id_token(self, claims):
        now = int(time.time())
        header = {"alg": "RS256", "kid": KEY_ID, "typ": "JWT"}
        payload = {
            "iss": self.issuer,
            "aud": self.client_id,
            "iat": now,
            "exp": now + TOKEN_LIFETIME,
            "email_verified": True,
            **claims,
        }
        signed = ".".join(
            b64url(json.dumps(part, separators=(",", ":")).encode())
            for part in (header, payload)
        )
        signature = openssl(
            "dgst", "-sha256", "-sign", self.signing_key, input=signed.encode()
        )
        return f"{signed}.{b64url(signature)}"

    def approve(self, user_code, **claims):
        """Approves a code for the person `claims` describe, such as `email`."""
        with self.lock:
            self.codes[user_code]["claims"] = claims

    def deny(self, user_code):
        with self.lock:
            self.codes[user_code]["denied"] = True

    def handler(self):
        provider = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def reply(self, code, body):
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def form(self):
                length = int(self.headers.get("content-length", "0"))
                fields = parse_qs(self.rfile.read(length).decode())
                return {name: values[0] for name, values in fields.items()}

            def client(self, form):
                return (
                    form.get("client_id") == provider.client_id
                    and form.get("client_secret") == provider.client_secret
                )

            def do_GET(self):
                issuer = provider.issuer
                if self.path == "/.well-known/openid-configuration":
                    self.reply(
                        200,
                        {
                            "issuer": issuer,
                            "token_endpoint": f"{issuer}/token",
                            "jwks_uri": f"{issuer}/jwks",
                            "device_authorization_endpoint": f"{issuer}/device",
                            "authorization_endpoint": f"{issuer}/authorize",
                            "response_types_supported": ["code"],
                            "subject_types_supported": ["public"],
                            "id_token_signing_alg_values_supported": ["RS256"],
                        },
                    )
                elif self.path == "/jwks":
                    self.reply(200, {"keys": [provider.jwk]})
                elif self.path.startswith("/authorize?"):
                    self.authorize()
                else:
                    self.reply(404, {"error": "not_found"})

            def authorize(self):
                query = {
                    name: values[0]
                    for name, values in parse_qs(urlsplit(self.path).query).items()
                }
                back = {"state": query.get("state", "")}
                person = provider.browser_person
                if (
                    query.get("client_id") != provider.client_id
                    or query.get("code_challenge_method") != "S256"
                    or person is None
                ):
                    back["error"] = "access_denied"
                else:
                    code = secrets.token_urlsafe(24)
                    with provider.lock:
                        provider.grants[code] = {
                            "claims": {**person, "nonce": query.get("nonce")},
                            "redirect_uri": query.get("redirect_uri"),
                            "challenge": query.get("code_challenge"),
                        }
                    back["code"] = code
                self.send_response(302)
                self.send_header(
                    "location", f"{query.get('redirect_uri')}?{urlencode(back)}"
                )
                self.send_header("content-length", "0")
                self.end_headers()

            def do_POST(self):
                form = self.form()
                if not self.client(form):
                    self.reply(401, {"error": "invalid_client"})
                elif self.path == "/device":
                    self.device()
                elif self.path == "/token":
                    self.token(form)
                else:
                    self.reply(404, {"error": "not_found"})

            def device(self):
                user_code = secrets.token_hex(4).upper()
                device_code = secrets.token_urlsafe(24)
                with provider.lock:
                    provider.codes[user_code] = {
                        "device_code": device_code,
                        "expires": time.monotonic() + CODE_LIFETIME,
                    }
                verification = f"{provider.issuer}/activate"
                self.reply(
                    200,
                    {
                        "device_code": device_code,
                        "user_code": user_code,
                        "verification_uri": verification,
                        "verification_uri_complete": f"{verification}?code={user_code}",
                        "expires_in": CODE_LIFETIME,
                        # The controller polls every second.
                        "interval": 1,
                    },
                )

            def token(self, form):
                if form.get("grant_type") == "authorization_code":
                    self.redeem(form)
                    return

                if (
                    form.get("grant_type")
                    != "urn:ietf:params:oauth:grant-type:device_code"
                ):
                    self.reply(400, {"error": "unsupported_grant_type"})
                    return

                with provider.lock:
                    code = next(
                        (
                            code
                            for code in provider.codes.values()
                            if code["device_code"] == form.get("device_code")
                        ),
                        None,
                    )
                if code is None:
                    self.reply(400, {"error": "invalid_grant"})
                elif code.get("denied"):
                    self.reply(400, {"error": "access_denied"})
                elif time.monotonic() > code["expires"]:
                    self.reply(400, {"error": "expired_token"})
                elif "claims" not in code:
                    self.reply(400, {"error": "authorization_pending"})
                else:
                    self.reply(
                        200,
                        {
                            "access_token": secrets.token_urlsafe(16),
                            "token_type": "Bearer",
                            "id_token": provider.id_token(code["claims"]),
                        },
                    )

            def redeem(self, form):
                with provider.lock:
                    grant = provider.grants.pop(form.get("code"), None)
                verifier = form.get("code_verifier", "").encode()
                challenge = b64url(hashlib.sha256(verifier).digest())
                if (
                    grant is None
                    or grant["redirect_uri"] != form.get("redirect_uri")
                    or grant["challenge"] != challenge
                ):
                    self.reply(400, {"error": "invalid_grant"})
                    return

                self.reply(
                    200,
                    {
                        "access_token": secrets.token_urlsafe(16),
                        "token_type": "Bearer",
                        "id_token": provider.id_token(grant["claims"]),
                    },
                )

        return Handler
