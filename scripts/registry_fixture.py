"""Deterministic OCI registry with token, redirect, and failure controls.

It serves `test/app` from a layout and takes pushes to any repository, which
need a token scoped for push; tags pushed to other repositories are kept apart
from `test/app`'s.
"""

import base64
import copy
import hashlib
import json
import re
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

TOKEN = "fixture-transient-token-must-not-be-persisted"


APP = "test/app"

SCOPE = re.compile(r"repository:[a-z0-9][a-z0-9._/-]*:(pull|pull,push)")

MANIFEST = re.compile(r"/v2/([a-z0-9][a-z0-9._/-]*)/manifests/([^/]+)")

UPLOADS = re.compile(r"/v2/([a-z0-9][a-z0-9._/-]*)/blobs/uploads/")


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def identity(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


class RegistryFixture:
    def __init__(self, layout, other_layout=None, tls=None):
        self.blobs = {}
        self.records = []
        self.mode = "normal"
        self.cdn = None
        self.tls = tls
        self.manifests = {}
        self.tokens = 0
        self.login = None
        self.manifest_gate = None
        self.tags = {}
        self.uploads = 0
        self.primary = self.add_layout(layout)
        self.other = self.add_layout(other_layout) if other_layout else self.primary
        self.selected = self.primary
        self.layer = json.loads(self.blobs[self.primary])["layers"][0]["digest"]
        self.index = self.make_index()
        self.ambiguous = self.make_index(duplicate=True)
        docker = copy.deepcopy(json.loads(self.blobs[self.primary]))
        docker["mediaType"] = "application/vnd.docker.distribution.manifest.v2+json"
        docker["config"]["mediaType"] = "application/vnd.docker.container.image.v1+json"
        for layer in docker["layers"]:
            layer["mediaType"] = "application/vnd.docker.image.rootfs.diff.tar.gzip"
        self.docker = self.add_manifest(docker)
        state = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def handle(self):
                try:
                    super().handle()
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def reply(self, code, body=b"", headers=None):
                self.send_response(code)
                self.send_header("Content-Length", str(len(body)))
                for name, value in (headers or {}).items():
                    self.send_header(name, value)
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_GET(self):
                path = urlsplit(self.path)
                state.records.append(
                    {
                        "path": path.path,
                        "auth": self.headers.get("Authorization"),
                        "accept": self.headers.get("Accept"),
                        "query": parse_qs(path.query),
                    }
                )
                if path.path == "/cdn":
                    if state.mode == "cdn-challenge":
                        self.reply(
                            401,
                            headers={
                                "WWW-Authenticate": f'Bearer realm="{state.origin}/token"'
                            },
                        )
                    else:
                        self.reply(
                            200,
                            state.blobs[state.layer],
                            {"Content-Type": "application/octet-stream"},
                        )
                    return
                if state.mode == "too-large" and "/manifests/" in path.path:
                    self.send_response(200)
                    self.send_header("Content-Length", str(1024 * 1024 + 1))
                    self.end_headers()
                    self.close_connection = True
                    return
                if state.mode == "chunked-large" and "/manifests/" in path.path:
                    self.send_response(200)
                    self.send_header("Transfer-Encoding", "chunked")
                    self.end_headers()
                    try:
                        for _ in range(65):
                            self.wfile.write(b"4000\r\n" + bytes(16384) + b"\r\n")
                        self.wfile.write(b"0\r\n\r\n")
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    return
                if state.mode == "loop" and "/manifests/" in path.path:
                    self.reply(307, headers={"Location": self.path})
                    return
                if state.mode == "retry" and "/manifests/" in path.path:
                    self.reply(503, b"untrusted-private-error", {"Retry-After": "0"})
                    return
                if path.path == "/token":
                    state.tokens += 1
                    query = parse_qs(path.query)
                    scopes = query.get("scope", [])
                    if (
                        len(scopes) != 1
                        or not SCOPE.fullmatch(scopes[0])
                        or self.headers.get("Accept") != "application/json"
                    ):
                        self.reply(400, b"incorrect token scope or accept")
                    elif (
                        state.login is not None
                        and self.headers.get("Authorization")
                        != "Basic " + base64.b64encode(state.login.encode()).decode()
                    ):
                        self.reply(401, b"login required")
                    elif state.mode == "large-token":
                        self.reply(200, encode({"token": TOKEN + "x" * (64 * 1024)}))
                    else:
                        self.reply(
                            200,
                            encode({"token": TOKEN}),
                            {"Content-Type": "application/json"},
                        )
                    return
                if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                    self.reply(
                        401,
                        headers={
                            "WWW-Authenticate": f'Bearer realm="{state.origin}/token?scope=repository:wrong:push",service="fixture,service",scope="repository:wrong:push"'
                        },
                    )
                    return
                if "/manifests/" in path.path:
                    gate = state.manifest_gate
                    if gate is not None:
                        gate.wait(timeout=20)
                    repository, selector = MANIFEST.fullmatch(path.path).groups()
                    digest = (
                        {
                            "latest": state.selected,
                            "index": state.index,
                            "ambiguous": state.ambiguous,
                            "docker": state.docker,
                            **state.tags,
                        }
                        if repository == APP
                        else {
                            tag.removeprefix(f"{repository}:"): value
                            for tag, value in state.tags.items()
                            if tag.startswith(f"{repository}:")
                        }
                    ).get(selector, selector)
                    data = state.blobs.get(digest)
                    if data is None:
                        self.reply(404)
                    else:
                        advertised = (
                            "sha256:" + "0" * 64
                            if state.mode == "bad-header"
                            else digest
                        )
                        self.reply(
                            200,
                            data,
                            {
                                "Content-Type": state.manifests[digest],
                                "Docker-Content-Digest": advertised,
                            },
                        )
                    return
                if "/blobs/" in path.path:
                    digest = path.path.rsplit("/", 1)[1]
                    data = state.blobs.get(digest)
                    if data is None:
                        self.reply(404)
                        return
                    if digest == state.layer:
                        if state.mode in ("redirect", "downgrade"):
                            self.reply(
                                307,
                                headers={
                                    "Location": f"{state.cdn}/cdn?X-Amz-Signature=fixture-secret-url"
                                },
                            )
                            return
                        if state.mode == "corrupt":
                            data = bytes([data[0] ^ 1]) + data[1:]
                        if state.mode == "stall":
                            self.send_response(200)
                            self.send_header("Content-Length", str(len(data)))
                            self.end_headers()
                            try:
                                self.wfile.write(data[:1])
                                self.wfile.flush()
                                time.sleep(2)
                                self.wfile.write(data[1:])
                            except (BrokenPipeError, ConnectionResetError):
                                pass
                            return
                    self.reply(200, data, {"Content-Type": "application/octet-stream"})
                    return
                self.reply(404)

            def authorized(self):
                if self.headers.get("Authorization") == f"Bearer {TOKEN}":
                    return True
                self.reply(
                    401,
                    headers={
                        "WWW-Authenticate": f'Bearer realm="{state.origin}/token",service="fixture"'
                    },
                )
                return False

            def body(self):
                return self.rfile.read(int(self.headers.get("Content-Length", "0")))

            def do_HEAD(self):
                path = urlsplit(self.path).path
                if not self.authorized():
                    return
                found = "/blobs/" in path and path.rsplit("/", 1)[1] in state.blobs
                self.send_response(200 if found else 404)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_POST(self):
                path = urlsplit(self.path).path
                if not self.authorized():
                    return
                found = UPLOADS.fullmatch(path)
                if found is None:
                    self.reply(404)
                    return
                state.uploads += 1
                location = (
                    f"/uploads/{state.uploads}?state=fixture&repository={found[1]}"
                )
                self.reply(202, headers={"Location": location})

            def do_PUT(self):
                path = urlsplit(self.path)
                data = self.body()
                if not self.authorized():
                    return
                if path.path.startswith("/uploads/"):
                    query = parse_qs(path.query)
                    [digest] = query["digest"]
                    if query.get("state") != ["fixture"] or identity(data) != digest:
                        self.reply(400, b"digest mismatch")
                        return
                    state.blobs[digest] = data
                    [repository] = query["repository"]
                    self.reply(
                        201, headers={"Location": f"/v2/{repository}/blobs/{digest}"}
                    )
                    return
                found = MANIFEST.fullmatch(path.path)
                if found is None:
                    self.reply(404)
                    return
                repository, tag = found.groups()
                manifest = json.loads(data)
                named = [manifest["config"], *manifest["layers"]]
                if any(blob["digest"] not in state.blobs for blob in named):
                    self.reply(400, b"manifest blob unknown")
                    return
                digest = identity(data)
                state.blobs[digest] = data
                state.manifests[digest] = self.headers.get("Content-Type")
                state.tags[tag if repository == APP else f"{repository}:{tag}"] = digest
                self.reply(201, headers={"Docker-Content-Digest": digest})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            self.server.socket = context.wrap_socket(
                self.server.socket, server_side=True
            )
        self.authority = f"127.0.0.1:{self.server.server_port}"
        self.origin = f"{'https' if tls else 'http'}://{self.authority}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def add_manifest(self, value):
        data = encode(value)
        digest = identity(data)
        self.blobs[digest] = data
        self.manifests[digest] = value["mediaType"]
        return digest

    def add_layout(self, layout):
        layout = Path(layout)
        for path in (layout / "blobs/sha256").iterdir():
            self.blobs["sha256:" + path.name] = path.read_bytes()
        descriptor = json.loads((layout / "index.json").read_text())["manifests"][0]
        self.manifests[descriptor["digest"]] = descriptor["mediaType"]
        return descriptor["digest"]

    def make_index(self, duplicate=False):
        descriptor = {
            "mediaType": self.manifests[self.primary],
            "digest": self.primary,
            "size": len(self.blobs[self.primary]),
            "platform": {"os": "linux", "architecture": "amd64"},
        }
        other = copy.deepcopy(descriptor)
        if not duplicate:
            other["digest"] = "sha256:" + "0" * 64
            other["size"] = 1
            other["platform"]["architecture"] = "arm64"
        return self.add_manifest(
            {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "manifests": [descriptor, other],
            }
        )

    def close(self):
        if self.manifest_gate is not None:
            self.manifest_gate.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
