"""Drop one successful API reply after the real upstream has completed it."""

import hashlib
import http.server
import json
import socket
import socketserver
import threading
from contextlib import contextmanager
from types import SimpleNamespace

from cli_session import UnixHTTP


@contextmanager
def drop_reply(path, upstream, method, route):
    """Yield a private Unix transport that forwards requests and loses one reply."""
    dropped, errors = [], []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_GET(self):
            self.forward()

        def do_POST(self):
            self.forward()

        def forward(self):
            connection = UnixHTTP(upstream)
            try:
                self.connection.settimeout(30)
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 <= length <= 1024 * 1024:
                    raise ValueError("fixture request exceeds 1 MiB")
                body = self.rfile.read(length)
                connection.request(
                    self.command,
                    self.path,
                    body,
                    {
                        "Content-Type": self.headers.get(
                            "Content-Type", "application/json"
                        )
                    },
                )
                response = connection.getresponse()
                result = response.read(4 * 1024 * 1024 + 1)
                if len(result) > 4 * 1024 * 1024:
                    raise ValueError("fixture response exceeds 4 MiB")
                if (
                    self.command == method
                    and self.path == route
                    and not dropped
                    and 200 <= response.status < 300
                ):
                    request = json.loads(body)
                    accepted = json.loads(result)
                    dropped.append(
                        {
                            "method": self.command,
                            "path": self.path,
                            "status": response.status,
                            "request_id": request["request_id"],
                            "request_sha256": hashlib.sha256(body).hexdigest(),
                            "response_sha256": hashlib.sha256(result).hexdigest(),
                            "workload": accepted["workload"]["id"],
                            "revision": accepted["revision"]["id"],
                            "generation": accepted["workload"]["generation"],
                            "template_generation": accepted["workload"][
                                "template_generation"
                            ],
                            "desired_replicas": accepted["workload"][
                                "desired_replicas"
                            ],
                        }
                    )
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                self.send_response(response.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(result)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(result)
                self.close_connection = True
            except Exception as error:  # noqa: BLE001 - propagate thread failures to the driver
                errors.append(str(error))
                self.close_connection = True
            finally:
                connection.close()

    with socketserver.UnixStreamServer(str(path), Handler) as server:
        path.chmod(0o600)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        thread.start()
        try:
            yield SimpleNamespace(path=path, dropped=dropped, errors=errors)
        finally:
            server.shutdown()
            thread.join(timeout=10)
            assert not thread.is_alive(), "reply-loss fixture did not terminate"
            path.unlink()
