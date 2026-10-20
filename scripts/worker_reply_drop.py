"""Owned mTLS intermediary for committed worker-control reply-loss qualification."""

import hashlib
import http.client
import json
import select
import socket
import socketserver
import ssl
import subprocess
import threading
from urllib.parse import urlsplit


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


class WorkerReplyDrop:
    """Pin the fixture worker on both TLS hops and lose two successful replies."""

    def __init__(self, root, identity, credentials):
        self.records = []
        self.errors = []
        self.lock = threading.Lock()
        self.sockets = set()
        self.stopping = threading.Event()
        self.delivery = None
        self.ack = None
        self.capture_name = None
        self.stale = None
        self.latest_poll = None
        root.mkdir(mode=0o700)

        def private(name, value):
            path = root / name
            path.write_text(value)
            path.chmod(0o600)
            return path

        info = identity["info"]
        address = urlsplit("//" + info["endpoint"])
        self.upstream = address.hostname, address.port
        self.peer = hashlib.sha256(
            ssl.PEM_cert_to_DER_cert(credentials["certificate"])
        ).hexdigest()
        ca = private("ca.pem", info["ca_certificate"])
        ca_key = private("ca-key.pem", identity["ca_key"])
        worker_cert = private("worker.pem", credentials["certificate"])
        worker_key = private("worker-key.pem", credentials["key"])
        key, csr, certificate = (
            root / name for name in ["server-key.pem", "server.csr", "server.pem"]
        )
        extensions = private(
            "server.ext",
            f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:{address.hostname}\n",
        )
        for command in [
            [
                "openssl",
                "genpkey",
                "-algorithm",
                "EC",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-out",
                str(key),
            ],
            [
                "openssl",
                "req",
                "-new",
                "-key",
                str(key),
                "-subj",
                "/CN=cell-owned-control-fault",
                "-out",
                str(csr),
            ],
            [
                "openssl",
                "x509",
                "-req",
                "-in",
                str(csr),
                "-CA",
                str(ca),
                "-CAkey",
                str(ca_key),
                "-set_serial",
                "424242",
                "-days",
                "1",
                "-extfile",
                str(extensions),
                "-out",
                str(certificate),
            ],
        ]:
            subprocess.run(command, capture_output=True, check=True, timeout=20)
        key.chmod(0o600)
        server = ssl.create_default_context(
            ssl.Purpose.CLIENT_AUTH, cadata=info["ca_certificate"]
        )
        server.verify_mode = ssl.CERT_REQUIRED
        server.load_cert_chain(certificate, key)
        client = ssl.create_default_context(cadata=info["ca_certificate"])
        client.load_cert_chain(worker_cert, worker_key)
        self.client = client
        owner = self

        class Listener(socketserver.ThreadingTCPServer):
            address_family = (
                socket.AF_INET6 if ":" in address.hostname else socket.AF_INET
            )

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                incoming = outgoing = None
                try:
                    self.request.settimeout(10)
                    incoming = server.wrap_socket(self.request, server_side=True)
                    if (
                        hashlib.sha256(
                            incoming.getpeercert(binary_form=True)
                        ).hexdigest()
                        != owner.peer
                    ):
                        raise ValueError(
                            "fault fixture received another worker identity"
                        )
                    outgoing = client.wrap_socket(
                        socket.create_connection(owner.upstream, timeout=10),
                        server_hostname=address.hostname,
                    )
                    with owner.lock:
                        owner.sockets.update([incoming, outgoing])
                    header, body = owner.header(incoming)
                    if (
                        header.split(b"\r\n", 1)[0]
                        == b"POST /worker/v1/execution HTTP/1.1"
                    ):
                        body = owner.body(incoming, header, body)
                        outgoing.sendall(header + body)
                        reply_header, reply = owner.header(outgoing)
                        reply = owner.body(outgoing, reply_header, reply)
                        if reply_header.split(b"\r\n", 1)[0].split()[
                            1
                        ] == b"200" and owner.inspect(
                            json.loads(body), json.loads(reply)
                        ):
                            return
                        incoming.sendall(reply_header + reply)
                    else:
                        outgoing.sendall(header + body)
                        while not owner.stopping.is_set():
                            ready = [s for s in [incoming, outgoing] if s.pending()]
                            if not ready:
                                ready, _, _ = select.select(
                                    [incoming, outgoing], [], [], 0.2
                                )
                            for source in ready:
                                data = source.recv(65536)
                                if not data:
                                    # Relay TLS EOF as close_notify, rather than a
                                    # raw TCP truncation of the upgraded stream.
                                    for stream in [
                                        outgoing if source is incoming else incoming,
                                        source,
                                    ]:
                                        stream.unwrap().close()
                                    return
                                (outgoing if source is incoming else incoming).sendall(
                                    data
                                )
                except (OSError, ValueError) as error:
                    if not owner.stopping.is_set():
                        with owner.lock:
                            owner.errors.append(
                                type(error).__name__ + ": " + str(error)
                            )
                finally:
                    with owner.lock:
                        for stream in [incoming, outgoing]:
                            if stream is not None:
                                owner.sockets.discard(stream)
                                stream.close()

        self.server = Listener((address.hostname, 0), Handler)
        port = self.server.server_address[1]
        self.endpoint = (
            f"[{address.hostname}]:{port}"
            if ":" in address.hostname
            else f"{address.hostname}:{port}"
        )
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self.thread.start()

    @staticmethod
    def header(stream):
        data = b""
        while b"\r\n\r\n" not in data:
            block = stream.recv(65536)
            if not block:
                raise ValueError("incomplete HTTP header in control fixture")
            data += block
            if len(data) > 65536:
                raise ValueError("control fixture HTTP header exceeds 64 KiB")
        head, rest = data.split(b"\r\n\r\n", 1)
        return head + b"\r\n\r\n", rest

    @staticmethod
    def body(stream, header, data):
        fields = dict(
            line.split(b":", 1) for line in header.split(b"\r\n")[1:] if b":" in line
        )
        length = next(
            (int(v) for k, v in fields.items() if k.lower() == b"content-length"), None
        )
        if length is None or not 0 <= length <= 1024 * 1024:
            raise ValueError("control fixture requires a bounded content length")
        while len(data) < length:
            block = stream.recv(min(65536, length - len(data)))
            if not block:
                raise ValueError("incomplete control body")
            data += block
        if len(data) != length:
            raise ValueError("unexpected pipelined control message")
        return data

    def inspect(self, request, response):
        with self.lock:
            self.latest_poll = json.loads(json.dumps(request))
            delivery = response.get("delivery")
            if delivery is not None:
                command = delivery["command"]
                record = {
                    "instance": command["instance"]["id"],
                    "attempt": command["instance"]["attempt"],
                    "sequence": command["sequence"],
                    "command_sha256": digest(command),
                }
                if (
                    self.delivery is None
                    and command["instance"]["desired"] == "running"
                ):
                    self.delivery = record
                    self.records.append(dict(record, event="delivery_reply_dropped"))
                    return True
                if self.delivery == record and not any(
                    r["event"] == "delivery_replayed" for r in self.records
                ):
                    self.records.append(dict(record, event="delivery_replayed"))
            observation = request.get("observation")
            ack = response.get("acknowledged")
            if observation and ack:
                ownership = observation.get("ownership")
                if (
                    ownership
                    and ownership["cleanup"] != "pending"
                    and observation.get("completion") is not None
                ):
                    record = dict(ack, observation_sha256=digest(observation))
                    if self.ack is None:
                        self.ack = record
                        self.records.append(
                            dict(record, event="observation_ack_dropped")
                        )
                        return True
                    if self.ack == record and not any(
                        r["event"] == "observation_replayed" for r in self.records
                    ):
                        self.records.append(dict(record, event="observation_replayed"))
                if (
                    self.stale is None
                    and self.capture_name is not None
                    and observation["instance"]["spec"].get("name") == self.capture_name
                    and observation["instance"]["observed"]["kind"] == "stopped"
                    and observation.get("completion") is not None
                ):
                    self.stale = json.loads(json.dumps(request))
                    self.records.append(
                        {
                            "event": "stale_observation_captured",
                            "instance": observation["instance"]["id"],
                            "attempt": observation["instance"]["attempt"],
                            "sequence": observation["sequence"],
                            "request_sha256": digest(request),
                            "observation_sha256": digest(observation),
                            "receipt_sha256": digest(request.get("receipt")),
                        }
                    )
            return False

    def capture_terminal(self, name):
        with self.lock:
            assert self.stale is None and self.capture_name is None
            self.capture_name = name

    def replay_stale(self, *, observation_only=False):
        with self.lock:
            assert self.stale is not None, "no genuine worker observation was captured"
            request = json.loads(json.dumps(self.stale))
            if observation_only:
                assert self.latest_poll is not None
                current = json.loads(json.dumps(self.latest_poll))
                assert current["receipt"] is not None
                assert current["receipt"] != request["receipt"]
                current["observation"] = request["observation"]
                request = current
                for field in ["image", "management_image", "volumes"]:
                    request[field] = None
        connection = http.client.HTTPSConnection(
            *self.upstream, context=self.client, timeout=10
        )
        try:
            connection.request(
                "POST",
                "/worker/v1/execution",
                json.dumps(request),
                {"Content-Type": "application/json", "Connection": "close"},
            )
            response = connection.getresponse()
            data = response.read(1024 * 1024 + 1)
            assert len(data) <= 1024 * 1024
            record = {
                "event": (
                    "stale_observation_only_replayed"
                    if observation_only
                    else "stale_observation_replayed"
                ),
                "status": response.status,
                "receipt_present": request.get("receipt") is not None,
                "receipt_sha256": digest(request.get("receipt")),
                "observation_sha256": digest(request["observation"]),
                "acknowledged": (
                    json.loads(data).get("acknowledged")
                    if response.status == 200
                    else None
                ),
                "request_sha256": digest(request),
                "response_sha256": hashlib.sha256(data).hexdigest(),
                "instance": request["observation"]["instance"]["id"],
                "attempt": request["observation"]["instance"]["attempt"],
                "sequence": request["observation"]["sequence"],
            }
            with self.lock:
                self.records.append(record)
            return record
        finally:
            connection.close()

    def proof(self):
        with self.lock:
            return {
                "records": list(self.records),
                "errors": list(self.errors),
                "peer_sha256": self.peer,
                "endpoint": self.endpoint,
            }

    def close(self):
        self.stopping.set()
        self.server.shutdown()
        with self.lock:
            for stream in list(self.sockets):
                try:
                    stream.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        self.server.server_close()
        self.thread.join(timeout=10)
        assert not self.thread.is_alive(), "worker reply-loss fixture did not stop"
