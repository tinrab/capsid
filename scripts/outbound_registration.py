"""Reject invalid relay registrations using actual Cell-enrolled TLS identities."""

import json
import socket
import ssl
import struct
import uuid


def qualify(root, workers, relay_root, relay_id, address, port):
    def context(directory, label):
        member = json.loads((directory / "membership.json").read_bytes())
        result = ssl.create_default_context(cadata=member["cluster"]["ca_certificate"])
        certificate, key = root / f"{label}.crt", root / f"{label}.key"
        for path, value in (
            (certificate, member["certificate"]["certificate"]),
            (key, member["key"]),
        ):
            path.write_text(value)
            path.chmod(0o600)
        result.load_cert_chain(certificate, key)
        result.set_alpn_protocols(["cell-worker-outbound-v1"])
        return result

    def session(directory):
        status = json.loads((directory / "agent-status.json").read_bytes())
        assert status["state"]["kind"] == "connected"
        return {
            "node": status["node"],
            "agent": status["agent"],
            "controller_epoch": status["state"]["controller_epoch"],
        }

    def rejected(identity, value, name=None):
        try:
            with socket.create_connection((address, port), timeout=5) as raw:
                with identity.wrap_socket(
                    raw, server_hostname=f"proxy-{name or relay_id}.cell.invalid"
                ) as stream:
                    body = json.dumps(value).encode()
                    stream.sendall(struct.pack("!I", len(body)) + body)
                    # An approval always begins with a nonempty length prefix.
                    assert stream.recv(1) == b"", (
                        "invalid registration received an approval"
                    )
        except (ssl.SSLError, ConnectionResetError):
            pass

    worker, proxy = (
        context(workers[0], "worker-registration"),
        context(relay_root, "proxy-registration"),
    )
    current = {"version": 1, "session": session(workers[0])}
    rejected(worker, current)
    rejected(proxy, current)
    rejected(worker, {**current, "session": session(workers[1])})
    stale = json.loads(json.dumps(current))
    stale["session"]["agent"]["id"] = str(uuid.uuid4())
    rejected(worker, stale)
    rejected(worker, {**current, "version": 0})
    rejected(worker, current, name=str(uuid.uuid4()))
