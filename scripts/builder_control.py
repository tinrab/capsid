"""Bounded builder control connection for direct real-VM acceptance drivers."""

import json
import socket
import struct
import threading
import time

from guest_images import BUILDER_PROTOCOL_VERSION


def exact(stream, length):
    result = bytearray()
    while len(result) < length:
        chunk = stream.recv(length - len(result))
        if not chunk:
            raise ConnectionError("builder control stream closed")
        result.extend(chunk)
    return result


class BuilderControl:
    def __init__(self, process, path, attempt, reuse=False):
        self.process, self.path, self.attempt, self.reuse = (
            process,
            path,
            attempt,
            reuse,
        )
        self.resolution, self.error = None, None
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        deadline = time.monotonic() + 55
        while (
            not self.stop.is_set()
            and self.process.poll() is None
            and time.monotonic() < deadline
        ):
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
                stream.settimeout(2)
                try:
                    stream.connect(str(self.path))
                    stream.sendall(b"CONNECT 1025\n")
                    acknowledgement = bytearray()
                    while not acknowledgement.endswith(b"\n"):
                        acknowledgement.extend(exact(stream, 1))
                        if len(acknowledgement) > 64:
                            raise ValueError("oversized builder vsock acknowledgement")
                    if not acknowledgement.startswith(b"OK "):
                        raise ConnectionError("builder port is not ready")
                except OSError:
                    self.stop.wait(0.02)
                    continue
                try:
                    length = struct.unpack(">I", exact(stream, 4))[0]
                    assert 0 < length <= 65536
                    resolution = json.loads(exact(stream, length))
                    assert (
                        resolution["schema_version"] == BUILDER_PROTOCOL_VERSION
                        and resolution["attempt"] == self.attempt
                    ), resolution
                    decision = json.dumps(
                        {
                            "schema_version": BUILDER_PROTOCOL_VERSION,
                            "attempt": self.attempt,
                            "action": "reuse" if self.reuse else "materialize",
                        }
                    ).encode()
                    stream.sendall(struct.pack(">I", len(decision)) + decision)
                    self.resolution = resolution
                except Exception as error:
                    self.error = error
                return

    def close(self):
        self.stop.set()
        self.thread.join(timeout=3)
        assert not self.thread.is_alive(), "builder control thread did not finish"
        if self.error is not None:
            raise self.error
