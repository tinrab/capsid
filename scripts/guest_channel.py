"""The frames that Capsid's local and guest protocols put on a stream, and the
vsock of a Firecracker guest as the host reaches it."""

import json
import socket
import struct
import uuid

from guest_images import PROTOCOL_VERSION

# What the guest agent takes in one message, and in one piece of a forwarded
# TCP stream.
MESSAGE_BYTES = 65536
DATA_BYTES = 16384


def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        part = stream.recv(size - len(data))
        if not part:
            raise ConnectionError(f"the stream ended {size - len(data)} bytes early")
        data += part
    return bytes(data)


def connect(directory, port, timeout=3):
    """A stream to `port` of the guest whose VM directory is `directory`."""
    stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        stream.settimeout(timeout)
        stream.connect(str(directory / "vsock.sock"))
        stream.sendall(f"CONNECT {port}\n".encode())
        reply = b""
        while not reply.endswith(b"\n") and len(reply) < 64:
            reply += exact(stream, 1)
        assert reply.startswith(b"OK "), reply
        return stream
    except BaseException:
        stream.close()
        raise


def send_data(stream, data):
    stream.sendall(struct.pack("!I", len(data)) + data)


def receive_data(stream, limit=DATA_BYTES):
    size = struct.unpack("!I", exact(stream, 4))[0]
    assert size <= limit, size
    return exact(stream, size)


def send(stream, value):
    data = json.dumps(value).encode()
    assert len(data) <= MESSAGE_BYTES, len(data)
    send_data(stream, data)


def receive(stream, limit=MESSAGE_BYTES):
    return json.loads(receive_data(stream, limit))


def forward(stream, request):
    """What a guest's port answers to `request` over a forwarded TCP stream,
    until both sides have closed it."""
    send_data(stream, request)
    send_data(stream, b"")
    response = b""
    while data := receive_data(stream):
        response += data
    stream.sendall(b"DONE")
    assert exact(stream, 4) == b"DONE"
    return response


class GuestStream:
    """The host's end of a stream with a guest, as `capsid-protocol`'s `stream`
    frames it. Its connection is never cut here, so none resumes."""

    DATA, END, TAKEN, STOP, PING, GONE = range(6)
    WINDOW = 256 * 1024
    MAX_DATA = 16 * 1024

    @classmethod
    def accept(cls, wire):
        opened = receive(wire)
        assert opened["version"] == PROTOCOL_VERSION, opened
        if opened["resumes"]:
            wire.sendall(struct.pack(">BQ", cls.GONE, 0))
            return None
        return cls(wire)

    @classmethod
    def open(cls, wire):
        stream = {"version": PROTOCOL_VERSION, "stream": str(uuid.uuid4())}
        send(wire, {**stream, "resumes": False})
        return cls(wire)

    def __init__(self, wire):
        self.wire = wire
        self.buffer = bytearray()
        self.ended = False
        self.taken = self.sent = self.acknowledged = 0
        # Each side says first what it has, and sends data after that.
        self.put(self.TAKEN, 0)
        self.frame()

    def fileno(self):
        return self.wire.fileno()

    def put(self, kind, value, data=b""):
        self.wire.sendall(struct.pack(">BQ", kind, value) + data)

    def frame(self):
        kind, value = struct.unpack(">BQ", exact(self.wire, 9))
        if kind == self.DATA:
            self.buffer += exact(self.wire, value)
            self.taken += value
            self.put(self.TAKEN, self.taken)
        elif kind == self.END:
            self.ended = True
            self.taken += 1
            self.put(self.TAKEN, self.taken)
        elif kind == self.TAKEN:
            self.acknowledged = value

    def recv(self, count):
        while not self.buffer and not self.ended:
            self.frame()
        data = bytes(self.buffer[:count])
        del self.buffer[:count]
        return data

    def sendall(self, data):
        for start in range(0, len(data), self.MAX_DATA):
            piece = data[start : start + self.MAX_DATA]
            while self.sent + len(piece) - self.acknowledged > self.WINDOW:
                self.frame()
            self.put(self.DATA, len(piece), piece)
            self.sent += len(piece)

    def end(self):
        """Say that nothing follows, and wait until the guest has taken all."""
        self.put(self.END, 0)
        self.sent += 1
        while self.acknowledged < self.sent:
            self.frame()

    def close(self):
        """End both directions, or the guest keeps the stream for one that resumes."""
        self.end()
        while not self.ended:
            self.frame()
