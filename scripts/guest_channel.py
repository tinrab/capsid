"""The frames that Capsid's local and guest protocols put on a stream, and the
vsock of a Firecracker guest as the host reaches it."""

import json
import socket
import struct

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
