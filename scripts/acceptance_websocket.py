"""A WebSocket client (RFC 6455) on the standard library, for acceptance drivers.

It speaks plain HTTP/1.1 to one address, masks what it sends as a client must,
answers pings, and reads whole messages, joining fragments.
"""

import base64
import hashlib
import os
import socket
import struct

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

TEXT, BINARY, CLOSE, PING, PONG, CONTINUATION = 0x1, 0x2, 0x8, 0x9, 0xA, 0x0


class Refused(Exception):
    """The server answered the upgrade with something other than 101."""

    def __init__(self, status, body):
        super().__init__(f"the upgrade was answered {status}: {body}")
        self.status = status
        self.body = body


class Closed(Exception):
    """The server closed the socket, with a code and a reason."""

    def __init__(self, code, reason):
        super().__init__(f"the socket closed with {code} {reason!r}")
        self.code = code
        self.reason = reason


class WebSocket:
    """One client connection, upgraded on construction; `Refused` if the server declines."""

    def __init__(self, port, path, headers=None, address="127.0.0.1", timeout=30):
        self.sock = socket.create_connection((address, port), timeout=timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        lines = [
            f"GET {path} HTTP/1.1",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
        ]
        lines += [f"{name}: {value}" for name, value in (headers or {}).items()]
        self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        self.buffer = b""
        head = self._until(b"\r\n\r\n")
        status_line, *fields = head.decode("latin-1").split("\r\n")
        status = int(status_line.split(" ")[1])
        received = {}
        for field in fields:
            name, _, value = field.partition(":")
            received[name.strip().lower()] = value.strip()
        if status != 101:
            length = int(received.get("content-length", "0"))
            body = self._exactly(length) if length else b""
            self.sock.close()
            raise Refused(status, body.decode(errors="replace").strip())
        expected = base64.b64encode(
            hashlib.sha1((key + GUID).encode()).digest()
        ).decode()
        if received.get("sec-websocket-accept") != expected:
            self.sock.close()
            raise Refused(status, "the server's accept key does not match")

    def _fill(self):
        data = self.sock.recv(65536)
        if not data:
            raise ConnectionError("the server closed the connection")
        self.buffer += data

    def _until(self, marker):
        while marker not in self.buffer:
            self._fill()
        head, _, self.buffer = self.buffer.partition(marker)
        return head

    def _exactly(self, length):
        while len(self.buffer) < length:
            self._fill()
        data, self.buffer = self.buffer[:length], self.buffer[length:]
        return data

    def _send(self, opcode, payload):
        header = bytes([0x80 | opcode])
        length = len(payload)
        if length < 126:
            header += bytes([0x80 | length])
        elif length < 1 << 16:
            header += bytes([0x80 | 126]) + struct.pack("!H", length)
        else:
            header += bytes([0x80 | 127]) + struct.pack("!Q", length)
        mask = os.urandom(4)
        masked = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
        self.sock.sendall(header + mask + masked)

    def send(self, message):
        if isinstance(message, str):
            self._send(TEXT, message.encode())
        else:
            self._send(BINARY, bytes(message))

    def _frame(self):
        first, second = self._exactly(2)
        length = second & 0x7F
        if length == 126:
            (length,) = struct.unpack("!H", self._exactly(2))
        elif length == 127:
            (length,) = struct.unpack("!Q", self._exactly(8))
        mask = self._exactly(4) if second & 0x80 else None
        payload = self._exactly(length)
        if mask:
            payload = bytes(
                byte ^ mask[index % 4] for index, byte in enumerate(payload)
            )
        return bool(first & 0x80), first & 0x0F, payload

    def receive(self):
        """The next message: a str or bytes. Raises Closed when the server closes."""
        parts, kind = [], None
        while True:
            final, opcode, payload = self._frame()
            if opcode == PING:
                self._send(PONG, payload)
                continue
            if opcode == PONG:
                continue
            if opcode == CLOSE:
                code = (
                    struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else 1005
                )
                reason = payload[2:].decode(errors="replace")
                try:
                    self._send(CLOSE, payload[:2])
                except OSError:
                    pass
                raise Closed(code, reason)
            if opcode != CONTINUATION:
                kind = opcode
            parts.append(payload)
            if final:
                data = b"".join(parts)
                return data.decode() if kind == TEXT else data

    def close(self, code=1000, reason=""):
        """Close the socket, and wait for the server's close."""
        try:
            self._send(CLOSE, struct.pack("!H", code) + reason.encode())
            while True:
                self.receive()
        except (Closed, OSError):
            pass
        finally:
            self.sock.close()
