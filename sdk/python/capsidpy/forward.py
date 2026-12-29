"""A port of a sandbox at an address of this machine."""

import contextlib
import socket
import threading
from typing import Self

from capsidpy.constants import TCP_PROTOCOL
from capsidpy.errors import CapsidError
from capsidpy.guest import Client, _segment

PIECE_BYTES = 65536


class Forward:
    """Relays connections to a loopback address here to a port in a sandbox.

    `address` is `127.0.0.1` with a free `port`, until `close` or the end of a
    `with` block. A connection wakes a sandbox that sleeps, and one that the
    sandbox refuses is closed.
    """

    def __init__(self, client: Client, sandbox: str, port: int) -> None:
        self._client = client
        self._route = f"/instances/{_segment(sandbox)}/tcp/{port}"
        self._listener = socket.create_server(("127.0.0.1", 0))
        self._open: set[socket.socket] = set()
        self.port: int = self._listener.getsockname()[1]
        self.address = f"127.0.0.1:{self.port}"
        threading.Thread(target=self._accept, daemon=True).start()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Forward({self.address!r})"

    def close(self) -> None:
        """Stop listening, and end the connections that are open."""
        # Only a shutdown wakes the thread that accepts.
        for open_socket in (self._listener, *self._open.copy()):
            with contextlib.suppress(OSError):
                open_socket.shutdown(socket.SHUT_RDWR)
        self._listener.close()

    def _accept(self):
        while True:
            try:
                local, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._relay, args=(local,), daemon=True).start()

    def _relay(self, local):
        self._open.add(local)
        try:
            # The sandbox may be gone, or its program not listening yet.
            with (
                local,
                contextlib.suppress(CapsidError, OSError),
                self._client.upgrade(self._route, TCP_PROTOCOL) as (remote, received),
            ):
                back = threading.Thread(
                    target=_copy, args=(received.read1, local), daemon=True
                )
                back.start()
                _copy(local.recv, remote)
                back.join()
        finally:
            self._open.discard(local)


def _copy(read, to):
    with contextlib.suppress(OSError):
        while data := read(PIECE_BYTES):
            to.sendall(data)
    # The other side sees the end, and may still answer.
    with contextlib.suppress(OSError):
        to.shutdown(socket.SHUT_WR)
