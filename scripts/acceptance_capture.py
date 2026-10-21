"""Bounded IPv4 TCP packet capture without privilege changes inside user namespaces."""

import socket
import struct
import threading
import time


class TcpCapture:
    def __init__(self, interface, addresses, port, path):
        self.addresses = {socket.inet_aton(address) for address in addresses}
        self.port, self.path = port, path
        self.packets, self.peers, self.error = 0, set(), None
        self.stopping = threading.Event()
        self.socket = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
        self.socket.bind((interface, 0))
        self.socket.settimeout(0.1)
        self.file = path.open("xb")
        self.file.write(struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1))
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        try:
            while not self.stopping.is_set():
                try:
                    packet = self.socket.recv(65535)
                except TimeoutError:
                    continue
                if len(packet) < 54 or packet[12:14] != b"\x08\x00" or packet[23] != 6:
                    continue
                source, destination = packet[26:30], packet[30:34]
                if {source, destination} != self.addresses:
                    continue
                offset = 14 + (packet[14] & 15) * 4
                if len(packet) < offset + 20:
                    continue
                ports = struct.unpack("!HH", packet[offset : offset + 4])
                if self.port not in ports:
                    continue
                now = time.time_ns()
                self.file.write(
                    struct.pack(
                        "<IIII",
                        now // 1_000_000_000,
                        now % 1_000_000_000 // 1000,
                        len(packet),
                        len(packet),
                    )
                )
                self.file.write(packet)
                self.file.flush()
                if self.file.tell() > 4 * 1024 * 1024:
                    raise RuntimeError("acceptance TCP capture exceeded 4 MiB")
                self.packets += 1
                self.peers.add(
                    (socket.inet_ntoa(source), socket.inet_ntoa(destination))
                )
        except Exception as error:  # noqa: BLE001 - propagate thread failures in close
            self.error = error

    def close(self):
        self.stopping.set()
        self.thread.join(timeout=2)
        self.socket.close()
        self.file.close()
        if self.thread.is_alive() or self.error:
            raise RuntimeError(self.error or "TCP capture did not stop")
        return {
            "packets": self.packets,
            "peers": sorted(self.peers),
            "bytes": self.path.stat().st_size,
        }
