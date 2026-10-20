"""Loopback listeners and bounded HTTP probes for acceptance drivers."""

import http.client
import socket


def unused_port():
    with socket.socket() as stream:
        stream.bind(("127.0.0.1", 0))
        return stream.getsockname()[1]


def available(port):
    with socket.socket() as stream:
        stream.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        stream.bind(("127.0.0.1", port))


def fetch(port, path="/", address="127.0.0.1"):
    client = http.client.HTTPConnection(address, port, timeout=3)
    try:
        client.request("GET", path)
        response = client.getresponse()
        data = response.read()
        assert response.status == 200, (response.status, data)
        return data
    finally:
        client.close()


def fetch_ready(port, path="/data"):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=0.5)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.read() if response.status == 200 else None
    except (OSError, http.client.HTTPException):
        return None
    finally:
        connection.close()
