"""Loopback listeners and bounded HTTP probes for acceptance drivers."""

import http.client
import itertools
import os
import socket
import urllib.parse

# Below the ports that the kernel gives to outgoing connections. Each process
# starts elsewhere, so suites that run at once don't take each other's.
PORTS = range(21_000, 32_000)

_tried = itertools.count(os.getpid() * 97)


def unused_port():
    for index in _tried:
        port = PORTS[index % len(PORTS)]
        with socket.socket() as stream:
            try:
                stream.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port


def free_endpoint(address="127.0.0.1"):
    """An endpoint at a loopback address with a port that is free now."""
    return f"{address}:{unused_port()}"


def listening(endpoint):
    """Whether something accepts connections at `endpoint`, as `ADDRESS:PORT`."""
    host, port = endpoint.rsplit(":", 1)
    with socket.socket() as probe:
        probe.settimeout(2)
        return probe.connect_ex((host, int(port))) == 0


def close_all(streams):
    """Close streams in the order given, and forget them."""
    while streams:
        streams.pop(0).close()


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


def follow(link):
    """Follows a `capsid open` link to an edge on this host without its redirect,
    and returns the status, the location, and the cookie to send back."""
    url = urllib.parse.urlsplit(link)
    client = http.client.HTTPConnection("127.0.0.1", url.port, timeout=30)
    try:
        client.request("GET", f"{url.path}?{url.query}", headers={"Host": url.netloc})
        response = client.getresponse()
        response.read()
        cookie = response.headers.get("Set-Cookie", "").split(";")[0]
        return response.status, response.headers.get("Location"), cookie
    finally:
        client.close()
