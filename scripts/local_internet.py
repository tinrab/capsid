"""Websites on a public address that only the suite's own namespace can reach.

Guests with public egress may not reach private addresses, so a second network
namespace plays the internet, with a name server and the sites.
"""

import http.server
import socket
import struct
import subprocess
import sys
import threading
import time

from acceptance_network import Namespace, command, ready
from acceptance_process import stop

DNS = "93.184.216.53"
WEB = "93.184.216.34"
PAGES = 6
# Slow enough that a swarm is still at work when the suite takes a worker away.
DELAY_SECONDS = 1


def site(number):
    return f"http://site{number}.capsid.test/"


def title(number, page):
    return f"Site {number}, page {page}" if page else f"Site {number}"


class LocalInternet:
    def __init__(self, log):
        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        self.world = Namespace()
        self.server = None
        try:
            self._connect()
            with open(log, "wb") as errors:
                self.server = self.world.start(
                    sys.executable, __file__, stdout=subprocess.PIPE, stderr=errors
                )
            ready(self.server)
        except BaseException:
            self.close()
            raise

    def _connect(self):
        command(
            "ip", "link", "add", "world0", "type", "veth", "peer", "name", "internet0"
        )
        command("ip", "link", "set", "internet0", "netns", self.world.process.pid)
        command("ip", "addr", "add", "192.0.2.254/30", "dev", "world0")
        command("ip", "link", "set", "world0", "up")
        command("ip", "route", "add", "default", "via", "192.0.2.253")
        self.world.run("ip", "link", "set", "lo", "up")
        self.world.run("ip", "addr", "add", "192.0.2.253/30", "dev", "internet0")
        self.world.run("ip", "link", "set", "internet0", "up")
        self.world.run("ip", "route", "add", "default", "via", "192.0.2.254")
        for address in (DNS, WEB):
            self.world.run("ip", "addr", "add", f"{address}/32", "dev", "lo")

    def close(self):
        if self.server is not None:
            stop(self.server)
            self.server.stdout.close()
        self.world.close()


class Site(http.server.BaseHTTPRequestHandler):
    """A front page that links to the others; scripts write the titles."""

    def do_GET(self):
        number = self.headers.get("Host", "").removeprefix("site").split(".")[0]
        page = self.path.removeprefix("/")
        if not number.isdigit() or page and not page.isdigit():
            self.send_error(404)
            return
        time.sleep(DELAY_SECONDS)
        links = (
            ""
            if page
            else "".join(
                f'<a href="/{index}">{index}</a>' for index in range(1, PAGES + 1)
            )
        )
        text = title(int(number), int(page or 0))
        body = (
            f"<!doctype html><title>loading</title><body>{links}"
            f'<script>document.title = "{text}"</script></body>'
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def answer(query):
    """The sites' address for every A query of a name in `capsid.test`."""
    end = query.index(b"\0", 12) + 5
    question = query[12:end]
    known = question[:-5].lower().endswith(b"\x06capsid\x04test")
    found = known and question[-4:] == b"\x00\x01\x00\x01"
    header = query[:2] + struct.pack("!5H", 0x8180, 1, int(found), 0, 0)
    record = struct.pack("!HHHIH", 0xC00C, 1, 1, 60, 4) + socket.inet_aton(WEB)
    return header + question + (record if found else b"")


def serve():
    # The server looks up the name of a given address, which nobody here answers.
    web = http.server.ThreadingHTTPServer(("0.0.0.0", 80), Site)
    threading.Thread(target=web.serve_forever, daemon=True).start()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as names:
        names.bind((DNS, 53))
        print("READY", flush=True)
        while True:
            query, peer = names.recvfrom(512)
            try:
                names.sendto(answer(query), peer)
            except (IndexError, ValueError) as error:
                print(f"bad query: {error}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    serve()
