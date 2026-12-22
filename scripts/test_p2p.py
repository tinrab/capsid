#!/usr/bin/env python3
"""Exercise standalone libp2p applications, directly and through a relay behind a firewall."""

import base64
import errno
import json
import shutil
import signal
import socket
import subprocess
import sys

from acceptance_arguments import suite_parser
from acceptance_network import Namespace, command, links, reenter_namespace
from acceptance_suite import suite
from guest_channel import receive, send
from guest_images import digest
from p2p_operations import wait

ADDRESSES = {
    "a": "/ip4/10.89.1.2/tcp/19001",
    "b": "/ip4/10.89.2.2/tcp/19002",
    "c": "/ip4/10.89.1.2/tcp/19003",
    "d": "/ip4/10.89.2.2/tcp/19004",
    "relay": "/ip4/10.88.0.1/tcp/19000",
}
# `a` and `b` are in one application network, `c` and `d` in another; `a` and `c`
# run in the first namespace, `b` and `d` in the second.
PLACES = {"a": 0, "b": 1, "c": 0, "d": 1}
PROTOCOLS = ["echo-v1", "objects-v1"]
LOCAL_VERSION = 4
MESSAGE_BYTES = 8 * 1024 * 1024


def answer(stream):
    envelope = receive(stream, MESSAGE_BYTES)
    assert envelope["version"] == LOCAL_VERSION, envelope
    assert envelope["body"]["kind"] != "error", envelope
    return envelope["body"]


def subscribe(directory):
    stream = socket.socket(socket.AF_UNIX)
    stream.settimeout(15)
    stream.connect(str(directory / "peer.sock"))
    body = {"kind": "subscribe", "topic": "objects"}
    send(stream, {"version": LOCAL_VERSION, "body": body})
    assert answer(stream) == {"kind": "subscribed", "topic": "objects"}
    return stream


class Peers:
    def __init__(self, args, report):
        self.report = report
        self.root = report.root
        self.binary = self.root / "capsid"
        shutil.copy2(args.capsid, self.binary)
        self.processes = {}
        self.starts = 0
        self.namespaces = [self.namespace(index) for index in range(2)]
        report.defer(self.close)
        self.input = self.root / "input.bin"
        self.input.write_bytes(b"binary request\x00\xff\n" * 200)
        self.object = self.root / "object.bin"
        self.object.write_bytes(b"opaque application object\x00\xff" * 1024)
        self.ids = {name: self.json(name, "init")["peer"] for name in ADDRESSES}
        self.full = {
            name: f"{address}/p2p/{self.ids[name]}"
            for name, address in ADDRESSES.items()
        }
        self.configs = self.configure()

    def namespace(self, index):
        namespace = Namespace()
        self.report.defer(namespace.close)
        outer, subnet = f"peer{index}", f"10.89.{index + 1}"
        command("ip", "link", "add", outer, "type", "veth", "peer", "name", "uplink")
        command("ip", "link", "set", "uplink", "netns", namespace.process.pid)
        command("ip", "address", "add", f"{subnet}.1/30", "dev", outer)
        command("ip", "link", "set", outer, "up")
        namespace.run("ip", "link", "set", "lo", "up")
        namespace.run("ip", "address", "add", f"{subnet}.2/30", "dev", "uplink")
        namespace.run("ip", "link", "set", "uplink", "up")
        namespace.run("ip", "route", "add", "default", "via", f"{subnet}.1")
        return namespace

    def configure(self):
        def peer(name, *addresses):
            application = name != "relay"
            return {
                "id": self.ids[name],
                "addresses": addresses,
                "protocols": PROTOCOLS if application else [],
                "gossip": application,
            }

        def relayed(name):
            return {**peer(name), "protocols": [], "gossip": False}

        full = self.full
        peers = {
            "a": [peer("b", full["b"]), peer("c", full["c"])],
            "b": [peer("a")],
            "c": [peer("d", full["d"]), peer("a")],
            "d": [peer("c")],
            "relay": [relayed("a"), relayed("b")],
        }
        for name in ("a", "b"):
            peers[name].append(peer("relay", full["relay"]))
        return {
            name: {
                "network": "second-objects" if name in ("c", "d") else "local-objects",
                "listen": [address],
                "advertise": [address],
                "peers": peers[name],
                "protocols": PROTOCOLS if name != "relay" else [],
                "topics": ["objects"] if name != "relay" else [],
                "relays": [],
                "relay_server": {} if name == "relay" else None,
                "limits": {"operation_timeout_ms": 30_000},
            }
            for name, address in ADDRESSES.items()
        }

    def cli(self, name, *argv):
        return subprocess.run(
            [
                *(self.binary, "--json", "peer", *argv),
                *("--state-dir", self.root / name),
            ],
            capture_output=True,
            text=True,
            timeout=40,
            check=False,
        )

    def run(self, name, *argv):
        result = self.cli(name, *argv)
        assert result.returncode == 0, result.stderr
        return result.stdout

    def json(self, name, *argv):
        return json.loads(self.run(name, *argv))

    def inspect(self, name):
        process = self.processes.get(name)
        assert process is None or process.poll() is None, f"peer {name} exited"
        return self.json(name, "inspect")

    def start(self, name):
        config = self.root / f"{name}.json"
        config.write_text(json.dumps(self.configs[name]))
        argv = [self.binary, "peer", "run", "--state-dir", self.root / name]
        argv += ["--config", config]
        if name != "relay":
            argv = [*self.namespaces[PLACES[name]].prefix(), *argv]
            argv += ["--echo", "--validate-announcements"]
        if name in ("b", "d"):
            argv += ["--object", self.object]
        self.starts += 1
        with (self.report.directory / f"{name}-{self.starts}.log").open("wb") as log:
            self.processes[name] = subprocess.Popen(argv, stdout=log, stderr=log)
        wait(lambda: self.inspect(name), f"the local API of {name}")

    def stop(self, name):
        process = self.processes.pop(name)
        process.send_signal(signal.SIGINT)
        try:
            assert process.wait(timeout=12) == 0, f"{name}: {process.returncode}"
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise
        for socket_name in ("peer.sock", "control.sock"):
            assert not (self.root / name / socket_name).exists()

    def close(self):
        failures = []
        for name in list(self.processes):
            try:
                self.stop(name)
            except (AssertionError, subprocess.TimeoutExpired) as error:
                failures.append(str(error))
        assert not failures, failures

    def request(self, source, destination, protocol="echo-v1"):
        """The reply of `destination`, or None where the request is refused."""
        output = self.root / "reply.bin"
        output.unlink(missing_ok=True)
        result = self.cli(
            *(source, "request", self.ids[destination], protocol),
            *("--input", self.input, "--output", output),
        )
        if result.returncode == 0:
            return output.read_bytes()
        assert not output.exists(), result.stderr
        return None

    def connected(self, source, destination, relayed):
        return any(
            connection["peer"] == self.ids[destination]
            and connection["network_verified"]
            and connection["relayed"] == relayed
            for connection in self.inspect(source)["status"]["connections"]
        )

    def exchange(self, source, destination, relayed=False):
        """A request, an announcement, and an object go between two peers."""
        wait(
            lambda: self.connected(source, destination, relayed),
            f"the connection from {source} to {destination}",
        )
        assert self.request(source, destination) == self.input.read_bytes()
        name = digest(self.object)
        with (
            subscribe(self.root / source) as subscriber,
            subscribe(self.root / destination),
        ):
            wait(
                lambda: (
                    self.cli(destination, "announce", "objects", name).returncode == 0
                ),
                "an accepted announcement",
            )
            message = answer(subscriber)
            assert message["source"] == self.ids[destination]
            assert base64.b64decode(message["data"]).decode() == name
        fetched = self.root / "fetched.bin"
        fetched.unlink(missing_ok=True)
        self.run(source, "fetch", self.ids[destination], name, "--output", fetched)
        assert digest(fetched) == name


def lost_peer(peers):
    """A raw stream fails when the peer at its other end dies."""
    stream = subprocess.Popen(
        [
            *(peers.binary, "peer", "stream", "--state-dir", peers.root / "a"),
            *(peers.ids["b"], "echo-v1"),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        # A frame that says 1024 bytes and has 100.
        stream.stdin.write((1024).to_bytes(4) + b"x" * 100)
        stream.stdin.flush()
        wait(lambda: peers.inspect("b")["active_streams"] > 0, "the open stream")
        lost = peers.processes.pop("b")
        lost.kill()
        lost.wait(timeout=5)
        _, error = stream.communicate(timeout=10)
        assert stream.returncode != 0, error
        wait(lambda: peers.inspect("a")["active_streams"] == 0, "the stream's end")
    finally:
        if stream.poll() is None:
            stream.kill()
            stream.communicate(timeout=5)
    peers.report.check("a stream fails when its peer dies")


def direct(peers):
    for name in ("relay", "b", "a", "d", "c"):
        peers.start(name)
    peers.exchange("a", "b")
    peers.exchange("c", "d")
    peers.report.check("peers of one network exchange requests, messages, and objects")
    assert peers.request("a", "c") is None
    assert peers.request("a", "b", "capsid-control-v1") is None
    peers.report.check("a peer refuses other networks and Capsid's own protocols")
    lost_peer(peers)
    for name in ("a", "c", "d"):
        peers.stop(name)


def through_relay(peers):
    """The same between peers whose own connections a firewall drops."""
    command(
        *("nft", "-f", "-"),
        input="""table inet capsid_p2p {
            counter direct_denied { }
            chain forward {
                type filter hook forward priority filter; policy drop;
                counter name direct_denied drop;
            }
        }""",
    )
    probe = peers.namespaces[0].run(
        *(sys.executable, "-c"),
        "import socket; s = socket.socket(); s.settimeout(0.5);"
        " print(s.connect_ex(('10.89.2.2', 19002)))",
    )
    assert int(probe) in (errno.EAGAIN, errno.ETIMEDOUT), probe
    relay = peers.full["relay"]
    peers.configs["a"]["peers"][0]["addresses"] = [
        f"{relay}/p2p-circuit/p2p/{peers.ids['b']}"
    ]
    for name in ("b", "a"):
        peers.configs[name]["relays"] = [relay]
        peers.start(name)
    peers.exchange("a", "b", relayed=True)
    listed = command(
        "nft", "-j", "list", "counter", "inet", "capsid_p2p", "direct_denied"
    )
    counters = [
        row["counter"] for row in json.loads(listed)["nftables"] if "counter" in row
    ]
    assert counters[0]["packets"] > 0, counters
    peers.report.check("peers that can't reach each other exchange the same by a relay")

    def reserved(name):
        return peers.ids["relay"] in peers.inspect(name)["status"]["reservations"]

    peers.stop("relay")
    wait(lambda: not reserved("a"), "the loss of the relay")
    peers.start("relay")
    wait(lambda: reserved("b"), "a new reservation at the relay", 65)
    peers.exchange("a", "b", relayed=True)
    peers.report.check("peers come back to a relay that restarted")


def main():
    args = suite_parser(__doc__, "capsid").parse_args()
    reenter_namespace()
    with suite(args, requires=None) as report:
        assert links().keys() == {"lo"}
        command("ip", "link", "set", "lo", "up")
        command("ip", "address", "add", "10.88.0.1/32", "dev", "lo")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        peers = Peers(args, report)
        direct(peers)
        through_relay(peers)
        peers.run("a", "revoke", peers.ids["b"])
        assert peers.request("a", "b") is None
        report.check("a revoked peer gets no answer")
        report.succeed()


if __name__ == "__main__":
    main()
