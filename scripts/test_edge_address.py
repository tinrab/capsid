#!/usr/bin/env python3
"""Share one address between two edges, each in a network namespace that stands
for its host: by BGP with a router that spreads connections over both, or with
`--floating` by VRRP on a common network."""

import argparse
import collections
import concurrent.futures
import contextlib
import json
import os
import shlex
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_network import Namespace, command, namespaced, stop
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster
from host_prerequisites import jailed
from service_programs import SERVER

PORT = 80
HOST = "web.localhost"
ADDRESS = "203.0.113.10"
FLOATING = "10.9.0.100"
PROVIDER = "169.254.169.254"
PASSWORD = "s3cret#;{}"
# What a router waits for an edge that fell silent, and the helper for a daemon.
HOLD_SECONDS = 9
SILENCE_SECONDS = 5

# Answers an upgrade, and then says what it hears.
ECHO = r"""#!/bin/sh
while read -r line && [ "$line" != "$(printf '\r')" ]; do :; done
printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n'
exec /bin/busybox cat
"""
# Sends a line every tenth of a second for forty seconds.
DOWNLOAD = """#!/bin/sh
echo Content-Type: text/plain
echo
for i in $(/bin/busybox seq 400); do echo "line $i"; /bin/busybox usleep 100000; done
"""
# Says how much it was sent.
UPLOAD = """#!/bin/sh
echo Content-Type: text/plain
echo
/bin/busybox wc -c
"""
# Tells one replica, and one start of it, from another.
WHICH = """#!/bin/sh
echo Content-Type: text/plain
echo
/bin/busybox cat /proc/sys/kernel/random/boot_id
"""


def program():
    files = {
        "cgi-bin/download": DOWNLOAD,
        "cgi-bin/upload": UPLOAD,
        "cgi-bin/which": WHICH,
        "echo": ECHO,
    }
    lines = ["mkdir -p /tmp/www/cgi-bin"]
    for name, text in files.items():
        lines += [
            f"printf %s {shlex.quote(text)} > /tmp/www/{name}",
            f"/bin/busybox chmod +x /tmp/www/{name}",
        ]
    return (
        "; ".join(lines) + "; /bin/busybox nc -lk -p 8081 -e /tmp/www/echo & " + SERVER
    )


def link(one, name, two, other):
    """Connects two namespaces, or the suite's own for None."""

    def place(namespace):
        return ["netns", namespace.process.pid] if namespace else []

    command(
        *("ip", "link", "add", name, *place(one), "type", "veth"),
        *("peer", "name", other, *place(two)),
    )
    for namespace, interface in ((one, name), (two, other)):
        within(namespace, "ip", "link", "set", interface, "up")


def within(namespace, *args, **kwargs):
    return namespace.run(*args, **kwargs) if namespace else command(*args, **kwargs)


def assign(namespace, interface, *addresses):
    for address in addresses:
        extra = ["nodad"] if ":" in address else []
        within(namespace, "ip", "addr", "add", address, "dev", interface, *extra)


def peers_of(port):
    """The command that lists connections of a host to a client's port."""
    return ["ss", "-Htn", "state", "established", "dport", "=", f":{port}"]


class Client:
    """A host of its own, whose sockets the suite uses from outside."""

    def __init__(self, namespace):
        self.namespace = namespace
        descriptor = os.open(namespace.path, os.O_RDONLY | os.O_CLOEXEC)
        # Entering a namespace moves one thread, and a socket stays in the
        # namespace of the thread that made it.
        self.threads = concurrent.futures.ThreadPoolExecutor(
            8, initializer=os.setns, initargs=(descriptor, os.CLONE_NEWNET)
        )

    def connect(self, address, port=PORT, timeout=5):
        return self.threads.submit(
            socket.create_connection, (address, port), timeout
        ).result()

    def request(self, address, path="/data", host=HOST, timeout=5):
        """One request on a connection of its own: the status and the body."""
        with self.connect(address, timeout=timeout) as stream:
            send(stream, path, "connection: close\r\n", host=host)
            head, body = split(read_all(stream))
            return int(head.split()[1]), body

    def reaches(self, address, port=PORT, timeout=1):
        try:
            self.connect(address, port, timeout).close()
            return True
        except OSError:
            return False


def checksum(data):
    total = sum(struct.unpack(f"!{len(data) // 2}H", data))
    while total >> 16:
        total = (total & 0xFFFF) + (total >> 16)
    return ~total & 0xFFFF


def stray_answer(source, address):
    """What answers a packet of a connection that nobody has: its TCP flags."""
    with socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_TCP) as raw:
        raw.settimeout(5)
        ports = (45678, PORT)

        def segment(check):
            return struct.pack("!HHIIBBHHH", *ports, 7, 7, 0x50, 0x10, 1024, check, 0)

        ends = socket.inet_aton(source) + socket.inet_aton(address)
        pseudo = ends + struct.pack("!BBH", 0, socket.IPPROTO_TCP, 20)
        raw.sendto(segment(checksum(pseudo + segment(0))), (address, 0))
        while True:
            packet = raw.recv(4096)
            answer = packet[(packet[0] & 15) * 4 :]
            if struct.unpack("!HH", answer[:4]) == ports[::-1]:
                return answer[13]


def send(stream, path="/data", headers="", method="GET", host=HOST):
    stream.sendall(
        f"{method} {path} HTTP/1.1\r\nhost: {host}\r\n{headers}\r\n".encode()
    )


def read_all(stream):
    data = b""
    while chunk := stream.recv(65536):
        data += chunk
    return data


def split(answer):
    head, _, body = answer.partition(b"\r\n\r\n")
    return head.decode(), body.decode()


def keep_alive(stream):
    """One request on a connection that stays open, or None once it is gone."""
    try:
        send(stream)
        data = b""
        while b"\r\n\r\n" not in data or not data.endswith(b"shared\n"):
            chunk = stream.recv(65536)
            if not chunk:
                return None
            data += chunk
        return split(data)[0]
    except OSError:
        return None


class Requests(threading.Thread):
    """Asks for the address again and again, as clients that come and go."""

    def __init__(self, client, address):
        super().__init__(daemon=True)
        self.client, self.address = client, address
        self.failures, self.answers = [], 0
        self.done = threading.Event()

    def run(self):
        while not self.done.is_set():
            started = time.monotonic()
            try:
                assert self.client.request(self.address, timeout=1)[0] == 200
                self.answers += 1
            except (OSError, IndexError, AssertionError):
                self.failures.append(started)
            time.sleep(0.05)

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.join(timeout=10)

    def outage(self, since):
        """How long after `since` the last request failed."""
        late = [at - since for at in self.failures if at >= since - 1]
        return max(late, default=0.0)


class Lab:
    """A controller without a worker, and two workers that are edges."""

    def __init__(self, args, report):
        self.report = report
        self.namespaces = []
        report.defer(self.close_namespaces)
        state = report.root / "c"
        state.mkdir(mode=0o700)
        seal = report.root / "seal.key"
        subprocess.run([args.capsid, "keyring", "keygen", "--output", seal], check=True)
        self.session = CliSession(
            args.capsid,
            state,
            report.directory,
            args.assets,
            worker=False,
            daemon_args=["--seal-file", seal],
        )
        self.cluster = Cluster(report, self.session, 2, cpus=None)
        self.edges = [self.namespace(), self.namespace()]
        self.labels = [["site=here", "host=a"], ["site=here", "host=b"]]
        self.ingress_port = unused_port()
        command("ip", "link", "set", "lo", "up")
        for index, edge in enumerate(self.edges):
            link(None, f"control{index}", edge, "control")
            assign(None, f"control{index}", f"10.44.{index + 1}.1/30")
            assign(edge, "control", f"10.44.{index + 1}.2/30")
            edge.run(
                "ip", "route", "add", "10.44.0.0/16", "via", f"10.44.{index + 1}.1"
            )
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")

    def namespace(self):
        namespace = Namespace()
        self.namespaces.append(namespace)
        namespace.run("ip", "link", "set", "lo", "up")
        return namespace

    def close_namespaces(self):
        for namespace in reversed(self.namespaces):
            namespace.close()

    def start(self):
        session = self.session
        session.start()
        session.initialize_cluster(f"10.44.1.1:{unused_port()}")
        for index in range(2):
            self.cluster.join(index, timeout=90)
            self.start_edge(index)
            session.command("node", "allow-edge", self.node(index))
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        self.deploy("web", "host")
        for name, port, host in (("web", 8080, HOST), ("echo", 8081, "echo.localhost")):
            self.route(name, "web", port, host)

    def route(self, name, service, port, host):
        self.session.command(
            *("route", "put", name, "--service", service, "--port", port),
            *("--host", host, "--access", "public"),
        )

    def deploy(self, name, spread):
        """Two replicas, each on a worker of its own."""
        path = self.report.root / f"{name}.toml"
        path.write_text(
            f"""name = "{name}"
kind = "service"
image = "base"
replicas = 2
user = "0:0"
egress = "none"
restart = "unless_stopped"
entrypoint = "/bin/sh"
argv = ["-c", {json.dumps(program())}]
exposed_ports = [8080, 8081]
[placement]
spread = "{spread}"
[environment]
VALUE = "shared"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
[readiness]
kind = "tcp"
port = 8080
# A drain moves the replicas too, and their open connections take longer.
[update]
drain_timeout_ms = 300000
"""
        )
        self.session.command("deploy", path, timeout=150)

    def start_edge(self, index, **options):
        return self.cluster.start(
            index,
            self.labels[index],
            ingress=f"10.44.{index + 1}.2:{self.ingress_port}",
            namespace=self.edges[index].path,
            arguments=["--edge", f"0.0.0.0:{PORT}", "--edge-shared"],
            timeout=90,
            **options,
        )

    def node(self, index):
        return self.cluster.workers[index].node

    def daemon(self, index):
        return self.cluster.workers[index].daemon

    def put(self, name, text, *arguments):
        path = self.report.root / f"{name}.toml"
        path.write_text(text)
        self.session.command("cluster", "address", "put", name, path, *arguments)

    def edges_of(self, name="web"):
        return self.session.json("cluster", "address", "inspect", name)["edges"]

    def state(self, index, name="web"):
        return self.edges_of(name).get(self.node(index), {}).get("state")

    def until(self, condition, timeout=60, **options):
        return self.session.wait(condition, timeout, 0.1, **options)

    def until_state(self, index, *states, name="web", timeout=60):
        self.until(
            lambda: self.state(index, name) in states,
            timeout,
            description=f"edge {index} to be {' or '.join(states)}",
        )

    def processes(self, index, name=None):
        """The processes in an edge's namespace, all or those of one program."""
        wanted = os.stat(self.edges[index].path).st_ino
        found = []
        for path in Path("/proc").glob("[0-9]*"):
            with contextlib.suppress(OSError):
                if os.stat(path / "ns/net").st_ino != wanted:
                    continue
                words = (path / "cmdline").read_bytes().split(b"\0")
                program = os.path.basename(words[0].decode())
                if b"edge-address" in words:
                    program = "helper"
                if name is None or program == name:
                    found.append(int(path.name))
        return found

    def edge_of(self, stream):
        """The edge whose host has the other end of a client's connection."""
        port = str(stream.getsockname()[1])
        for index, edge in enumerate(self.edges):
            if edge.run(*peers_of(port)).strip():
                return index
        return None

    def traces(self, index, address):
        """What is left on an edge's host of a shared address."""
        edge = self.edges[index]
        rules = edge.run("nft", "list", "tables")
        ignoring = edge.run("sysctl", "-a", "--pattern", r"conf\..*\.arp_ignore")
        return {
            "address": address in edge.run("ip", "addr"),
            "rules": "capsid_edge_address" in rules,
            "settings": " = 1" in ignoring,
            "daemons": bool(self.processes(index, "bird"))
            or bool(self.processes(index, "keepalived")),
        }


def signal_all(pids, number=signal.SIGKILL):
    for pid in pids:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, number)


def crash(child):
    child.kill()
    child.wait(timeout=10)


def open_streams(lab, client, address, count):
    """Connections that stay open, with the edge that each one reached."""
    streams = [client.connect(address) for _ in range(count)]
    for stream in streams:
        assert keep_alive(stream), "a new connection got no answer"
    return [(stream, lab.edge_of(stream)) for stream in streams]


def fails(lab, client, address, name, harm, moved, limit):
    """Harms edge 0 while clients ask for the address, and returns once
    `moved` says that they all reach the other edge."""
    report = lab.report
    with Requests(client, address) as requests:
        lab.until(lambda: requests.answers > 5, 10, daemon=False)
        started = time.monotonic()
        harm()
        moved()
        gone = time.monotonic() - started
        answered = requests.answers
        lab.until(lambda: requests.answers > answered + 5, 20, daemon=False)
    report.setdefault("outages", {})[name] = {
        "moved": round(gone, 2),
        "last_failure": round(requests.outage(started), 2),
        "failed": len(requests.failures),
        "answered": requests.answers,
    }
    report.save()
    report.check(f"{name} loses the address within {limit} s", gone <= limit)


def drain(lab, client, address, name, leaver, source):
    """Drains one edge while clients hold connections of every kind to it."""
    report, session = lab.report, lab.session
    other = 1 - leaver

    def connect():
        for _ in range(60):
            stream = client.connect(address, timeout=60)
            if lab.edge_of(stream) == leaver:
                return stream
            stream.close()
        raise AssertionError(f"no connection reaches edge {leaver}")

    flags = client.threads.submit(stray_answer, source, address).result()
    report.check(
        f"{name}: a packet that no edge knows is answered with a reset", flags & 4
    )

    idle = connect()
    assert keep_alive(idle)
    download = connect()
    send(download, "/cgi-bin/download", "connection: close\r\n")
    upload = connect()
    size = 400 * 1024
    send(upload, "/cgi-bin/upload", f"content-length: {size}\r\n", method="POST")
    upload.sendall(b"x" * 1024)
    echo = connect()
    echo.sendall(
        b"GET / HTTP/1.1\r\nhost: echo.localhost\r\n"
        b"connection: upgrade\r\nupgrade: echo\r\n\r\n"
    )
    assert b" 101 " in echo.recv(4096)
    # HTTP/2 connections with a request in flight, of which some land there.
    fetches = [
        client.namespace.start(
            *("curl", "-sS", "--http2-prior-knowledge", "-H", f"host: {HOST}"),
            f"http://{address}/cgi-bin/download",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(8)
    ]

    def carried():
        """How many of the fetches the edge that leaves has."""
        listed = client.namespace.run("ss", "-Htnp", "state", "established")
        ports = [
            line.split()[2].rsplit(":", 1)[1]
            for line in listed.splitlines()
            if '"curl"' in line
        ]
        edge = lab.edges[leaver]
        return len(ports) == len(fetches) and sum(
            bool(edge.run(*peers_of(port)).strip()) for port in ports
        )

    report[f"{name}_http2_connections"] = lab.until(
        carried, 20, description="an HTTP/2 request at the edge that leaves"
    )

    session.command(
        *("cluster", "drain", lab.node(leaver), "--timeout", "10m", "--detach")
    )
    lab.until_state(leaver, "left", name=name, timeout=30)
    lab.until_state(other, "announced", name=name)
    status = session.json("cluster", "drain-status", lab.node(leaver))
    report[f"{name}_drain"] = status
    waiting = [entry for entry in status["blockers"] if entry["kind"] == "edge"]
    report.check(
        f"{name}: an edge leaves, and the drain waits for its connections",
        status["phase"] != "drained"
        and len(waiting) == 1
        and waiting[0]["connections"] >= 3
        and not waiting[0]["alone"],
    )
    report.check(
        f"{name}: new connections reach the other edge",
        {edge for _, edge in open_streams(lab, client, address, 10)} == {other},
    )
    report.check(f"{name}: an idle connection is closed", idle.recv(4096) == b"")
    for _ in range(size // 1024 - 1):
        upload.sendall(b"x" * 1024)
    uploaded, downloaded = split(read_all(upload)), split(read_all(download))
    for step in (b"still", b"here"):
        echo.sendall(step)
        assert echo.recv(4096) == step
    fetched = [fetch.communicate(timeout=90) for fetch in fetches]
    report[f"{name}_transfers"] = {
        "upload": uploaded,
        "download": [downloaded[0], downloaded[1][-100:]],
        "http2": [[body[-100:], errors] for body, errors in fetched],
    }
    report.check(
        f"{name}: an upload goes on, and its connection ends with the answer",
        f"\n{size}\n" in uploaded[1],
    )
    report.check(
        f"{name}: a download goes on where it was",
        "line 400\n" in downloaded[1],
    )
    report.check(
        f"{name}: HTTP/2 requests go on where they were",
        all("line 400\n" in body for body, _ in fetched),
    )
    passed = lab.edges_of(name)[lab.node(other)].get("passed_packets", 0)
    report[f"{name}_passed_packets"] = passed
    report.check(f"{name}: the other edge passed their packets on", passed > 0)

    def waits():
        status = session.json("cluster", "drain-status", lab.node(leaver))
        return any(entry["kind"] == "edge" for entry in status["blockers"])

    assert waits(), "the drain forgot the WebSocket"
    echo.close()
    lab.until(
        lambda: not waits(), 30, description="the drain to stop waiting for the edge"
    )
    report.check(f"{name}: the drain goes on once the last connection ends")

    held = open_streams(lab, client, address, 20)
    session.command("cluster", "resume", lab.node(leaver))
    lab.until_state(leaver, "announced", "standby", name=name, timeout=30)
    report.check(
        f"{name}: an edge that comes back breaks no connection",
        all(keep_alive(stream) for stream, _ in held),
    )


def strangers(lab, client, address):
    """Edges that lose their common link can't pass connections on."""
    session = lab.session
    for edge in lab.edges:
        edge.run("ip", "link", "set", "private", "down")
    lab.until(
        lambda: not any(edge.get("neighbors") for edge in lab.edges_of().values()),
        30,
        description="the edges to lose their common link",
    )
    said = session.command("cluster", "address", "inspect", "web")
    held = open_streams(lab, client, address, 20)
    session.command(*("cluster", "drain", lab.node(0), "--timeout", "10m", "--detach"))
    lab.until_state(0, "left", timeout=30)
    lab.report.check(
        "without a common link, a drain resets what moves, as inspect says",
        f"{lab.node(0)}: a drain resets the connections" in said
        and all((keep_alive(stream) is None) == (edge == 0) for stream, edge in held),
    )
    session.command("cluster", "resume", lab.node(0))
    for edge in lab.edges:
        edge.run("ip", "link", "set", "private", "up")


def alone(lab, name, client, address):
    """Edge 0 is the only one that has the address."""
    session = lab.session
    session.command(*("cluster", "drain", lab.node(0), "--timeout", "10m", "--detach"))

    def blocked():
        status = session.json("cluster", "drain-status", lab.node(0))
        return status["phase"] == "blocked" and any(
            entry["kind"] == "edge" and entry["alone"] for entry in status["blockers"]
        )

    lab.until(blocked, 30, description="the drain to ask for the operator")
    lab.report.check(
        f"{name}: a drain leaves the address to the only edge that has it",
        lab.state(0, name) == "announced"
        # Its replicas have moved to the edge that is gone.
        and client.request(address, host="nothing.localhost")[0] == 404,
    )
    session.command("cluster", "resume", lab.node(0))


def routed(lab):
    """The address shared by BGP, as at a provider."""
    report, session = lab.report, lab.session
    router, outside = lab.namespace(), lab.namespace()
    for index, edge in enumerate(lab.edges):
        link(router, f"edge{index}", edge, "uplink")
        assign(router, f"edge{index}", f"10.0.{index}.1/24")
        assign(edge, "uplink", f"10.0.{index}.2/24")
        edge.run("ip", "route", "add", "default", "via", f"10.0.{index}.1")
    link(router, "outside", outside, "uplink")
    assign(router, "outside", "10.0.9.1/24")
    assign(outside, "uplink", "10.0.9.2/24")
    outside.run("ip", "route", "add", "default", "via", "10.0.9.1")
    # A private network between the edges, which a provider has as a VLAN.
    link(lab.edges[0], "private", lab.edges[1], "private")
    for index, edge in enumerate(lab.edges):
        assign(edge, "private", f"10.8.0.{index + 1}/24")
        # As many distributions set it.
        edge.run("sysctl", "-qw", "net.ipv4.conf.private.rp_filter=1")
    assign(router, "lo", f"{PROVIDER}/32")
    router.run("sysctl", "-qw", "net.ipv4.ip_forward=1")
    router.run("sysctl", "-qw", "net.ipv4.fib_multipath_hash_policy=1")

    # Each edge may peer as at Latitude.sh, with its gateway and one AS on both
    # sides, and as at Vultr, two hops away with a password. Each session has a
    # socket of its own, since the password of one would shut out the other.
    sessions = "".join(
        f"""protocol bgp near{index} {{
  local 10.0.{index}.1 as 65512; neighbor 10.0.{index}.2 as 65512;
  strict bind; passive; hold time 240; error wait time 1, 5;
  ipv4 {{ import all; export none; }};
}}
protocol bgp far{index} {{
  local {PROVIDER} as 64515; neighbor 10.0.{index}.2 as 65001; multihop 2;
  password "{PASSWORD}";
  strict bind; passive; hold time 240; error wait time 1, 5;
  ipv4 {{ import all; export none; }};
}}
"""
        for index in range(2)
    )
    config, control = report.root / "router.conf", report.root / "router.ctl"
    config.write_text(
        f"""router id 10.0.9.1;
protocol device {{ scan time 1; }}
protocol direct {{ ipv4; }}
protocol kernel {{
  merge paths yes; ipv4 {{ import none; export where source = RTS_BGP; }};
}}
{sessions}"""
    )
    bird = router.start(
        *("bird", "-f", "-c", config, "-s", control),
        stdout=subprocess.DEVNULL,
        stderr=(report.directory / "router.log").open("w"),
    )
    report.defer(stop, bird)

    def routes():
        return command("birdc", "-s", control, "show", "route", "all")

    def hops():
        route = router.run("ip", "route", "show", "match", ADDRESS)
        return [index for index in range(2) if f"10.0.{index}.2" in route]

    def until_hops(*expected, timeout=40):
        lab.until(
            lambda: hops() == list(expected),
            timeout,
            description=f"the router to send clients to {expected}",
            daemon=False,
        )

    lab.start()
    client = Client(outside)
    lab.put(
        "web",
        f"""address = "{ADDRESS}"
edges = {{ site = "here" }}
[bgp]
asn = 65512
peers = [{{ address = "gateway", asn = 65512 }}]
""",
    )
    until_hops(0, 1)
    for index in range(2):
        lab.until_state(index, "announced")
    reached = collections.Counter(
        edge for _, edge in open_streams(lab, client, ADDRESS, 40)
    )
    report["spread"] = dict(reached)
    report.check("both edges answer at one address", set(reached) == {0, 1})

    servers = [
        edge.start(
            *(sys.executable, "-m", "http.server", "2222"),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for edge in lab.edges
    ]
    lab.until(lambda: client.reaches("10.0.0.2", 2222))
    report.check(
        "only the edge's port is open at the address",
        not client.reaches(ADDRESS, 2222)
        and " 0% packet loss" in outside.run("ping", "-c1", "-W2", ADDRESS),
    )
    for server in servers:
        stop(server)

    def edge_fails(name, harm, limit):
        fails(lab, client, ADDRESS, name, harm, lambda: until_hops(1), limit)

    def clean(index):
        return not any(lab.traces(index, ADDRESS).values())

    edge_fails("a killed daemon", lambda: crash(lab.daemon(0)), 3)
    lab.until(
        lambda: clean(0), 20, description="the host to lose every trace of the address"
    )
    report.check("a killed daemon leaves nothing on its host")
    lab.start_edge(0)
    until_hops(0, 1)
    edge_fails("a killed helper", lambda: signal_all(lab.processes(0, "helper")), 3)
    until_hops(0, 1)
    edge_fails("a killed BIRD", lambda: signal_all(lab.processes(0, "bird")), 3)
    until_hops(0, 1)
    frozen = lab.processes(0)
    edge_fails(
        "a frozen host",
        lambda: signal_all(frozen, signal.SIGSTOP),
        HOLD_SECONDS + 2,
    )
    signal_all(frozen, signal.SIGCONT)
    until_hops(0, 1)
    daemon = lab.daemon(0)
    edge_fails(
        "a daemon that hangs",
        lambda: daemon.send_signal(signal.SIGSTOP),
        SILENCE_SECONDS + 3,
    )
    daemon.send_signal(signal.SIGCONT)
    until_hops(0, 1)

    # Nothing here needs a controller.
    session.stop_daemon()
    crash(lab.daemon(0))
    until_hops(1)
    lab.start_edge(0, expect_online=False)
    until_hops(0, 1)
    report.check(
        "an edge takes the address without a controller",
        client.request(ADDRESS)[0] == 200,
    )
    session.start()
    for index in range(2):
        lab.until_state(index, "announced", timeout=90)

    drain(lab, client, ADDRESS, "web", 0, "10.0.9.2")
    until_hops(0, 1)
    strangers(lab, client, ADDRESS)
    until_hops(0, 1)
    lab.cluster.stop(1)
    until_hops(0)
    alone(lab, "web", client, ADDRESS)
    lab.start_edge(1)
    until_hops(0, 1)

    password = report.root / "password"
    password.write_text(PASSWORD + "\n")
    lab.put(
        "web",
        f"""address = "{ADDRESS}"
edges = {{ site = "here" }}
[bgp]
asn = 65001
announce = "203.0.113.0/24"
peers = [{{ address = "{PROVIDER}", asn = 64515, multihop = 2 }}]
communities = ["64515:6000", "64515:1:2"]
""",
        "--password-file",
        password,
    )
    lab.until(
        lambda: routes().count("(64515,6000)") == 2,
        40,
        description="the changed record to reach the provider",
    )
    for index in range(2):
        lab.until_state(index, "announced")
    shown = json.dumps(session.json("cluster", "address", "inspect", "web"))
    report.check(
        "a changed record moves the edges to another router",
        "(64515, 1, 2)" in routes() and client.request(ADDRESS)[0] == 200,
    )
    report.check(
        "nobody reads the password back",
        PASSWORD not in shown and '"has_password": true' in shown,
    )
    session.command("cluster", "address", "rm", "web")
    until_hops()
    lab.until(
        lambda: clean(0) and clean(1),
        20,
        description="both hosts to lose every trace of the address",
    )
    report.check("a removed record leaves nothing on the hosts")
    regions(lab, client, until_hops)


def regions(lab, client, until_hops):
    """The edges stand for two regions, each with a record of its own."""
    report, session = lab.report, lab.session
    names = ["eu", "us"]
    for index, region in enumerate(names):
        lab.labels[index].append(f"region={region}")
        lab.cluster.stop(index)
        lab.start_edge(index)
        lab.put(
            f"web-{region}",
            f"""address = "{ADDRESS}"
edges = {{ region = "{region}" }}
[bgp]
asn = 65512
peers = [{{ address = "gateway", asn = 65512 }}]
""",
        )
    until_hops(0, 1)
    report.check(
        "two records give one address to two regions",
        all(
            list(lab.edges_of(f"web-{region}")) == [lab.node(index)]
            for index, region in enumerate(names)
        ),
    )

    others = {instance["id"] for instance in session.json("ps")}
    lab.deploy("near", "region")
    lab.route("near", "near", 8080, "near.localhost")
    placed = {
        instance["worker"]: instance["id"]
        for instance in session.json("ps")
        if instance["id"] not in others
    }
    report.check(
        "a service spread over regions has a replica in each",
        set(placed) == {lab.node(0), lab.node(1)},
    )

    def inside(index, *argv, **options):
        instance = placed[lab.node(index)]
        return session.command("exec", instance, "--", "/bin/busybox", *argv, **options)

    home = [
        inside(index, "cat", "/proc/sys/kernel/random/boot_id").strip()
        for index in range(2)
    ]

    def answering(index, count=10):
        """The replicas that an edge, reached at its own address, sends to, with
        None for a request that failed."""
        replies = [
            client.request(f"10.0.{index}.2", "/cgi-bin/which", "near.localhost")
            for _ in range(count)
        ]
        # The ID stands between the lengths of chunks.
        return {
            max(body.split(), key=len) if status == 200 else None
            for status, body in replies
        }

    lab.until(
        lambda: answering(0) == {home[0]},
        20,
        description="the edge to use its own region's replica",
    )
    report.check(
        "each region's edge answers from its own replica",
        answering(1) == {home[1]},
    )
    # The program ends and its VM with it, at times before the command does.
    inside(0, "pkill", "-f", "httpd -f", expected=None)
    lab.until(
        lambda: answering(0, 1) == {home[1]},
        20,
        description="the edge to use the other region's replica",
    )
    report.check("a region without a replica is served by the other")
    lab.until(
        lambda: not answering(0) & {None, *home},
        60,
        description="the edge to use its own region's new replica",
    )
    report.check("a region's own replica is used again once it is back")


def floating(lab):
    """The address held by one edge of a common network."""
    report, session = lab.report, lab.session
    switch, outside = lab.namespace(), lab.namespace()
    switch.run("ip", "link", "add", "lan", "type", "bridge")
    switch.run("ip", "link", "set", "lan", "up")
    for index, host in enumerate([*lab.edges, outside]):
        link(switch, f"port{index}", host, "lan")
        switch.run("ip", "link", "set", f"port{index}", "master", "lan")
        assign(host, "lan", f"10.9.0.{index + 1}/24")

    def holders():
        return [
            index
            for index, edge in enumerate(lab.edges)
            if FLOATING in edge.run("ip", "addr", "show", "dev", "lan")
        ]

    def until_holder(index, timeout=40):
        lab.until(
            lambda: holders() == [index],
            timeout,
            description=f"edge {index} alone to hold the address",
            daemon=False,
        )

    def neighbor():
        words = outside.run("ip", "neigh", "show", FLOATING).split()
        return words[words.index("lladdr") + 1] if "lladdr" in words else None

    def clean(index):
        return not any(lab.traces(index, FLOATING).values())

    lab.start()
    client = Client(outside)
    lab.put(
        "web",
        f"""address = "{FLOATING}"
edges = {{ site = "here" }}
[floating]
router_id = 51
""",
    )
    lab.until(lambda: len(holders()) == 1, 40, description="one edge to take it")
    # The rest reads better when the first edge holds it.
    if holders() == [1]:
        lab.cluster.stop(1)
        until_holder(0)
        lab.start_edge(1)
    lab.until_state(0, "announced")
    lab.until_state(1, "standby")
    before = client.request(FLOATING)[0], neighbor()
    report.check("one edge holds the address and the other waits", before[0] == 200)

    def edge_fails(name, harm, limit):
        fails(lab, client, FLOATING, name, harm, lambda: until_holder(1), limit)

    def back():
        """Edge 0 works again and waits, then takes the address from edge 1."""
        lab.until_state(0, "standby")
        assert holders() == [1], "an edge that came back took the address"
        lab.cluster.stop(1)
        until_holder(0)
        lab.start_edge(1)
        lab.until_state(1, "standby")

    edge_fails("a killed daemon", lambda: crash(lab.daemon(0)), 3)
    report.check("clients learn the new holder", neighbor() not in (None, before[1]))
    lab.until(
        lambda: clean(0), 20, description="the host to lose every trace of the address"
    )
    report.check("a killed daemon leaves nothing on its host")
    lab.start_edge(0)
    back()
    report.check("an edge that comes back leaves the address where it is")
    edge_fails(
        "a killed keepalived", lambda: signal_all(lab.processes(0, "keepalived")), 6
    )
    back()
    edge_fails("a killed helper", lambda: signal_all(lab.processes(0, "helper")), 6)
    back()
    frozen = lab.processes(0)
    # The frozen host has the address until its lifetime ends.
    with Requests(client, FLOATING) as requests:
        lab.until(lambda: requests.answers > 5, 10, daemon=False)
        signal_all(frozen, signal.SIGSTOP)
        until_holder(1)
        answered = requests.answers
        lab.until(lambda: requests.answers > answered + 5, 20, daemon=False)
    report.check("a frozen host loses the address")
    signal_all(frozen, signal.SIGCONT)
    lab.until(
        lambda: (
            sorted(filter(None, (lab.state(0), lab.state(1))))
            == ["announced", "standby"]
            and len(holders()) == 1
        ),
        40,
        description="one holder after the frozen host is back",
    )
    holder = holders()[0]
    report.check("a host that was frozen agrees on one holder again")

    drain(lab, client, FLOATING, "web", holder, "10.9.0.3")
    if holders() == [1]:
        back()
    lab.cluster.stop(1)
    until_holder(0)
    alone(lab, "web", client, FLOATING)
    session.command("cluster", "address", "rm", "web")
    lab.until(
        lambda: clean(0),
        20,
        description="the host to lose every trace of the address",
    )
    report.check("a removed record leaves nothing on the host")


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument(
        "--floating", action="store_true", help="by VRRP instead of BGP"
    )
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    for field in ("capsid", "assets", "report_dir"):
        setattr(args, field, getattr(args, field).resolve())
    if not args.inside:
        argv, env = namespaced(
            __file__,
            [
                "--inside",
                *(["--floating"] if args.floating else []),
                *("--capsid", args.capsid, "--assets", args.assets),
                *("--report-dir", args.report_dir),
            ],
            # Real root keeps its user namespace, so only the network is private.
            map_root=not jailed(),
        )
        return subprocess.run(argv, env=env).returncode
    with suite(args, "capsid-ea-") as report:
        lab = Lab(args, report)
        (floating if args.floating else routed)(lab)
        report.succeed()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        raise SystemExit(1) from None
