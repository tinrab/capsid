#!/usr/bin/env python3
"""Exercise private TCP services between two workers, each in a network namespace of its own."""

import concurrent.futures
import json
import socket
import ssl
import struct
import time
import uuid

from acceptance_arguments import POSTGRES_LAYOUT, PRIVATE_LAYOUT, suite_parser
from acceptance_capture import TcpCapture
from acceptance_http import unused_port
from acceptance_network import (
    Namespace,
    command,
    exact,
    frame,
    links,
    receive,
    reenter_namespace,
)
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from guest_images import PROTOCOL_VERSION
from manifest import write_manifest
from private_fixture import PROBE, ROW, PrivateGuests
from service_programs import SERVER

CONTROL_HOST = "10.44.1.1"
ADDRESSES = ("10.44.1.2", "10.44.2.2")


class Lab:
    """Two enrolled workers whose namespaces are routed to the controller's."""

    def __init__(self, args, report):
        self.report = report
        self.root = report.root
        self.ingress = unused_port()
        self.namespaces = [self.namespace(index) for index in range(2)]
        self.session = session = CliSession(
            args.capsid,
            report.state("c"),
            report.directory,
            args.assets,
            worker=False,
        )
        self.cluster = Cluster(report, session, 2, cpus=2, shared=True)
        self.workers = self.cluster.workers
        report.defer(session.remove_everything)
        session.start()
        cluster = session.initialize_cluster(f"{CONTROL_HOST}:{unused_port()}")
        # With which each worker's gateway calls the others.
        self.contexts = []
        for index, worker in enumerate(self.workers):
            self.cluster.join(index)
            self.start(index)
            self.contexts.append(self.context(cluster["ca_certificate"], worker))
        for node in session.json("cluster", "nodes"):
            if node["id"] in self.cluster.nodes:
                assert "private_networks" in node["report"]["capabilities"]
        self.guests = PrivateGuests(session, args)

    def namespace(self, index):
        namespace = Namespace()
        self.report.defer(namespace.close)
        outer, inner = f"control{index}", f"worker{index}"
        subnet = f"10.44.{index + 1}"
        command("ip", "link", "add", outer, "type", "veth", "peer", "name", inner)
        command("ip", "link", "set", inner, "netns", namespace.process.pid)
        command("ip", "addr", "add", f"{subnet}.1/30", "dev", outer)
        command("ip", "link", "set", outer, "up")
        namespace.run("ip", "link", "set", "lo", "up")
        namespace.run("ip", "addr", "add", f"{subnet}.2/30", "dev", inner)
        namespace.run("ip", "link", "set", inner, "up")
        namespace.run("ip", "route", "add", "default", "via", f"{subnet}.1")
        return namespace

    def start(self, index):
        self.cluster.start(
            index,
            [f"pool=worker{index}"],
            ingress=f"{ADDRESSES[index]}:{self.ingress}",
            namespace=self.namespaces[index].path,
        )

    def on(self, index):
        """The option that places a sandbox on worker `index`."""
        return ("--node", self.workers[index].node)

    def query(self):
        """The status and the body that `api` answers with, after it asked `db`.

        The request goes over the guest's vsock, so it arrives also while no
        controller runs."""
        attempt = self.api["attempt"]
        path = self.workers[0].root / "attempts" / attempt / "vm/vsock.sock"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            stream.settimeout(10)
            stream.connect(str(path))
            stream.sendall(b"CONNECT 1026\n")
            line = bytearray()
            while not line.endswith(b"\n"):
                line.extend(exact(stream, 1))
            assert line.startswith(b"OK "), line
            target = {"version": PROTOCOL_VERSION, "attempt": attempt, "port": 8080}
            frame(stream, target)
            assert receive(stream)["accepted"]
            request = b"GET /query HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n"
            stream.sendall(
                struct.pack("!I", len(request)) + request + struct.pack("!I", 0)
            )
            response = bytearray()
            while size := struct.unpack("!I", exact(stream, 4))[0]:
                assert size <= 16384
                response.extend(exact(stream, size))
            stream.sendall(b"DONE")
            assert exact(stream, 4) == b"DONE"
            header, body = response.split(b"\r\n\r\n", 1)
            return int(header.split(b" ")[1]), body.decode()

    def answers(self):
        """Wait until `api` reads its row from `db` again."""
        self.session.wait(lambda: self.query() == (200, ROW), 90)

    def context(self, authority, worker):
        """The TLS client that `worker` is."""
        member = json.loads((worker.root / "membership.json").read_bytes())
        credentials = self.root / f"{worker.root.name}.pem"
        credentials.touch(mode=0o600)
        credentials.write_text(member["key"] + member["certificate"]["certificate"])
        context = ssl.create_default_context(cadata=authority)
        context.load_cert_chain(credentials)
        context.set_alpn_protocols(["capsid-private-service-v1"])
        return context

    def call(self, body, index=0):
        """Whether the worker of `db` takes a call as worker `index` sends it."""
        name = f"worker-{self.workers[1].node}.capsid.invalid"
        try:
            with (
                socket.create_connection((ADDRESSES[1], self.ingress), 5) as raw,
                self.contexts[index].wrap_socket(raw, server_hostname=name) as stream,
            ):
                frame(stream, body)
                return receive(stream)["accepted"]
        except OSError:
            return False


def database(lab):
    """`api` on the first worker reaches `db` on the second by its name."""
    session, guests = lab.session, lab.guests
    lab.network = session.json(
        *("network", "create", "app", "--service", "db:5432"),
        *("--service", "db:5433", "--service", "api:8080"),
    )
    lab.service = next(s for s in lab.network["services"] if s["name"] == "db")
    lab.db = guests.database(*lab.on(1))
    lab.api = guests.program(
        *("api", *lab.on(0), "--private-service", "api:8080"),
        *("--allow-service", "db:5432"),
        argv=["serve", "db:5432"],
    )
    session.wait(lambda: lab.query()[0] == 503, 90)
    guests.set_ready(True)
    lab.answers()
    assert guests.probe("api", "resolve", "db:5432").strip() == lab.service["address"]
    assert lab.db["spec"].get("published_ports", []) == []
    lab.report.check("a server reaches a database on another worker by its name")

    path = lab.report.directory / "private-worker.pcap"
    capture = TcpCapture("control0", ADDRESSES, lab.ingress, path)
    try:
        assert guests.probe("api", "query", "db:5432") == ROW
    finally:
        captured = lab.report["traffic_capture"] = capture.close()
    assert captured["packets"] > 0
    assert sorted(ADDRESSES) in [sorted(peer) for peer in captured["peers"]]
    assert b"INSERT INTO records" not in path.read_bytes()
    lab.report.check("the connection goes from worker to worker, encrypted")


def policy(lab):
    """What `db`'s worker takes from the other one, and what guests may ask."""
    guests, address = lab.guests, lab.service["address"]
    source = {
        "instance": lab.api["id"],
        "attempt": lab.api["attempt"],
        "address": address,
        "port": 5432,
    }
    lab.request = {
        "source": source,
        "service": lab.service["id"],
        "backend": lab.db["id"],
        "attempt": lab.db["attempt"],
    }
    stale = str(uuid.uuid4())
    assert lab.call(lab.request), "the caller's own worker was refused"
    assert not lab.call(lab.request, index=1)
    for change in (
        {"attempt": stale},
        {"source": {**source, "attempt": stale}},
        {"source": {**source, "port": 5433}},
    ):
        assert not lab.call({**lab.request, **change}), change
    lab.report.check("a worker takes a call only from the worker of a caller it routes")
    assert guests.probe("api", "query", f"{address}:5432") == ROW
    guests.refused("api", "query", f"{address}:5433")
    guests.idle("outsider", *lab.on(0))
    guests.refused("outsider", "query", f"{address}:5432")
    lab.report.check("neither membership nor the address gives access to a service")
    guests.set_ready(False)
    # Each worker learns of the change at its next poll.
    lab.session.wait(lambda: lab.query()[0] == 503, 90)
    guests.set_ready(True)
    lab.answers()
    lab.report.check("a backend takes connections only while it is ready")


def outages(lab):
    """The controller, each worker, and the link between them go and come back."""
    session, cluster = lab.session, lab.cluster
    session.stop_daemon()
    assert all(worker.running for worker in lab.workers)
    for _ in range(5):
        assert lab.query() == (200, ROW)
    session.start()
    lab.answers()
    assert not lab.call({**lab.request, "attempt": str(uuid.uuid4())})
    lab.report.check("private connections open while no controller answers")

    def same_database():
        lab.answers()
        assert session.inspect("db")["attempt"] == lab.db["attempt"]

    cluster.stop(1)
    assert lab.query()[0] == 503
    lab.start(1)
    same_database()
    lab.report.check("a backend outlives its worker's restart")

    def disconnected():
        status = json.loads((lab.workers[1].root / "agent-status.json").read_bytes())
        return status["state"]["kind"] == "disconnected"

    command("ip", "link", "set", "control1", "down")
    try:
        session.wait(disconnected, 30)
        assert lab.workers[1].running
        assert lab.query()[0] == 503
    finally:
        command("ip", "link", "set", "control1", "up")
    same_database()
    lab.report.check("a backend outlives the loss of its worker's network")


def replacement(lab):
    session, guests, before = lab.session, lab.guests, lab.api
    session.command("stop", "db")
    assert lab.query()[0] == 503
    session.command("start", "db")
    db = guests.running("db")
    assert db["attempt"] != lab.db["attempt"]
    lab.answers()
    assert guests.probe("api", "resolve", "db:5432").strip() == lab.service["address"]
    assert not lab.call(lab.request)
    lab.report.check(
        "a restarted backend keeps its address, and its old attempt no route"
    )
    guests.saturate("api")
    lab.report.check("a backend at its connection limit recovers once callers close")

    lab.cluster.stop(0)
    assert lab.query()[0] == 503
    lab.start(0)
    lab.answers()
    session.command("stop", "api")
    session.command("start", "api")
    lab.api = guests.running("api")
    assert lab.api["attempt"] != before["attempt"]
    assert lab.api["spec"]["private_network"] == before["spec"]["private_network"]
    assert not lab.call({**lab.request, "attempt": db["attempt"]})
    lab.answers()
    lab.report.check("a restarted caller keeps its access, and its old attempt none")
    guests.refused("outsider", "query", f"{lab.service['address']}:5432")
    lab.report.check("a caller without access still has none")


def job(lab):
    spec = {
        "name": "private-job",
        "kind": "job",
        "image": "api",
        "egress": "none",
        "entrypoint": PROBE,
        "argv": ["query", "db:5432"],
        "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        "private_network": {"network": lab.network["id"], "allow": ["db:5432"]},
        "placement": {"labels": {"pool": "worker0"}},
    }
    lab.session.command("deploy", write_manifest(lab.root, spec))
    ended = lab.session.json("workload", "wait", "private-job")
    assert ended["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
    lab.session.command("workload", "rm", "private-job")
    lab.report.check("a job reaches a service on another worker")


def rules(lab):
    """What a backend on the second worker admits from the first."""
    session, guests = lab.session, lab.guests
    guests.callers(gate=lab.on(1), caller=lab.on(0))
    lab.report.check("a backend on another worker admits only the callers it lists")
    guests.remove("gate", "refused", "allowed")
    session.command("network", "create", "filtered", "--service", "api:8080")
    guests.program(
        *("reflector", *lab.on(1), "--private-service", "api:8080"),
        *("--http-rule", "api:8080 GET /v1/*"),
        argv=["reflect"],
        network="filtered",
    )
    guests.idle(
        *("client", *lab.on(0), "--allow-service", "api:8080"), network="filtered"
    )
    admitted = "200 GET /v1/orders instance/client"
    session.wait(lambda: guests.request("client", "GET", "/v1/orders") == admitted, 90)
    assert guests.request("client", "POST", "/v1/orders").startswith("403 ")
    assert guests.request("client", "GET", "/v1/%2e%2e/admin").startswith("400 ")
    lab.report.check("the HTTP rules of a backend hold for callers of another worker")
    guests.remove("reflector", "client")


def wake(lab):
    """A private call starts the replica of a service that has none."""
    session, guests = lab.session, lab.guests
    network = session.json("network", "create", "wake", "--service", "web:8080")
    for name in ("friend", "stranger"):
        guests.idle(*(name, *lab.on(0), "--allow-service", "web:8080"), network="wake")

    def deploy(value):
        spec = {
            "name": "web",
            "kind": "service",
            "image": "api",
            "replicas": 0,
            "user": "0:0",
            "egress": "none",
            "entrypoint": "/bin/sh",
            "argv": ["-c", SERVER.replace("sleep 3", "sleep 8")],
            "environment": {"VALUE": value},
            "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
            "readiness": {"kind": "tcp", "port": 8080},
            "update": {"drain_timeout_ms": 20000},
            "private_network": {
                "network": network["id"],
                "provide": ["web:8080"],
                "callers": ["instance/friend"],
            },
            "placement": {"labels": {"pool": "worker1"}},
            "autoscale": {
                "min_replicas": 0,
                "max_replicas": 1,
                "scale_up_window_ms": 1000,
                "scale_down_window_ms": 3000,
            },
        }
        session.command("deploy", write_manifest(lab.root, spec), "-d")

    def web():
        return session.json("workload", "inspect", "web")

    def asleep():
        value = web()
        return value["workload"]["desired_replicas"] == 0 and all(
            entry["replica"]["state"]["kind"] == "removed"
            for entry in value["replicas"]
        )

    def get(name, path, *options, expected=0):
        return session.command(
            *("exec", name, "--", "/bin/busybox", "wget", "-q", *options),
            *("-O", "-", f"http://web:8080/{path}"),
            expected=expected,
            timeout=90,
        )

    deploy("v1")
    get("stranger", "data", "-T", "5", expected=1)
    time.sleep(2)
    lab.report.check("a caller without access does not wake a service", asleep())
    assert get("friend", "data") == "v1\n"
    lab.report.check("a private call waits for the replica that it wakes")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        # It takes longer than the window for scaling down.
        slow = pool.submit(get, "friend", "cgi-bin/slow")
        while not slow.done():
            assert web()["workload"]["desired_replicas"] == 1 or slow.done()
            time.sleep(0.5)
        assert slow.result() == "slow\n"
        lab.report.check("an open private call keeps the service up")
        slow = pool.submit(get, "friend", "cgi-bin/slow")
        time.sleep(1)
        deploy("v2")
        assert slow.result(timeout=60) == "slow\n"
    session.wait(lambda: get("friend", "data") == "v2\n", 90)
    lab.report.check("an update waits for the private calls of the old replica")
    session.wait(asleep, 90)
    assert get("friend", "data") == "v2\n"
    lab.report.check("the service returns to zero and wakes again")
    session.command("workload", "rm", "web")


def cleanup(lab):
    lab.guests.remove_all("app", "rules", "filtered", "wake")
    renewed = lab.session.json("network", "create", "app", "--service", "db:5432")
    assert renewed["id"] != lab.network["id"]
    lab.session.command("network", "rm", "app")
    lab.report.check(
        "a network with members stays, and a new one of its name is another"
    )
    lab.cluster.close()
    for index, namespace in enumerate(lab.namespaces):
        left = json.loads(namespace.run("ip", "-j", "link"))
        assert {link["ifname"] for link in left} == {"lo", f"worker{index}"}
        assert not (lab.workers[index].root / "private.sock").exists()
    lab.report.check("a worker that stops leaves no listener and no interface")


def main():
    args = suite_parser(
        __doc__,
        "capsid",
        "assets",
        layout=PRIVATE_LAYOUT,
        postgres_layout=POSTGRES_LAYOUT,
    ).parse_args()
    # Real root maps itself too, so that the workers run confined.
    reenter_namespace(map_root=True)
    with suite(args) as report:
        assert links().keys() == {"lo"}
        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        lab = Lab(args, report)
        database(lab)
        policy(lab)
        outages(lab)
        replacement(lab)
        lab.guests.remove("outsider")
        job(lab)
        # Each worker has two CPUs and a stopped instance keeps its share, so
        # make room on the first; the stopped `db` keeps the network in use.
        lab.guests.remove("api")
        lab.session.command("stop", "db")
        rules(lab)
        wake(lab)
        cleanup(lab)
        report.succeed()


if __name__ == "__main__":
    main()
