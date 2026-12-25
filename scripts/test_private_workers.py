#!/usr/bin/env python3
"""Exercise private TCP services between two workers, each in a network namespace of its own."""

import contextlib
import json
import socket
import ssl
import uuid

from acceptance_arguments import POSTGRES_LAYOUT, PRIVATE_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_network import (
    Namespace,
    command,
    links,
    reenter_namespace,
)
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from guest_channel import GuestStream, connect, forward, receive, send
from guest_images import PROTOCOL_VERSION
from manifest import write_manifest
from private_fixture import PROBE, ROW, PrivateGuests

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
            self.cluster.join(index, [f"pool=worker{index}"])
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
        directory = self.workers[0].root / "attempts" / attempt / "vm"
        with (
            connect(directory, 1026, timeout=10) as wire,
            contextlib.closing(GuestStream.open(wire)) as stream,
        ):
            target = {"version": PROTOCOL_VERSION, "attempt": attempt, "port": 8080}
            send(stream, target)
            assert receive(stream)["accepted"]
            request = b"GET /query HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n"
            response = forward(stream, request)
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
                send(stream, body)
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
    assert guests.probe("api", "query", "db:5432") == ROW
    lab.report.check("a server reaches a database on another worker by its name")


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


def outages(lab):
    """The controller, each worker, and the link between them go and come back."""
    session, cluster = lab.session, lab.cluster
    session.stop_daemon()
    assert all(worker.running for worker in lab.workers)
    for _ in range(5):
        assert lab.query() == (200, ROW)
    session.start()
    lab.answers()
    lab.report.check(
        "private connections open while no controller answers",
        not lab.call({**lab.request, "attempt": str(uuid.uuid4())}),
    )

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
    guests = lab.guests
    guests.callers(gate=lab.on(1), caller=lab.on(0))
    lab.report.check("a backend on another worker admits only the callers it lists")
    guests.remove("gate", "refused", "allowed")


def cleanup(lab):
    lab.guests.remove_all("app", "rules")
    lab.report.check("a network with members stays")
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
        cleanup(lab)
        report.succeed()


if __name__ == "__main__":
    main()
