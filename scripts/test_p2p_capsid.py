#!/usr/bin/env python3
"""Run a cluster whose control and data go over libp2p, directly or through a relay.

A controller, two workers, an attachment proxy, and a service proxy each have a
peer identity. A service and a private caller keep running while every one of
them restarts and while the caller's worker gets another peer identity. With
`--relay`, a firewall drops the direct connections between them.
"""

import json
import subprocess
import uuid

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_http import fetch_ready, free_endpoint, listening, unused_port
from acceptance_network import command, reenter_namespace
from acceptance_process import stop, terminal
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, UnixHTTP
from guest_images import digest
from manifest import write_manifest
from node_observer import NodeObserver
from p2p_operations import PeerCopy, PrivateCaller, copy_stopped, wait
from service_programs import PROGRAM

MANAGEMENT = ("capsid-control-v1", "capsid-bulk-v1", "capsid-data-v1")
RESOURCES = {"vcpus": 1, "memory_mib": 512, "writable_mib": 128}


class Role:
    """A node with a peer identity, and its process, if it runs."""

    def __init__(self, mesh, name, root):
        self.mesh = mesh
        self.name = name
        self.root = root
        self.daemon = None
        self.argv = ()
        self.node = None
        self.logs = []
        self.port = unused_port()
        self.peer = mesh.run("peer", "init", "--state-dir", self.root / "peer")["peer"]
        self.config = mesh.report.root / f"{name}.json"

    @property
    def works(self):
        return self.name in ("worker", "client-worker")

    @property
    def address(self):
        return f"/ip4/127.0.0.1/tcp/{self.port}/p2p/{self.peer}"

    def configure(self, peers, relays=(), relay_server=None):
        listen = f"/ip4/127.0.0.1/tcp/{self.port}"
        value = {
            "network": "capsid-native",
            "listen": [listen],
            "advertise": [listen] if relay_server is not None else [],
            "peers": peers,
            "protocols": [],
            "topics": [],
            "relays": list(relays),
            "relay_server": relay_server,
            "limits": {"operation_timeout_ms": 600_000},
        }
        self.config.write_text(json.dumps(value))

    def reconfigure(self):
        self.on("node", "configure-peer", "--config", self.config)

    def on(self, *argv):
        """Run a command that acts on this node's state directory."""
        return self.mesh.run(*argv, "--state-dir", self.root)

    def start(self, *argv):
        self.argv = argv
        log = self.mesh.report.directory / f"{self.name}-{len(self.logs)}.log"
        self.logs.append(log)
        with log.open("wb") as output:
            self.daemon = subprocess.Popen(
                [str(self.mesh.session.capsid), *map(str, argv)],
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=output,
                env=self.mesh.session.environment,
            )

    def sockets(self):
        return list((self.root / "peer").glob("*.sock"))

    def stop(self, timeout=25):
        if self.daemon is None or self.daemon.poll() is not None:
            return
        assert stop(self.daemon, timeout), f"{self.name} ignored SIGTERM"
        assert self.daemon.returncode == 0, f"{self.name}: {self.daemon.returncode}"
        assert not self.sockets(), self.sockets()

    def restart(self):
        self.stop()
        self.start(*self.argv)

    def inspect(self):
        """Its libp2p runtime, as the process itself tells it."""
        return self.mesh.run("peer", "inspect", "--state-dir", self.root / "peer")

    def status(self):
        return self.inspect()["status"]

    def processes(self, instance):
        """The supervisor and the VM of an instance on this worker."""
        path = self.root / "attempts" / instance["attempt"] / "status.json"
        status = json.loads(path.read_bytes())
        return status["supervisor"], status["runtime"]

    def online(self):
        """The controller's record of this worker, which must be online."""
        assert self.daemon.poll() is None, f"{self.name} exited"
        for node in self.mesh.session.json("cluster", "nodes"):
            if node["id"] == self.node and node["availability"] == "online":
                assert node["report"]["ingress"]["kind"] == "libp2p", node
                return node
        raise AssertionError(f"{self.name} is offline")


class Mesh:
    def __init__(self, args, report):
        self.report = report
        self.relayed = args.relay
        self.session = session = CliSession(
            args.capsid, report.state("c"), report.directory, args.assets, worker=False
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        self.controller = Role(self, "controller", session.root)
        # It stops last, because the others need it to say goodbye.
        self.relay = self.role("relay", "r")
        self.worker = self.role("worker", "w")
        self.client = self.role("client-worker", "v")
        self.proxy = self.role("proxy", "p")
        self.service_proxy = self.role("service-proxy", "s")
        self.nodes = [self.worker, self.client, self.proxy, self.service_proxy]
        # The peer identity that the client worker gets in the middle.
        self.replacement = Role(self, "replacement", report.state("k"))
        report.defer(session.remove_everything)

        @report.defer
        def save_status():
            if report.passed:
                return
            report["peers"] = statuses = {}
            for role in (self.controller, self.relay, *self.nodes):
                if role.sockets():
                    statuses[role.name] = role.status()

        self.guest_assets = ("--guest-assets", args.assets)

    def role(self, name, directory):
        role = Role(self, name, self.report.state(directory))
        self.report.defer(NodeObserver(role).close)
        self.report.defer(role.stop)
        return role

    def run(self, *argv):
        return json.loads(self.local("--json", *argv))

    def local(self, *argv):
        """A command that acts on a state directory of this host."""
        result = subprocess.run(
            [str(self.session.capsid), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
            env=self.session.environment,
        )
        if result.returncode:
            raise RuntimeError(result.stderr)
        return result.stdout

    def path(self, role):
        """The address at which another role dials `role`."""
        if self.relayed:
            return f"{self.relay.address}/p2p-circuit/p2p/{role.peer}"
        return role.address

    def permission(self, role, address=None, protocols=MANAGEMENT):
        return {
            "id": role.peer,
            "addresses": [address] if address else [],
            "protocols": list(protocols),
            "gossip": False,
        }

    def peers(self, role):
        """Whom `role` talks to. The proxies talk only to the controller and the
        workers, and one side of each pair dials, also through the relay."""
        peers = []
        for other in (self.controller, *self.nodes):
            if other is role or not any(
                end is self.controller or end.works for end in (role, other)
            ):
                continue
            dials = role is not self.controller and (
                other is self.controller
                or not role.works
                or (role is self.client and other is self.worker)
            )
            peers.append(self.permission(other, self.path(other) if dials else None))
        if role is not self.client:
            peers.append(self.permission(self.replacement))
        if self.relayed:
            peers.append(self.permission(self.relay, self.relay.address, ()))
        return peers

    def configure(self):
        roles = [self.controller, *self.nodes]
        if self.relayed:
            known = [*roles, self.replacement]
            peers = [self.permission(role, protocols=()) for role in known]
            self.relay.configure(peers, relay_server={})
            config = ("--config", self.relay.config)
            self.relay.start(
                "peer", "run", "--state-dir", self.relay.root / "peer", *config
            )
            wait(self.relay.status, "the relay")
            ports = ", ".join(str(role.port) for role in roles)
            # Dialed connections may reuse a peer listener's source port. Block
            # direct SYNs without dropping relay replies to that port.
            command(
                *("nft", "-f", "-"),
                input=f"""table inet capsid_peer_native {{
                    chain output {{
                        type filter hook output priority 0; policy accept;
                        ip daddr 127.0.0.1 tcp dport {{ {ports} }} tcp flags & (syn | ack) == syn counter drop
                    }}
                }}""",
            )
        relays = [self.relay.address] if self.relayed else []
        for role in roles:
            role.configure(self.peers(role), relays)

    def enroll(self, role, *token_flags):
        """Join a worker or a proxy with a token of its own."""
        grant = self.report.root / f"{role.name}-grant.json"
        kind = "node" if role.works else "proxy"
        token = ("cluster", "token", "--output", grant, *token_flags)
        self.session.command(*token, *(() if role.works else ("--role", "proxy")))
        joined = role.on(
            *(kind, "join", "--enrollment-file", grant, "--peer-config", role.config)
        )
        role.node = joined["node"]

    def start_worker(self, role, pool):
        self.enroll(role, "--label", f"pool={pool}")
        role.start(
            *("worker", "--state-dir", role.root, "--libp2p-ingress"),
            *self.guest_assets,
        )
        return wait(role.online, f"{role.name} online")

    def replica(self):
        """The instance of the service once it runs."""
        value = self.session.json("workload", "inspect", "peer-web")
        for replica in value["replicas"]:
            instance = replica["instance"]
            if instance and instance["observed"]["kind"] == "running":
                return instance
        return None

    def proxy_registered(self):
        return next(
            (
                relay
                for relay in self.session.json("cluster", "relays")
                if relay["node"] == self.proxy.node
                and relay["online"]
                and relay["acknowledged_workers"] == 2
            ),
            None,
        )


def bring_up(mesh):
    """The controller, both workers, and the attachment proxy."""
    session = mesh.session
    session.start()
    endpoint = free_endpoint()
    config = ("--peer-config", mesh.controller.config)
    cluster = session.json("cluster", "init", "--endpoint", endpoint, *config)
    assert cluster["control_transport"] == "libp2p", cluster
    assert cluster["libp2p"] == mesh.controller.peer, cluster
    networking = session.json("cluster", "networking")
    assert networking["role"] == "controller", networking
    assert networking["cluster"] == cluster["id"], networking
    assert networking["control_transport"] == "libp2p", networking
    assert not listening(endpoint)
    mesh.report.check("a controller with a peer identity has no TCP control listener")

    session.import_image(LAYOUT, "base")
    online = mesh.start_worker(mesh.worker, "peer")
    networking = mesh.worker.on("node", "networking")
    assert networking["node"] == mesh.worker.node, networking
    assert networking["controller_peer"] == mesh.controller.peer, networking
    reserved = online["report"]["peer_network"]
    assert reserved == mesh.worker.status()["memory_reservation"], reserved
    assert reserved["memory_mib"] >= 64, reserved
    mesh.report.check("a worker reports the memory its peer network takes")
    mesh.start_worker(mesh.client, "client")
    mesh.report.check(
        "workers enroll and stay online over libp2p",
        listening(f"127.0.0.1:{mesh.worker.port}") != mesh.relayed,
    )

    for role in (mesh.proxy, mesh.service_proxy):
        mesh.enroll(role)
    mesh.proxy.start(
        *("proxy", "relay", "--state-dir", mesh.proxy.root, "--libp2p-ingress")
    )
    registered = wait(mesh.proxy_registered, "the attachment proxy")
    destination = {"kind": "libp2p", "peer": mesh.proxy.peer}
    assert registered["destination"] == destination, registered
    connection = UnixHTTP(session.socket_path)
    try:
        connection.request(
            "GET",
            f"/v1/peer-data/{mesh.worker.node}/{mesh.proxy.peer}",
            headers={"connection": "upgrade", "upgrade": "capsid-peer-data-v1"},
        )
        response = connection.getresponse()
        assert response.status == 403, response.read()
    finally:
        connection.close()
    mesh.report.check("a peer gets no data route that names another node")


def job(mesh):
    session = mesh.session
    spec = {
        "name": "peer-job",
        "kind": "job",
        "image": "base",
        "user": "0:0",
        "egress": "none",
        "entrypoint": "/bin/sh",
        "argv": ["-c", "echo peer-job-complete; exit 0"],
        "resources": RESOURCES,
        "placement": {"labels": {"pool": "peer"}},
    }
    manifest = write_manifest(mesh.report.root, spec)
    deploy = ("deploy", manifest, "--request-id", uuid.uuid4())
    job = session.json(*deploy)
    assert job["instance"]["worker"] == mesh.worker.node
    submission = job["job_submission"]
    assert submission["attempts"] == 1, submission
    assert submission["state"]["result"]["outcome"]["value"] == 0, submission
    assert "peer-job-complete" in session.command("logs", job["instance"]["id"])
    assert session.json(*deploy)["job_submission"] == submission
    session.command("workload", "rm", "peer-job")
    wait(lambda: terminal(mesh.worker.root), "the end of the job's VM", 60)
    mesh.report.check(
        "a job over libp2p keeps its result, its logs, and its request ID"
    )


class Service:
    """`peer-web` on one worker, with everything that must keep reaching it."""

    def __init__(self, mesh):
        self.mesh = mesh
        self.session = session = mesh.session
        self.port = unused_port()
        network = session.json(
            *("network", "create", "peer-private"),
            *("--service", "web:8080", "--service", "hidden:8080"),
        )
        spec = {
            "name": "peer-web",
            "kind": "service",
            "image": "base",
            "user": "0:0",
            "egress": "none",
            "entrypoint": "/bin/sh",
            "argv": ["-c", "echo peer-boot; " + PROGRAM],
            "published_ports": [f"127.0.0.1:{self.port}:8080"],
            "resources": RESOURCES,
            "readiness": {
                "kind": "http",
                "port": 8080,
                "path": "/data",
                "interval_ms": 200,
                "timeout_ms": 100,
                "success_threshold": 1,
                "failure_threshold": 3,
            },
            "placement": {"labels": {"pool": "peer"}},
            "private_network": {
                "network": network["id"],
                "provide": ["web:8080", "hidden:8080"],
            },
        }
        session.command("deploy", write_manifest(mesh.report.root, spec), "-d")
        self.instance = wait(mesh.replica, "the service", 120)
        assert self.instance["worker"] == mesh.worker.node
        self.processes = mesh.worker.processes(self.instance)
        wait(lambda: fetch_ready(self.port) == b"served\n", "the published port", 60)
        workload = session.json("workload", "inspect", "peer-web")["workload"]["id"]
        held = session.root / "publishers" / workload / "workers.json"
        workers = json.loads(held.read_bytes())["replicas"]
        ingress = workers[self.instance["attempt"]]["ingress"]
        assert ingress["kind"] == "libp2p", ingress
        assert ingress["peer"] == mesh.worker.peer, ingress
        echoed = session.command("exec", self.instance["id"], "--", "/bin/echo", "hi")
        assert echoed == "hi\n"
        assert "peer-boot" in session.command("logs", self.instance["id"])
        mesh.report.check("a service over libp2p answers, runs commands, and has logs")

        self.copy = PeerCopy(session, mesh.report.root, self.instance)
        mesh.report.check("a repeated copy over libp2p writes the file once")
        self.caller = PrivateCaller(session, mesh.client, self.instance)
        self.caller.lose_readiness()
        mesh.report.check("a private call crosses workers if its service allows it")
        self.publish()

    def publish(self):
        """Serve it also at a service proxy's port."""
        mesh, self.public = self.mesh, unused_port()

        def carried():
            seen = mesh.proxy.on("proxy", "relay-status")
            return seen["bytes_from_clients"] > 0 and seen["bytes_from_workers"] > 0

        wait(carried, "bytes through the attachment proxy")
        mesh.service_proxy.start(
            *("proxy", "serve", "--state-dir", mesh.service_proxy.root),
            *("--service", "peer-web", "--publish", f"127.0.0.1:{self.public}:8080"),
        )
        wait(lambda: fetch_ready(self.public) == b"served\n", "the service proxy", 60)
        mesh.report.check("both proxies carry connections to the worker over libp2p")

    def once(self, name):
        """A command that leaves a line in the guest at its first run only."""
        file = f"/tmp/{name}-restart"
        return (
            *("exec", self.instance["id"], "--request-id", uuid.uuid4()),
            *("--", "/bin/sh", "-c", f"echo once >> {file}; cat {file}"),
        )

    def survives(self, name, restart):
        """Everything goes on after `restart`, and the peer keeps its identity."""
        execution = self.once(name)
        assert self.session.command(*execution) == "once\n"
        restart()
        self.verify(execution, name)
        self.mesh.report.check(
            f"the service and its callers outlive a restart of the {name}"
        )

    def verify(self, execution, name):
        after = f"after the restart of the {name}"
        wait(
            lambda: self.session.command(*execution) == "once\n",
            f"the command's receipt {after}",
            90,
        )
        for port in (self.port, self.public):
            wait(
                lambda port=port: fetch_ready(port) == b"served\n",
                f"{port} {after}",
                90,
            )
        current = wait(self.mesh.replica, f"the service {after}")
        assert current["id"] == self.instance["id"]
        assert current["attempt"] == self.instance["attempt"]
        assert self.mesh.worker.processes(self.instance) == self.processes
        self.copy.verify()
        self.caller.verify()


def restart_controller(mesh):
    previous = mesh.controller.status()
    epoch = mesh.worker.online()["controller_epoch"]
    mesh.session.stop_daemon()
    mesh.controller.reconfigure()
    mesh.session.start()
    online = wait(mesh.worker.online, "the worker with the restarted controller")
    assert online["controller_epoch"] > epoch
    same_peer(previous, mesh.controller.status())


def restart(mesh, role):
    previous = role.status()
    agent = role.online()["agent"] if role.works else None
    if role is mesh.relay:
        role.restart()
    else:
        role.stop()
        role.reconfigure()
        role.start(*role.argv)

    def renewed():
        current = role.status()
        return current if current["generation"] != previous["generation"] else None

    same_peer(previous, wait(renewed, f"the peer runtime of the {role.name}"))
    if role.works:
        wait(lambda: role.online()["agent"] != agent, f"the {role.name}")
    if role is mesh.proxy:
        wait(mesh.proxy_registered, "the attachment proxy")


def same_peer(before, after):
    assert before["peer"] == after["peer"]
    assert before["memory_reservation"] == after["memory_reservation"]


def replace_peer(mesh, service):
    """The caller's worker gets another peer identity while its guest reads a
    stream; the node, its certificate, and the guest stay."""
    session, role, caller = mesh.session, mesh.client, service.caller
    old, new = role.peer, mesh.replacement.peer
    membership = digest(role.root / "membership.json")
    agent = role.online()["agent"]
    keys = ("--peer-state-dir", mesh.replacement.root / "peer")
    caller.open_stream()
    proof = mesh.report.root / "replacement-proof.json"
    proof.touch(mode=0o600)
    proof.write_text(json.dumps(role.on("node", "peer-proof", *keys)))
    binding = session.json(
        "cluster", "replace-peer", "--expected", old, "--proof", proof
    )
    assert (binding["peer"], binding["node"]) == (new, role.node), binding
    wait(caller.fenced, "the end of the stream of the old peer", 12)
    assert role.processes(caller.instance) == caller.processes
    refusal = "peer has no current enrollment binding"
    # The refused worker ends by itself, perhaps just before it is told to.
    assert stop(role.daemon, 25), f"{role.name} ignored SIGTERM"
    if role.daemon.returncode != 0:
        assert role.daemon.returncode in FAILURE, role.daemon.returncode
        assert refusal in role.logs[-1].read_text()
    assert not role.sockets()
    try:
        role.on("node", "probe")
        raise AssertionError("the old peer still reaches the controller")
    except RuntimeError as error:
        assert refusal in str(error), error
    mesh.report.check(
        "replacing a peer ends its streams and refuses its connections",
        not role.sockets(),
    )

    # The proxies know the new peer without an address, so it dials them.
    config = json.loads(role.config.read_bytes())
    for proxy in (mesh.proxy, mesh.service_proxy):
        entry = next(peer for peer in config["peers"] if peer["id"] == proxy.peer)
        entry["addresses"] = [mesh.path(proxy)]
    role.config.write_text(json.dumps(config))
    reservation = role.on("node", "configure-peer", "--config", role.config)
    activate = ("node", "activate-peer", *keys, "--expected", old)
    assert role.on(*activate) == role.on(*activate)
    bound = role.on("node", "bind-peer")
    assert bound["peer"] == new, bound
    assert bound["generation"] == binding["generation"], bound
    assert digest(role.root / "membership.json") == membership
    renewed = role.on("node", "renew")
    assert renewed["certificate_sha256"] != bound["certificate_sha256"], renewed
    rebound = role.on("node", "bind-peer")
    recovered = recover(mesh, role)
    assert recovered["certificate_sha256"] != renewed["certificate_sha256"], recovered
    last = role.on("node", "bind-peer")
    assert bound["generation"] < rebound["generation"] < last["generation"]
    assert rebound["peer"] == last["peer"] == new
    assert renewed["node"] == recovered["node"] == role.node
    mesh.report.check(
        "renewal and recovery of the certificate keep the node and its peer"
    )

    role.peer = new
    role.start(*role.argv)

    def online():
        current = role.online()
        return current if current["agent"] != agent else None

    current = wait(online, "the worker with its new peer identity")
    assert current["report"]["ingress"]["peer"] == new, current
    assert current["report"]["peer_network"] == reservation, current
    caller.verify()
    service.copy.verify()
    mesh.report.check("private calls go on over the new peer from the same guest")


def recover(mesh, role):
    """What an operator does for a node whose certificate expired."""
    request, certificate = (
        mesh.report.root / f"recovery-{name}.json"
        for name in ("request", "certificate")
    )
    mesh.local(
        *("node", "recovery-request", "--state-dir", role.root), "--output", request
    )
    mesh.session.command(
        *("cluster", "recover", role.node),
        *("--request", request, "--output", certificate),
    )
    recovery = ("node", "recover", "--certificate", certificate)
    recovered = role.on(*recovery)
    assert role.on(*recovery) == recovered
    return recovered


def paths(mesh):
    """Every node is connected as its configuration says."""
    for role in (mesh.controller, *mesh.nodes):
        status = role.status()
        if role is mesh.controller:
            networking = mesh.session.json("cluster", "networking")
        else:
            kind = "worker" if role.works else "proxy"
            networking = role.on("node", "networking", "--role", kind)
        assert networking["local_peer"] == status["peer"] == role.peer, networking
        assert networking["runtime"]["status"]["peer"] == role.peer, networking
        targets = [mesh.controller] if role.works else [mesh.worker]
        if role is mesh.client:
            targets.append(mesh.worker)
        for target in targets:
            found = [c for c in status["connections"] if c["peer"] == target.peer]
            assert found, f"the {role.name} has no connection to the {target.name}"
            assert all(path["relayed"] == mesh.relayed for path in found), found
    mesh.report.check("each connection takes the direct or relayed path it was given")
    if mesh.relayed:
        server = mesh.relay.status()["relay_server"]
        expected = {role.peer for role in (mesh.controller, *mesh.nodes)}
        assert set(server["reservations"]) == expected, server
        assert server["limits"]["bytes_per_second"] == 64 * 1024 * 1024, server
        assert server["limits"]["idle_timeout_ms"] == 60_000, server
        assert server["active_circuits"] > 0, server
        assert server["traffic"]["bytes_read"] > 0, server
        assert server["traffic"]["bytes_written"] > 0, server
        mesh.report.check("the relay reports its limits, reservations, and traffic")


def wind_down(mesh, service):
    session, caller = mesh.session, service.caller.instance
    session.command("stop", caller["id"])
    wait(lambda: terminal(mesh.client.root), "the end of the caller's VM", 60)
    copy_stopped(session, mesh.report.root, caller)
    wait(lambda: terminal(mesh.client.root), "the end of the copy's VM", 60)
    mesh.report.check("a file reaches a stopped guest over libp2p, which stays stopped")
    session.command("rm", caller["id"])
    session.command("workload", "rm", "peer-web")
    wait(lambda: terminal(mesh.worker.root), "the end of the service's VM", 60)
    mesh.report.check("removing the service ends its VM")
    if mesh.relayed:
        mesh.relay.stop()
        wait(
            lambda: mesh.proxy.inspect()["active_streams"] > 0,
            "a control request that waits for the lost relay",
            12,
        )
        mesh.proxy.stop(timeout=4)
        mesh.report.check("a proxy that lost its relay stops at once")


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument(
        "--relay", action="store_true", help="connect the nodes only through a relay"
    )
    args = parser.parse_args()
    reenter_namespace()
    # It keeps several guest images and the transfers of them.
    with suite(args, free_disk_gib=20, relayed=args.relay) as report:
        command("ip", "link", "set", "lo", "up")
        mesh = Mesh(args, report)
        mesh.configure()
        bring_up(mesh)
        job(mesh)
        service = Service(mesh)
        service.survives("controller", lambda: restart_controller(mesh))
        for role in (*mesh.nodes, *([mesh.relay] if mesh.relayed else [])):
            service.survives(role.name, lambda role=role: restart(mesh, role))
        replace_peer(mesh, service)
        paths(mesh)
        wind_down(mesh, service)
        report.succeed()


if __name__ == "__main__":
    main()
