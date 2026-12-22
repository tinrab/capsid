#!/usr/bin/env python3
"""Exercise private DNS, TCP authorization, PostgreSQL, and cleanup in real VMs.

With a fault-injection binary, supervisors also die during the network's setup.
"""

import http.client
import json
import socket
import subprocess
import uuid
from concurrent.futures import ThreadPoolExecutor

from acceptance_arguments import POSTGRES_LAYOUT, PRIVATE_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_network import command, links, reenter_namespace
from acceptance_process import kill, process
from acceptance_suite import suite
from cli_session import FAILURE, CliSession, fault_injection, vm_directory
from guest_channel import receive, send
from host_prerequisites import jailed
from manifest import write_manifest
from node_observer import NodeObserver
from private_fixture import PROBE, ROW, PrivateGuests

GUEST_MAC = "02:fc:00:00:00:02"
GATEWAY = "172.30.0.1"
SERVICES = "198.19.0.0/16"


class Lab:
    """One daemon with the network `app`, in a namespace without a way out."""

    def __init__(self, args, report):
        self.report = report
        self.root = report.state()
        assert links().keys() == {"lo"}
        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=0")
        self.session = session = CliSession(
            args.capsid, self.root, report.directory, args.assets
        )
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        report.defer(session.release_faults)
        session.start()
        assert "private_networks" in session.json("node", "inspect")["capabilities"]
        self.guests = PrivateGuests(session, args)
        self.port = unused_port()
        self.catalogue()

    def catalogue(self):
        session = self.session
        create = (
            *("network", "create", "app", "--request-id", uuid.uuid4()),
            *("--service", "db:5432", "--service", "db:5433"),
            *("--service", "web:8080"),
        )
        self.network = session.json(*create)
        assert session.json(*create) == self.network
        inspected = session.json("network", "inspect", "app")
        assert inspected == {"network": self.network, "members": []}
        assert session.json("network", "ls") == [self.network]
        self.address = self.network["services"][0]["address"]
        self.report.check("repeating the creation of a network returns the same one")

    def record(self, instance, name):
        path = self.root / "attempts" / instance["attempt"] / f"{name}.json"
        return json.loads(path.read_bytes())

    def query(self):
        """The status and the body that the published port of `api` answers with,
        after it asked `db`."""
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            connection.request("GET", "/query")
            response = connection.getresponse()
            return response.status, response.read().decode()
        finally:
            connection.close()

    def answers(self):
        """Wait until `api` reads its row from `db` again."""
        self.session.wait(lambda: self.query() == (200, ROW), 30)

    def accepts(self, instance, port):
        """Whether the worker's gateway takes a call of `instance`'s attempt."""
        with socket.socket(socket.AF_UNIX) as stream:
            stream.settimeout(10)
            stream.connect(str(self.root / "private.sock"))
            source = {
                "instance": instance["id"],
                "attempt": instance["attempt"],
                "address": self.address,
                "port": port,
            }
            send(stream, source)
            try:
                return receive(stream)["accepted"]
            except ConnectionError:
                return False


def setup_crash(lab, point):
    """The supervisor dies at a step of its network's setup."""
    session = lab.session
    flag = session.pause(point)
    name = point.replace("_", "-")
    argv = [
        *(session.capsid, "--socket", session.socket_path, "run", "-d"),
        *("--name", name, "--network", "app", "--egress", "none"),
        *("--memory-mib", "256", "--writable-mib", "64"),
        *("--entrypoint", "/bin/sleep", "api", "--", "3600"),
    ]
    with (lab.report.directory / f"{name}.log").open("wb") as log:
        client = subprocess.Popen(
            argv, stdout=log, stderr=subprocess.STDOUT, env=session.environment
        )
    try:
        session.reached(flag, 15)
        reached = json.loads(flag.with_suffix(".reached").read_bytes())
        lease = lab.record(reached, "network")
        assert lab.record(reached, "status")["runtime"]["kind"] == "not_started"
        assert kill(reached["process"])
        flag.unlink()
        lab.guests.remove(name)
        helpers = [lease.get(key) for key in ("dns", "gateway", "uplink_helper")]
        owned = [lease["supervisor"], *filter(None, helpers)]
        session.wait(lambda: not any(map(process, owned)))
        # A confined attempt reserves nothing on the node.
        if jailed():
            with socket.socket(socket.AF_UNIX) as reservation:
                reservation.bind(f"\0capsid-egress-slot-{lease['slot']}")
    finally:
        flag.unlink(missing_ok=True)
        client.wait(timeout=10)
    lab.report.check(f"a supervisor lost at {point} leaves nothing behind")


def database(lab):
    """`api` reaches `db` by its name, as long as `db` is ready."""
    session, guests = lab.session, lab.guests
    isolated = guests.idle("isolated", network=None)
    machine = vm_directory(lab.root, isolated["attempt"]) / "config.json"
    lab.report.check(
        "a VM without networks has no interface",
        "network-interfaces" not in json.loads(machine.read_bytes()),
    )
    db = guests.database()
    assert db["spec"].get("published_ports", []) == []
    lab.api = guests.program(
        *("api", "--allow-service", "db:5432", "--allow-service", "web:8080"),
        *("-p", f"{lab.port}:8080"),
        argv=["serve", "db:5432"],
    )
    assert guests.probe("api", "resolve", "db:5432").strip() == lab.address
    guests.refused("api", "query", f"{lab.address}:5432")
    guests.set_ready(True)
    lab.answers()
    rows = session.command(
        *("exec", "db", "--", "psql", "-U", "capsid", "-At"),
        *("-c", "SELECT id FROM records"),
    )
    lab.report.check(
        "a server writes and reads a private database by its name", rows == ROW
    )
    guests.set_ready(False)
    guests.refused("api", "query", f"{lab.address}:5432")
    guests.set_ready(True)
    lab.answers()
    lab.report.check("a backend takes connections only while it is ready")


def policy(lab):
    session, guests, address = lab.session, lab.guests, lab.address
    assert guests.probe("api", "query", f"{address}:5432") == ROW
    guests.refused("api", "query", f"{address}:5433")
    lab.report.check(
        "the address of a service takes only the ports a caller may use",
        lab.accepts(lab.api, 5432) and not lab.accepts(lab.api, 5433),
    )
    guests.idle("outsider")
    guests.refused("outsider", "resolve", "db:5432")
    guests.refused("outsider", "query", f"{address}:5432")
    guests.refused("isolated", "query", f"{address}:5432")
    lab.report.check("neither membership nor the address gives access to a service")
    other = session.json("network", "create", "other", "--service", "db:5432")
    guests.idle("other", "--allow-service", "db:5432", network="other")
    resolved = guests.probe("other", "resolve", "db:5432").strip()
    assert resolved == other["services"][0]["address"]
    guests.refused("other", "query", f"{address}:5432")
    lab.report.check("a service of the same name in another network is another one")
    guests.callers()
    session.command(
        *("run", "--name", "bad", "--network", "rules"),
        *("--allow-caller", "instance/allowed", "api"),
        expected=FAILURE,
    )
    lab.report.check("a backend admits only the callers it lists")
    # The test VM has 8 CPUs; free these before the next instances.
    guests.remove("gate", "allowed", "refused")


def http_rules(lab):
    session, guests = lab.session, lab.guests
    session.command("network", "create", "filtered", "--service", "api:8080")
    guests.program(
        *("reflector", "--private-service", "api:8080"),
        *("--http-rule", "api:8080 GET /v1/*"),
        *("--http-rule", "api:8080 /admin/* instance/trusted"),
        argv=["reflect"],
        network="filtered",
    )
    for name in ("client", "trusted"):
        guests.idle(name, "--allow-service", "api:8080", network="filtered")
    # The backend sees the normalized path and the caller its host named, never
    # the forged header the caller sent.
    for caller, method, path, reply in (
        ("client", "GET", "/v1/orders", "200 GET /v1/orders instance/client"),
        ("client", "GET", "/v1/%7Euser", "200 GET /v1/~user instance/client"),
        ("client", "POST", "/v1/orders", "403 "),
        ("client", "GET", "/admin/users", "403 "),
        (
            "trusted",
            "DELETE",
            "/admin/users",
            "200 DELETE /admin/users instance/trusted",
        ),
        ("client", "GET", "/v1/%2e%2e/admin", "400 "),
        ("client", "GET", "/v1//x", "400 "),
        ("client", "GET", "/v1/%2fadmin", "400 "),
    ):
        answer = guests.request(caller, method, path)
        exact = reply.startswith("200 ")
        assert answer == reply if exact else answer.startswith(reply), (path, answer)
    lab.report.check(
        "HTTP rules admit by path, method, and caller, and the backend learns the caller"
    )
    guests.remove("reflector", "client", "trusted")
    session.command("network", "rm", "filtered")


def spoofing(lab):
    """A guest that changes its own addresses gets nothing through."""
    guests = lab.guests

    def tool(*argv):
        return lab.session.command("exec", "api", "--", "/bin/busybox", *argv)

    for address in ("1.1.1.1:80", "169.254.169.254:80", "10.0.0.1:80", f"{GATEWAY}:22"):
        guests.refused("api", "connect", address)
    lab.report.check(
        "a private network leads to no internet, metadata, or host",
        "default" not in tool("ip", "route"),
    )

    tool("ip", "link", "set", "eth0", "address", "02:fc:00:00:00:03")
    guests.refused("api", "query", f"{lab.address}:5432")
    tool("ip", "link", "set", "eth0", "address", GUEST_MAC)
    lab.answers()

    def readdress(old, new):
        tool("ip", "addr", "del", old, "dev", "eth0")
        tool("ip", "addr", "add", new, "dev", "eth0")
        tool("ip", "route", "replace", SERVICES, "via", GATEWAY, "dev", "eth0")

    readdress("172.30.0.2/30", "172.30.0.6/29")
    tool("arp", "-i", "eth0", "-s", GATEWAY, "02:fc:00:00:00:01")
    guests.refused("api", "query", f"{lab.address}:5432")
    readdress("172.30.0.6/29", "172.30.0.2/30")
    supervisor = lab.record(lab.api, "status")["supervisor"]["pid"]
    for counter in ("source_ip", "source_mac"):
        listed = json.loads(
            command(
                *("nsenter", f"--net=/proc/{supervisor}/ns/net", "nft", "-j"),
                *("list", "counter", "netdev", "capsid_guest", counter),
            )
        )
        counted = [row["counter"] for row in listed["nftables"] if "counter" in row]
        assert any(value["packets"] > 0 for value in counted), listed
    lab.answers()
    lab.report.check("the host drops and counts packets with a forged source")


def replacement(lab):
    """The network outlives its backends, the daemon, and its callers."""
    session, guests, api = lab.session, lab.guests, lab.api
    session.command("network", "rm", "app", expected=FAILURE)
    session.command("stop", "db")
    guests.refused("api", "query", f"{lab.address}:5432")
    session.command("start", "db")
    db = guests.running("db")
    lab.answers()
    lab.report.check(
        "a restarted backend keeps the address of its service",
        guests.probe("api", "resolve", "db:5432").strip() == lab.address,
    )

    caller, backend = guests.member("app", "api"), guests.member("app", "db")
    assert caller["instance"] == api["id"] and caller["active"], caller
    assert backend["instance"] == db["id"] and backend["ready"], backend
    connection = caller["connections"][0]
    assert connection["ready_backends"] == [db["id"]], connection
    assert connection["denial"] is None, connection
    assert guests.member("app", "outsider")["denial"] == "no_service_permission"
    lab.report.check("inspecting a network names its members and what they reach")

    session.crash_daemon()
    lease, status = lab.record(db, "network"), lab.record(db, "status")
    kept = [status["supervisor"], status["runtime"]["process"]]
    assert all(map(process, [*kept, lease["dns"], lease["gateway"]]))
    assert lab.query()[0] == 503
    session.start()
    lab.answers()
    assert session.inspect("api")["attempt"] == api["attempt"]
    assert session.inspect("db")["attempt"] == db["attempt"]
    assert guests.probe("api", "resolve", "db:5432").strip() == lab.address
    lab.report.check("a daemon that starts again takes over the networks of its guests")

    session.command("stop", "api")
    session.command("start", "api")
    restarted = guests.running("api")
    assert restarted["attempt"] != api["attempt"]
    assert restarted["spec"]["private_network"] == api["spec"]["private_network"]
    assert not lab.accepts(api, 5432)
    lab.answers()
    lab.report.check(
        "a restarted caller keeps its permissions, and its old attempt none"
    )
    guests.saturate("api")
    lab.report.check("a backend at its connection limit recovers once callers close")


def declared(lab):
    """A service and a job that call `db`; `api` calls the service."""
    session, guests = lab.session, lab.guests
    spec = {
        "name": "private-client",
        "kind": "service",
        "image": "api",
        "entrypoint": PROBE,
        "argv": ["serve", "db:5432"],
        "egress": "none",
        "readiness": {"kind": "http", "port": 8080, "path": "/query"},
        "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        "private_network": {
            "network": lab.network["id"],
            "provide": ["web:8080"],
            "allow": ["db:5432"],
        },
    }
    manifest = write_manifest(lab.root, spec)
    deploy = ("deploy", manifest, "--request-id", uuid.uuid4())
    first = session.json(*deploy)
    assert session.json(*deploy)["workload"]["id"] == first["workload"]["id"]

    def client(but=None):
        """The service's instance once it runs, unless it is attempt `but`."""

        def inspect():
            instance = session.json("workload", "inspect", "private-client")["instance"]
            if instance and instance["observed"]["kind"] == "running":
                return instance if instance["attempt"] != but else None
            return None

        instance = session.wait(inspect, 30)
        assert guests.probe(instance["id"], "query", "db:5432") == ROW
        assert guests.probe("api", "http", "web:8080") == ROW
        return instance

    before = client()
    spec["resources"]["memory_mib"] = 257
    session.command("deploy", write_manifest(lab.root, spec))
    client(but=before["attempt"])
    session.command("workload", "rm", "private-client")
    del spec["readiness"], spec["private_network"]["provide"]
    spec |= {"kind": "job", "argv": ["query", "db:5432"]}
    session.command("deploy", write_manifest(lab.root, spec))
    finished = session.json("workload", "wait", "private-client")
    assert finished["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
    session.command("workload", "rm", "private-client")
    lab.report.check(
        "the replicas of a service and a job reach the network they declare"
    )


def ordinals(lab):
    session, guests = lab.session, lab.guests
    named = session.json(
        *("network", "create", "named", "--service", "echo:8080"),
        *("--ordinals", "echo=2"),
    )
    service = named["services"][0]
    assert len(service["ordinals"]) == 2, named
    spec = {
        "name": "named",
        "kind": "service",
        "image": "api",
        "replicas": 2,
        "entrypoint": PROBE,
        "argv": ["echo", "CAPSID_REPLICA_ORDINAL"],
        "egress": "none",
        "events": ["workload"],
        "readiness": {"kind": "http", "port": 8080, "path": "/query"},
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
        "private_network": {
            "network": named["id"],
            "provide": ["echo:8080"],
            "allow": ["echo:8080"],
        },
    }
    deployed = session.json("deploy", write_manifest(lab.root, spec))
    caller = deployed["replicas"][0]["instance"]["id"]
    for ordinal, address in enumerate(service["ordinals"]):
        name = f"{ordinal}.echo:8080"
        assert guests.probe(caller, "resolve", name).strip() == address
        for _ in range(4):
            answer = guests.probe(caller, "http", name)
            assert answer == f"{ordinal}\n", answer
    answers = {guests.probe(caller, "http", "echo:8080") for _ in range(16)}
    assert answers == {"0\n", "1\n"}, answers
    lab.report.check("an ordinal name reaches only the replica with that ordinal")
    discovery(lab, caller, service)
    session.command("workload", "rm", "named")
    session.command("network", "rm", "named")


def discovery(lab, caller, service):
    """What the guest API tells a replica of the service `echo`."""

    def api(path):
        status, _, body = lab.guests.probe(caller, "api", path).partition(" ")
        return int(status), json.loads(body or "null")

    records = lab.guests.probe(caller, "srv", "_echo._tcp.echo").split("\n")
    assert records[:2] == ["0.echo 8080", "1.echo 8080"], records
    status, view = api("/services/echo")
    assert status == 200, view
    assert view["address"] == service["address"], view
    assert (view["ports"], view["ready"]) == ([8080], 2), view
    assert [ordinal["ready"] for ordinal in view["ordinals"]] == [True, True], view
    assert api("/services/absent")[0] == 404
    status, page = api("/events?kinds=workload,instance")
    assert status == 200 and page["events"], page
    assert {event["kind"] for event in page["events"]} == {"workload"}, page
    # A read past the end waits for the next commit; scaling down to one replica
    # changes the ready set the waiting caller sees.
    with ThreadPoolExecutor(1) as pool:
        waiting = pool.submit(
            api, f"/services/echo?after={view['version']}&wait_ms=30000"
        )
        lab.session.command("scale", "named", "--replicas", "1")
        status, changed = waiting.result(timeout=60)
    assert status == 200, changed
    assert changed["version"] != view["version"], changed
    assert changed["ready"] == 1, changed
    lab.report.check("a guest discovers its services and reads its project's events")


def with_public_egress(lab):
    command("ip", "link", "add", "wan0", "type", "dummy")
    command("ip", "addr", "add", "192.0.2.1/24", "dev", "wan0")
    command("ip", "link", "set", "wan0", "up")
    command("ip", "route", "add", "default", "via", "192.0.2.254")
    command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
    lab.guests.idle("both", "--allow-service", "db:5432", egress="public")
    assert lab.guests.probe("both", "query", "db:5432") == ROW
    lab.guests.remove("both")
    command("ip", "link", "del", "wan0")
    lab.report.check("a sandbox with public egress also reaches private services")


def shared(lab):
    """A network in a project below imports the shared `db` and reaches it at an
    address of its own; `web` stays unshared."""
    session = lab.session
    session.command("project", "create", "default/below")
    below = ("--project", "default/below")
    session.command("image", "share", "api", "--with", "subtree")
    share = ("network", "share", "app", "--service", "db", "--with")
    session.command(*share, "subtree")
    create = (*below, "network", "create", "mine", "--import")
    session.refused(*create, "app/web", contains="app/web")
    mine = session.json(*create, "app/db")["services"]
    assert [service["name"] for service in mine] == ["db"], mine
    assert mine[0]["source"]["network"] == lab.network["id"], mine
    session.command(
        *(*below, "run", "-d", "--name", "importer", "--network", "mine"),
        *("--memory-mib", 256, "--writable-mib", 128, "--egress", "none"),
        *("--allow-service", "db:5432", "--entrypoint", "/bin/sleep"),
        *("api", "--", 3600),
    )

    def running():
        importer = session.json(*below, "inspect", "importer")
        return importer["observed"]["kind"] == "running"

    def probe(mode, expected=0):
        return session.command(
            *(*below, "exec", "importer", "--", PROBE, mode, "db:5432"),
            expected=expected,
        )

    session.wait(running, 30)
    assert probe("resolve").strip() == mine[0]["address"]
    assert probe("query") == ROW
    session.refused(
        "network", "rm", "app", contains="networks below import its services"
    )
    session.command(*share, "none")
    session.wait(lambda: probe("query", expected=None) != ROW, 30)
    session.command(*below, "stop", "importer")
    session.command(*below, "rm", "importer")
    session.command(*below, "network", "rm", "mine")
    session.command("project", "rm", "default/below")
    lab.report.check("a network below reaches a shared service at its own address")


def cleanup(lab):
    session = lab.session
    lab.guests.remove_all("app", "other", "rules")
    renewed = session.json("network", "create", "app", "--service", "db:5432")
    assert renewed["id"] != lab.network["id"]
    # Each network numbers its own services, so the address comes back; the
    # service behind it is a new one.
    service = renewed["services"][0]
    assert service["address"] == lab.address
    assert service["id"] != lab.network["services"][0]["id"]
    session.command("network", "rm", "app")
    lab.report.check("a new network of an old name is another one")
    session.wait(
        lambda: (
            links().keys() == {"lo"} and not command("nft", "list", "tables").strip()
        )
    )
    lab.report.check("the node has no interface or table of a removed network")


def main():
    args = suite_parser(
        __doc__,
        "capsid",
        "assets",
        layout=PRIVATE_LAYOUT,
        postgres_layout=POSTGRES_LAYOUT,
    ).parse_args()
    reenter_namespace()
    with suite(args, jailed=jailed()) as report:
        lab = Lab(args, report)
        if fault_injection(args.capsid):
            for point in (
                "network_namespace",
                "network_instance_policy",
                "network_gateway_ready",
            ):
                setup_crash(lab, point)
        for part in (
            database,
            policy,
            http_rules,
            spoofing,
            replacement,
            declared,
            ordinals,
            with_public_egress,
            shared,
            cleanup,
        ):
            part(lab)
        report.succeed()


if __name__ == "__main__":
    main()
