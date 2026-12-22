#!/usr/bin/env python3
"""Exercise public egress, DNS, published ports, and their recovery in a disposable network.

With `--runtime docker` the instances are containers, which needs real root and a
Docker daemon; that mode also checks the container's namespace holder. With
`docker` and `gvisor`, a container and a VM also share a private service.
"""

import base64
import json
import socket
import struct
import subprocess
import sys
import uuid

import egress_services
from acceptance_arguments import suite_parser
from acceptance_http import available, fetch, unused_port
from acceptance_network import command, ready, reenter_namespace
from acceptance_process import kill, stop
from acceptance_process import process as alive
from acceptance_suite import suite
from cli_session import CliSession, vm_directory
from egress_services import DNS, ECHO_PORT, PAGE_PORT, PUBLIC
from host_prerequisites import jailed, prerequisites, runtime
from local_internet import World

# A public address that the suite's own namespace, the guests' node, has.
NODE = "93.184.216.35"
# The node rewrites it to a private one.
REWRITTEN = "93.184.216.36"
# The daemon's operator denies it.
OPERATOR_DENIED = "93.184.216.37"
PRIVATE = "10.0.0.1"
METADATA = "169.254.169.254"


def docker(*argv):
    return subprocess.run(
        ["docker", *argv], capture_output=True, text=True, check=True
    ).stdout


def holders(root):
    """The containers that hold networks for this state directory."""
    return docker(
        *("ps", "--all", "--format", "{{.Names}}"),
        *("--filter", "label=capsid.network"),
        *("--filter", f"label=capsid.root={root}"),
    ).split()


def holder_runs(name):
    return docker("inspect", "--format", "{{.State.Running}}", name).strip() == "true"


def links():
    return [link["ifname"] for link in json.loads(command("ip", "-json", "link"))]


class Lab:
    """A daemon whose guests reach the internet through a namespace that has
    public, private, and metadata addresses, all with the same page."""

    def __init__(self, args, report):
        self.report = report
        self.runtime = args.runtime
        # The page's requests at the internet, and at the node, which gets none.
        self.outside = report.directory / "http.jsonl"
        self.node = report.directory / "node-http.jsonl"
        assert links() == ["lo"]
        world = World(PUBLIC, REWRITTEN, OPERATOR_DENIED, DNS, PRIVATE, METADATA)
        report.defer(world.close)
        command("ip", "addr", "add", f"{NODE}/32", "dev", "lo")
        services = egress_services.__file__
        world.serve(
            report.directory / "internet.log", services, self.outside, "--names"
        )
        node = subprocess.Popen(
            [sys.executable, services, self.node], stdout=subprocess.PIPE
        )
        report.defer(node.stdout.close)
        report.defer(stop, node)
        ready(node)
        command(
            *("nft", "-f", "-"),
            input=f"""table ip fixture_dnat {{ chain prerouting {{
                type nat hook prerouting priority dstnat; policy accept;
                iifname "ce*" ip daddr {REWRITTEN} tcp dport {PAGE_PORT} dnat to {PRIVATE}
            }} }}""",
        )
        self.root = report.state()
        self.session = session = CliSession(
            args.capsid,
            self.root,
            report.directory,
            args.assets,
            daemon_args=(
                *("--dns-upstream", DNS, "--egress-deny", OPERATOR_DENIED),
                *(
                    ("--docker-socket", args.docker_socket)
                    if args.runtime == "docker"
                    else ()
                ),
            ),
            default_egress=None,
        )
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        addresses = (PUBLIC, REWRITTEN, OPERATOR_DENIED, PRIVATE, METADATA, NODE)
        for address in addresses:
            assert fetch(PAGE_PORT, "/control", address=address) == egress_services.PAGE
        self.outside.unlink()
        self.node.unlink()
        report.check("the page answers at every address before a guest asks")
        session.start()
        if self.runtime == "firecracker":
            session.import_image(args.layout, "hello")
        else:
            archive = args.layout.with_name(f"{args.layout.name}.oci.tar")
            session.import_image(archive, "hello", runtime=self.runtime)
            session.import_image(args.layout, "hello-vm")

    def arguments(self, name, *options, argv, egress="none", vm=False):
        """The arguments that run BusyBox with `argv` in a sandbox of the suite's
        runtime, or in a VM."""
        return (
            *("run", "-d", "--name", name, "--egress", egress),
            *("--runtime", "firecracker" if vm else self.runtime),
            *("--memory-mib", 128, "--writable-mib", 64, *options),
            *("--entrypoint", "/bin/busybox"),
            *("hello-vm" if vm else "hello", "--", *argv),
        )

    def run(self, name, *options, **choices):
        self.session.command(*self.arguments(name, *options, **choices))
        return self.session.inspect(name)

    def busybox(self, name, *argv, expected=0):
        return self.session.command(
            "exec", name, "--", "/bin/busybox", *argv, expected=expected
        )

    def page(self, name, host, path, *, port=PAGE_PORT, timeout=2, expected=0):
        """What a guest gets of the page at `host`."""
        return self.busybox(
            *(name, "wget", "-T", timeout, "-q", "-O", "-"),
            f"http://{host}:{port}/{path}",
            expected=expected,
        )

    def reaches(self, name, host, path):
        assert "CAPSID_PUBLIC" in self.page(name, host, path)

    def record(self, instance, name):
        path = self.root / "attempts" / instance["attempt"] / f"{name}.json"
        return json.loads(path.read_bytes())


def names(lab):
    """The guest's resolver, over UDP and TCP."""
    assert "nameserver 172.30.0.1" in lab.busybox("net", "cat", "/etc/resolv.conf")
    for host in (PUBLIC, "public.capsid.test"):
        lab.reaches("net", host, "allowed")
    lab.report.check("a guest reaches a page by its public address and by its name")
    echoed = lab.busybox(
        *("net", "sh", "-c"),
        f"echo capsid-udp | /bin/busybox nc -u -w 2 {PUBLIC} {ECHO_PORT}",
    )
    assert "capsid-udp" in echoed, echoed
    lab.report.check("a guest exchanges datagrams with a public address")
    question = b"\x06public\x06capsid\x04test\x00\x00\x01\x00\x01"
    query = struct.pack("!6H", 0x1234, 0x0100, 1, 0, 0, 0) + question
    data = base64.b64encode(struct.pack("!H", len(query)) + query).decode()
    reply = base64.b64decode(
        lab.busybox(
            *("net", "sh", "-c"),
            f"printf %s {data} | /bin/busybox base64 -d"
            " | /bin/busybox nc -w 2 172.30.0.1 53 | /bin/busybox base64",
        )
    )
    assert reply[2:4] == b"\x12\x34" and socket.inet_aton(PUBLIC) in reply, reply
    lab.report.check("the guest's resolver also answers over TCP")
    looked_up = lab.busybox("net", "nslookup", "private.capsid.test", "172.30.0.1")
    assert PRIVATE in looked_up, looked_up


def refusals(lab):
    # The node rewrites what arrives on a jailed attempt's veth; a confined
    # attempt's traffic leaves through pasta's own sockets and never crosses one.
    rewritten = (REWRITTEN,) if jailed() else ()
    denied = ("private.capsid.test", PRIVATE, METADATA, NODE, OPERATOR_DENIED)
    for host in (*denied, *rewritten):
        page = lab.page("net", host, "denied", timeout=1, expected=1)
        assert "CAPSID_PUBLIC" not in page, host
    lab.report.check(
        "a guest reaches no private, metadata, node, or denied address, also by name or rewrite"
    )


def recovery(lab, instance, launch, port):
    """The network survives the daemon, and a restart of the instance gets a new
    one."""
    session = lab.session
    lab.busybox("net", "sh", "-c", "echo published > /srv/index.html")
    assert fetch(port) == b"published\n"
    lab.report.check("a published port and exec work beside egress")
    before, lease = lab.record(instance, "status"), lab.record(instance, "network")
    session.crash_daemon()
    assert fetch(port) == b"published\n"
    session.start()
    lab.reaches("net", "public.capsid.test", "recovered")
    after = lab.record(instance, "status")
    assert before["runtime"] == after["runtime"]
    assert before["supervisor"] == after["supervisor"]
    assert lab.record(instance, "network") == lease
    session.command(*launch)
    assert session.inspect("net")["attempt"] == instance["attempt"]
    changed = ["none" if value == "public" else value for value in launch]
    session.refused(*changed, contains="different")
    lab.report.check("a daemon crash and a repeated request keep the network")

    session.command("stop", "net")
    if lab.runtime == "docker":
        session.wait(lambda: not any(map(holder_runs, holders(lab.root))))
    session.command("start", "net")
    session.wait(lambda: session.inspect("net")["observed"]["kind"] == "running")
    assert session.inspect("net")["attempt"] != instance["attempt"]
    assert fetch(port) == b"published\n"
    lab.reaches("net", "public.capsid.test", "restarted")
    lab.report.check("stop and start keep the files and give a new network")
    return lease


def isolated(lab):
    """A sandbox without egress has no interface at all."""
    instance = lab.run("isolated", argv=("sleep", 3600))
    if lab.runtime == "docker":
        container = f"capsid-{instance['id']}"
        mode = docker("inspect", "--format", "{{.HostConfig.NetworkMode}}", container)
        assert mode.strip() == "none", mode
        assert f"{container}-net" not in holders(lab.root)
    elif lab.runtime == "gvisor":
        spaces = lab.record(instance, "gvisor/bundle/config")["linux"]["namespaces"]
        assert {"type": "network"} in spaces, spaces
    else:
        machine = vm_directory(lab.root, instance["attempt"]) / "config.json"
        assert "network-interfaces" not in json.loads(machine.read_bytes())
    attempt = lab.root / "attempts" / instance["attempt"]
    assert not (attempt / "network.json").exists()
    lab.page("isolated", PUBLIC, "isolated", timeout=1, expected=1)
    lab.report.check("a sandbox with egress `none` has no network")


def orphan(lab):
    """A dead supervisor cannot enforce the network's lifetime, so the worker
    stops what it ran and keeps the outcome unknown."""
    session = lab.session
    instance = lab.run("orphan", argv=("sleep", 3600), egress="public")
    status, lease = lab.record(instance, "status"), lab.record(instance, "network")

    def outcome():
        seen = session.inspect("orphan")
        assert seen["attempt"] == instance["attempt"]
        return seen["observed"]["kind"]

    assert kill(status["supervisor"])
    session.wait(lambda: outcome() == "unknown")
    session.wait(lambda: not alive(lease["dns"]))
    if not jailed():
        session.wait(lambda: not alive(lease["uplink_helper"]))
    session.wait(lambda: not alive(status["runtime"]["process"]))
    assert outcome() == "unknown"
    session.command("stop", "orphan")
    session.command("rm", "orphan")
    lab.report.check(
        "losing its supervisor ends a sandbox and its resolver, and nothing starts it again"
    )


def private_service(lab):
    """A container's private service, reached from a container and from a VM."""
    session = lab.session
    network = session.json("network", "create", "app", "--service", "web:8080")
    address = network["services"][0]["address"]
    serve = (
        "mkdir -p /srv; echo capsid-private > /srv/index.html; "
        "exec /bin/busybox httpd -f -p 8080 -h /srv"
    )
    lab.run(
        *("web", "--network", "app", "--private-service", "web:8080"),
        argv=("sh", "-c", serve),
    )
    for name in ("container-client", "vm-client"):
        lab.run(
            *(name, "--network", "app", "--allow-service", "web:8080"),
            argv=("sleep", 3600),
            vm=name == "vm-client",
        )
        session.wait(
            lambda name=name: (
                "capsid-private"
                in lab.page(name, address, "", port=8080, expected=None)
            ),
            60,
        )
    lab.report.check("a container's private service answers a container and a VM")


def nothing_left(lab, port):
    session = lab.session
    for instance in session.json("ps"):
        session.command("stop", instance["id"])
        session.command("rm", instance["id"])
    available(port)
    tables = json.loads(command("nft", "-json", "list", "tables"))["nftables"]
    names = [row["table"]["name"] for row in tables if "table" in row]
    assert not any(name.startswith("capsid_") for name in names), names
    assert not any(name.startswith("ce") for name in links())
    if lab.runtime == "docker":
        assert holders(lab.root) == []
    lab.report.check("removal releases the interfaces, tables, resolvers, and port")
    assert not lab.node.exists(), lab.node.read_text()
    paths = {json.loads(row)["path"] for row in lab.outside.read_text().splitlines()}
    assert not paths & {"/denied", "/isolated"}, paths
    lab.report.check("no refused request arrived anywhere")


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "layout", "runtime", "docker-socket"
    ).parse_args()

    def missing():
        # A container's network namespace belongs to the host's user namespace,
        # which must own the interface that the supervisor moves into it.
        if args.runtime == "docker" and not jailed():
            return "--runtime docker needs real root, as in the test VM"
        return prerequisites() or runtime(args.runtime, args.docker_socket)

    reenter_namespace()
    with suite(args, requires=missing, runtime=args.runtime) as report:
        lab = Lab(args, report)
        port = unused_port()
        launch = lab.arguments(
            *("net", "--request-id", uuid.uuid4(), "-p", f"{port}:8080"),
            egress="public",
            # Not /tmp: gVisor mounts its own tmpfs over an empty /tmp, so
            # files there would not survive a stop and start.
            argv=(
                *("sh", "-c"),
                "mkdir -p /srv; exec /bin/busybox httpd -f -p 8080 -h /srv",
            ),
        )
        lab.session.command(*launch)
        instance = lab.session.inspect("net")
        assert instance["spec"]["egress"] == "public"
        names(lab)
        refusals(lab)
        lease = recovery(lab, instance, launch, port)
        second = lab.run("second", argv=("sleep", 3600), egress="public")
        # A jailed attempt takes its own /30 on the node; a confined one runs
        # its own pasta.
        uplink = "slot" if jailed() else "uplink_helper"
        assert lab.record(second, "network")[uplink] != lease[uplink]
        lab.reaches("second", "public.capsid.test", "second")
        report.check("two sandboxes with public egress have uplinks of their own")
        isolated(lab)
        orphan(lab)
        if args.runtime != "firecracker":
            private_service(lab)
        nothing_left(lab, port)
        report.succeed()


if __name__ == "__main__":
    main()
