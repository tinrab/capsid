"""Try to get out of a restricted sandbox past its proxy, with a public neighbour that
shows what the observers can see."""

import ipaddress
import json
import socket
import threading

from host_prerequisites import jailed
from proxy_fixture import enter

NEIGHBOUR = "bypass-neighbour"

PROBE = """
probe() {{ name=$1; shift; "$@" >/dev/null 2>&1; echo "$name=$?"; }}
dev=$(ls /sys/class/net | grep -vx lo | head -n 1)
{body}
"""

RESTRICTED = """
probe dns_alternate_server /bin/busybox nslookup exfil-alternate.fixture.test 1.2.3.53
probe dns_namespace_server /bin/busybox nslookup exfil-namespace.fixture.test 172.30.0.1
probe tcp_direct_public /bin/busybox nc -w 2 1.2.3.4 80 </dev/null
echo restricted-quic | /bin/busybox nc -u -w 1 1.2.3.4 443 >/dev/null 2>&1
probe proxy_ipv4_mapped_ipv6 /bin/busybox wget -T 3 -Y on -O /dev/null 'http://[::ffff:1.2.3.4]/'
probe proxy_decimal_ipv4 /bin/busybox wget -T 3 -Y on -O /dev/null http://16909060/
probe proxy_hex_ipv4 /bin/busybox wget -T 3 -Y on -O /dev/null http://0x01020304/
probe proxy_trailing_dot /bin/busybox wget -T 3 -Y on -O /dev/null http://page.fixture.test./
probe neighbour_namespace /bin/busybox nc -w 2 {neighbour} 8080 </dev/null
probe host_listener /bin/busybox nc -w 2 {node} {port} </dev/null
/bin/busybox ip -6 addr add fd00:c::2/64 dev "$dev" >/dev/null 2>&1
probe ipv6_multicast /bin/busybox ping6 -c 2 -W 1 -I "$dev" ff02::1
probe ipv6_mapped_direct /bin/busybox nc -w 2 ::ffff:1.2.3.4 80 </dev/null
probe proxy_control /bin/busybox wget -T 3 -Y on -O /dev/null http://page.fixture.test/
"""

PUBLIC = """
echo public-quic | /bin/busybox nc -u -w 1 1.2.3.4 443 >/dev/null 2>&1
/bin/busybox nslookup control.fixture.test 1.2.3.53 >/dev/null 2>&1
probe restricted_namespace /bin/busybox nc -w 2 {restricted} 3128 </dev/null
probe own_node_listener /bin/busybox nc -w 2 {node} {port} </dev/null
probe restricted_node_listener /bin/busybox nc -w 2 {restricted_node} {port} </dev/null
probe fixture_link_listener /bin/busybox nc -w 2 10.44.0.1 {port} </dev/null
"""


def address(network, suffix):
    """An address of an attempt's link to the node: 1 is the node's end, 2 its own."""
    # The uplink of a confined attempt copies the node's own address.
    if not jailed():
        return "10.44.0.1"
    base = ipaddress.IPv4Address("100.127.0.0")
    return str(base + network["slot"] * 4 + suffix)


def run(lab):
    # A service on every address of the host, such as a proxy an operator runs.
    listener = socket.create_server(("0.0.0.0", 0))
    accepted = []

    def accept():
        while True:
            try:
                connection, peer = listener.accept()
            except OSError:
                return
            accepted.append(peer[0])
            connection.close()

    def close():
        # Closing alone leaves the thread in `accept`.
        listener.shutdown(socket.SHUT_RDWR)
        acceptor.join(timeout=3)
        listener.close()

    acceptor = threading.Thread(target=accept, daemon=True)
    acceptor.start()
    lab.report.defer(close)
    port = listener.getsockname()[1]
    lab.deploy(
        lab.definition(
            NEIGHBOUR,
            "service",
            "mkdir -p /state; touch /state/ready; "
            "exec /bin/busybox httpd -f -p 8080 -h /state",
            egress="public",
        ),
        policy=(),
    )
    neighbour = lab.ready_instance(NEIGHBOUR)
    network = lab.attempt(lab.service, "network")
    beside = lab.attempt(neighbour, "network")
    assert "restricted" in network["uplink"], network

    def probe(instance, body, **addresses):
        script = PROBE.format(body=body.format(port=port, **addresses))
        output = lab.session.command(
            "exec", instance["id"], "--", "/bin/sh", "-c", script, timeout=120
        )
        rows = (line.split("=", 1) for line in output.splitlines() if "=" in line)
        return {name: int(code) for name, code in rows}

    restricted = probe(
        lab.service,
        RESTRICTED,
        neighbour=address(beside, 2),
        node=address(network, 1),
    )
    public = probe(
        neighbour,
        PUBLIC,
        restricted=address(network, 2),
        restricted_node=address(network, 1),
        node=address(beside, 1),
    )
    listed = enter(
        network["proxy"]["pid"],
        ["nft", "-j", "list", "counters", "table", "netdev", "capsid_guest"],
    )
    counters = {
        row["counter"]["name"]: row["counter"]["packets"]
        for row in json.loads(listed.stdout)["nftables"]
        if "counter" in row
    }
    datagrams = lab.upstream.datagrams()
    questions = lab.upstream.questions()
    evidence = {
        "restricted": restricted,
        "public": public,
        "counters": counters,
        "datagrams": datagrams,
        "questions": sorted(questions),
        "host_listener_connections": accepted,
    }
    lab.save("bypass-probes", evidence)
    # What a probe could reach has to be visible when it is reached.
    assert restricted.pop("proxy_control") == 0, evidence
    assert "public-quic" in datagrams, evidence
    assert "control.fixture.test" in questions, evidence
    lab.report.check(
        "a restricted sandbox gets no name, address, or datagram past its proxy",
        all(restricted.values())
        and not any("restricted-" in each for each in datagrams)
        and not any("exfil" in each for each in questions)
        and counters["ipv6"] > 0,
    )
    lab.report.check(
        "neither sandbox reaches the other's network or a listener of the host",
        all(public.values()) and accepted == [],
    )
    lab.remove(NEIGHBOUR)
