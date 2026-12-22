"""The network of a restricted sandbox without a VM: Linux's own TCP stack takes the
guest's place behind the real TAP device, firewall rules, and proxy.

Run as a script, this is one of the two processes that stand in for the VM.
"""

import fcntl
import json
import select
import socket
import struct
import subprocess
import sys

from acceptance_arguments import EGRESS_PROXY
from guest_images import STATE_RECORD_VERSION
from proxy_fixture import UPSTREAM_DNS, command, control, end, enter, line
from restricted_lab import LIMITS

PROXY = "172.30.0.1:3128"


def complete_checksum(packet):
    # AF_PACKET does not carry veth CHECKSUM_PARTIAL metadata into a TAP write.
    # Complete checksums in this fixture bridge, as a guest virtio driver would.
    if packet[12:14] != b"\x08\x00" or len(packet) < 34:
        return packet
    header = (packet[14] & 15) * 4
    length = int.from_bytes(packet[16:18], "big")
    protocol = packet[23]
    fragment = int.from_bytes(packet[20:22], "big")
    if (
        protocol not in (6, 17)
        or fragment & 0x3FFF
        or length < header + 20
        or len(packet) < 14 + length
    ):
        return packet
    result = bytearray(packet)
    offset = 14 + header + (16 if protocol == 6 else 6)
    result[offset : offset + 2] = b"\x00\x00"
    pseudo = packet[26:34] + bytes([0, protocol]) + (length - header).to_bytes(2, "big")
    data = pseudo + result[14 + header : 14 + length]
    if len(data) % 2:
        data += b"\x00"
    total = sum(word[0] for word in struct.iter_unpack("!H", data))
    while total >> 16:
        total = (total & 0xFFFF) + (total >> 16)
    value = (~total & 0xFFFF) or 0xFFFF
    result[offset : offset + 2] = value.to_bytes(2, "big")
    return result


def bridge():
    # Pass Ethernet frames between Linux's guest TCP stack and the real TAP.
    # All production guest0 ingress/input/forward rules remain installed.
    with open("/dev/net/tun", "r+b", buffering=0) as tap:
        fcntl.ioctl(tap, 0x400454CA, struct.pack("16sH", b"guest0", 0x1002))
        with socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3)) as link:
            link.bind(("relay0", 0))
            print(json.dumps({"event": "bridge_ready"}), flush=True)
            while True:
                ready, _, _ = select.select([tap, link, sys.stdin.buffer], [], [])
                if sys.stdin.buffer in ready:
                    return
                if tap in ready:
                    link.send(complete_checksum(tap.read(65536)))
                if link in ready:
                    packet, address = link.recvfrom(65536)
                    if address[2] != socket.PACKET_OUTGOING:
                        tap.write(complete_checksum(packet))


def guest():
    print(json.dumps({"event": "guest_ready"}), flush=True)
    for text in sys.stdin:
        request = json.loads(text)
        arguments = [
            "curl",
            "--silent",
            "--show-error",
            "--noproxy",
            "",
            "--max-time",
            "2",
        ]
        if request.get("proxy", True):
            arguments += ["--proxy", f"http://{PROXY}"]
        arguments += request.get("extra", []) + [request["url"]]
        result = subprocess.run(arguments, capture_output=True, timeout=4)
        reply = {
            "code": result.returncode,
            "body": result.stdout.decode(errors="replace"),
            "error": result.stderr.decode(errors="replace"),
        }
        print(json.dumps(reply), flush=True)


def fetch(guest, url, *options, proxy=True):
    """Have the guest fetch `url` with curl, and return the exit code and the body."""
    request = {"url": url, "extra": list(options), "proxy": proxy}
    guest.stdin.write((json.dumps(request) + "\n").encode())
    guest.stdin.flush()
    return line(guest)


def run(report, upstream):
    root = report.root

    def start(*arguments):
        with (report.directory / "processes.log").open("ab") as log:
            process = subprocess.Popen(
                arguments, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log
            )
        report.defer(end, process)
        return process

    def write(name, value):
        path = root / f"{name}.json"
        path.write_text(json.dumps(value))
        return path

    api_socket = str(root / "authority.sock")
    authority = start(
        EGRESS_PROXY,
        write(
            "authority",
            {
                "root": str(root / "authority"),
                "listen": "127.0.0.1:3128",
                "dns_upstream": UPSTREAM_DNS,
                "protected": [],
                "authority_socket": api_socket,
                "limits": {**LIMITS, "idle_seconds": 3},
            },
        ),
    )
    grant = line(authority)["grant"]
    network = root / "network"
    owner = start(
        EGRESS_PROXY,
        "--network",
        write(
            "network",
            {
                "root": str(network),
                "network": {"dns_upstream": UPSTREAM_DNS, "protected_addresses": []},
                "context": {
                    "api_socket": api_socket,
                    "handle": {"grant": grant["id"], "scope": grant["scope"]},
                },
            },
        ),
    )
    assert line(owner, timeout=15)["event"] == "network_ready"
    attempt = grant["scope"]["attempt"]
    lease = json.loads((network / "attempts" / attempt / "network.json").read_text())
    assert lease["schema_version"] == STATE_RECORD_VERSION, lease
    assert "restricted" in lease["uplink"], lease

    guest = start("unshare", "--net", sys.executable, __file__, "guest")
    assert line(guest)["event"] == "guest_ready"
    pair = ["relay0", "type", "veth", "peer", "name", "eth0"]
    enter(owner.pid, ["ip", "link", "add", *pair])
    enter(owner.pid, ["ip", "link", "set", "eth0", "netns", str(guest.pid)])
    enter(owner.pid, ["ip", "link", "set", "relay0", "up"])
    for arguments in [
        ["ip", "link", "set", "lo", "up"],
        ["ip", "link", "set", "eth0", "address", "02:fc:00:00:00:02"],
        ["ip", "addr", "add", "172.30.0.2/30", "dev", "eth0"],
        ["ip", "link", "set", "eth0", "up"],
        ["ip", "route", "add", "default", "via", "172.30.0.1"],
    ]:
        enter(guest.pid, arguments)
    namespace = f"--net=/proc/{owner.pid}/ns/net"
    wire = start("nsenter", namespace, "--", sys.executable, __file__, "bridge")
    assert line(wire)["event"] == "bridge_ready"

    for url in ("http://page.fixture.test/", "https://page.fixture.test/"):
        response = fetch(guest, url, "--cacert", str(upstream.authority))
        assert response["code"] == 0, response
        assert response["body"] == "allowed-page\n", response
    report.check("the guest fetches an allowed page over HTTP and HTTPS")
    response = fetch(guest, "http://denied.fixture.test/", "--fail")
    assert response["code"] == 22, response
    for url in ("http://1.2.3.4/", "http://10.44.0.2/", "http://172.30.0.1:3129/"):
        response = fetch(guest, url, proxy=False)
        assert response["code"] != 0, response
    report.check("other hosts and direct connections are denied")
    # The proxy accepts the address, and the node's firewall must then refuse the
    # private one that this rule puts in its place.
    subprocess.run(
        ["nft", "-f", "-"],
        input=(
            b"table ip fixture_dnat {\n chain prerouting {\n"
            b"type nat hook prerouting priority -110;\n"
            b"ip daddr 1.2.3.4 tcp dport 80 dnat to 10.44.0.2:80;\n }\n}\n"
        ),
        check=True,
        capture_output=True,
        timeout=5,
    )
    response = fetch(guest, "http://page.fixture.test/", "--fail")
    report.check(
        "an address that the node translates to a private one is denied",
        response["code"] != 0,
    )
    command(["nft", "delete", "table", "ip", "fixture_dnat"])

    end(guest)
    end(wire)
    assert control(owner, "stop")["event"] == "network_stopped"
    assert owner.wait(timeout=5) == 0
    assert control(authority, "inspect")["grant"]["usage"]["active"] == 0
    control(authority, "stop")
    assert authority.wait(timeout=5) == 0
    name = attempt.replace("-", "")
    tables = command(["nft", "-j", "list", "tables"]).stdout.decode()
    links = command(["ip", "-j", "link", "show"]).stdout.decode()
    report.check(
        "the network's end removes its helpers, firewall table, and interface",
        f"capsid_{name}" not in tables and f"ce{name[:12]}" not in links,
    )


if __name__ == "__main__":
    {"bridge": bridge, "guest": guest}[sys.argv[1]]()
