"""Protect a newly configured public peer address for an already running guest."""

import http.client
import json
import subprocess
import uuid

from acceptance_http import unused_port
from host_prerequisites import jailed


def node_table(attempt, target):
    """An attempt's table on the node, which must keep its guest from `target`."""
    table = "capsid_" + attempt.replace("-", "")
    kernel = json.loads(
        subprocess.run(
            ["nft", "-json", "list", "table", "inet", table],
            capture_output=True,
            check=True,
            timeout=10,
        ).stdout
    )
    elements = next(
        row["set"]["elem"]
        for row in kernel["nftables"]
        if row.get("set", {}).get("name") == "protected4"
    )
    assert target in elements, kernel
    assert any(
        any(
            expr.get("match", {}).get("left", {}).get("meta", {}).get("key")
            == "oifname"
            for expr in row.get("rule", {}).get("expr", [])
        )
        and any(
            expr.get("match", {}).get("left", {}).get("payload", {}).get("field")
            == "saddr"
            and expr["match"].get("right") == "@protected4"
            for expr in row.get("rule", {}).get("expr", [])
        )
        for row in kernel["nftables"]
    ), kernel
    return kernel


def run(session, root, report, instance, definition):
    def command(*args):
        return session.json(*args)

    published_port = unused_port()
    command(
        "deploy",
        definition(
            "protected-public",
            "service",
            "mkdir -p /state; echo PUBLIC-MANAGEMENT > /state/index.html; "
            "echo PUBLIC-READY; touch /state/ready; "
            "exec /bin/busybox httpd -f -p 8080 -h /state",
            egress="public",
            publish=[f"127.0.0.1:{published_port}:8080"],
        ),
        "--detach",
        "--request-id",
        str(uuid.uuid4()),
    )

    def public_ready():
        value = command("workload", "inspect", "protected-public").get("instance")
        return value if value and value["observed"].get("application_ready") else None

    public = session.wait(public_ready, timeout=120)

    def publication():
        connection = http.client.HTTPConnection("127.0.0.1", published_port, timeout=3)
        try:
            connection.request("GET", "/")
            response = connection.getresponse()
            content = response.read(65536)
            assert response.status == 200, content
            return content
        finally:
            connection.close()

    # Instance readiness precedes the publisher's acknowledgement of its route.
    session.wait(lambda: b"PUBLIC-MANAGEMENT" in publication(), timeout=30)
    direct = (
        "exec",
        public["id"],
        "--",
        "/bin/busybox",
        "wget",
        "-T",
        "3",
        "-Y",
        "off",
        "-O",
        "-",
        "http://1.2.3.4/",
    )
    assert "allowed-page" in session.command(*direct)
    public_lease_path = session.root / "attempts" / public["attempt"] / "network.json"
    original_public_lease = json.loads(public_lease_path.read_text())

    target = "1.2.3.4"
    fetch = (
        "exec",
        instance["id"],
        "--",
        "/bin/busybox",
        "wget",
        "-T",
        "3",
        "-Y",
        "on",
        "-O",
        "-",
        "http://page.fixture.test/",
    )
    assert "allowed-page" in session.command(*fetch)
    lease_path = session.root / "attempts" / instance["attempt"] / "network.json"
    original_lease = json.loads(lease_path.read_text())
    before = json.loads((session.root / "network-protected.json").read_text())
    assert target not in before["addresses"]
    initialized = subprocess.run(
        [
            session.capsid,
            "--json",
            "peer",
            "init",
            "--state-dir",
            root / "protected-peer",
        ],
        capture_output=True,
        check=True,
        timeout=10,
        env=session.environment,
    )
    remote = json.loads(initialized.stdout)["peer"]
    profile = {
        "network": "protected-endpoint",
        "listen": [f"/ip4/127.0.0.1/tcp/{unused_port()}"],
        "advertise": [],
        "peers": [
            {
                "id": remote,
                "addresses": [f"/ip4/{target}/tcp/1/p2p/{remote}"],
                "protocols": [],
                "gossip": False,
            }
        ],
        "protocols": [],
        "topics": [],
        "relays": [],
        "relay_server": None,
        "limits": {},
    }
    path = root / "protected-peer-profile.json"
    path.write_text(json.dumps(profile))
    command(
        "cluster",
        "init",
        "--endpoint",
        f"127.0.0.1:{unused_port()}",
        "--peer-config",
        path,
        "--control-transport",
        "tcp",
    )
    after = json.loads((session.root / "network-protected.json").read_text())
    assert target in after["addresses"]
    attempt = instance["attempt"]
    # A confined node has no table of its own: a running guest keeps the protected
    # addresses it started with, and only the proxy sees new ones.
    kernel = node_table(attempt, target) if jailed() else None

    # Opening the cluster made the worker reconnect, and its gateway answers 503
    # until it can ask the controller again.
    def answered():
        denied = session.execute(*fetch, expected=1)
        return None if "503" in denied.stderr else denied

    denied = session.wait(answered, 30, 0.5)
    assert "403" in denied.stderr, denied.stderr
    assert "allowed-page" in session.command(
        "exec", instance["id"], "--", "/bin/cat", "/state/result"
    )
    direct_after = session.execute(*direct, expected=1 if jailed() else 0)
    assert ("allowed-page" in direct_after.stdout) == (not jailed())
    assert b"PUBLIC-MANAGEMENT" in publication()
    assert "PUBLIC-READY" in session.command("logs", public["id"])
    copied = report / "protected-public-result"
    session.command("cp", f"{public['id']}:/state/index.html", copied)
    assert b"PUBLIC-MANAGEMENT" in copied.read_bytes()
    public_lease = json.loads(public_lease_path.read_text())
    assert public_lease["supervisor"] == original_public_lease["supervisor"]
    assert command("inspect", public["id"])["attempt"] == public["attempt"]
    status = command("egress", "status", instance["id"])
    assert status["brokers"]["api"]["remaining"]["requests"] > 0
    broker_count = json.loads((root / "broker-observed.json").read_text())["requests"]
    broker_denied = session.execute(
        "exec",
        instance["id"],
        "--",
        "/bin/sh",
        "-c",
        '/bin/busybox wget -T 3 -Y off -O /dev/null --post-data=fixture "$CAPSID_BROKER_URL/api/v1/stream"',
        expected=1,
    )
    assert "403" in broker_denied.stderr, broker_denied.stderr
    assert (
        json.loads((root / "broker-observed.json").read_text())["requests"]
        == broker_count
    )
    current_lease = json.loads(lease_path.read_text())
    assert current_lease["supervisor"] == original_lease["supervisor"]
    assert current_lease["proxy"] == original_lease["proxy"]
    current = command("inspect", instance["id"])
    assert current["attempt"] == attempt
    (report / "endpoint-protection.json").write_text(
        json.dumps(
            {
                "instance": instance["id"],
                "attempt": attempt,
                "before": before,
                "after": after,
                "kernel": kernel,
                "denied": denied.stderr,
                "public_instance": public["id"],
                "public_attempt": public["attempt"],
                "direct_after": direct_after.stderr,
                "broker_denied": broker_denied.stderr,
                "broker_requests": broker_count,
                "published_port": published_port,
                "checks": [
                    "public_destination_reachable_before_peer_configuration",
                    *(
                        [
                            "running_guest_node_firewall_updated_before_cluster_activation_returns",
                            "public_guest_direct_connection_is_denied_after_peer_configuration",
                        ]
                        if jailed()
                        else []
                    ),
                    "existing_proxy_rejects_newly_protected_peer_destination",
                    "same_attempt_preserves_management_and_saved_result",
                    "published_port_logs_and_file_copy_survive_protection_update",
                    "broker_rejects_protected_destination_without_upstream_dispatch",
                ],
            },
            indent=2,
        )
        + "\n"
    )
    reach = "direct_proxy_and_broker" if jailed() else "proxy_and_broker"
    return f"running_guests_protect_new_peer_endpoint_for_{reach}_without_replacement"
