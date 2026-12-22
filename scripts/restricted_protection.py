"""Configure a peer at the upstream's public address, which protects that address from
sandboxes that already run."""

import json
import subprocess

from acceptance_http import fetch, free_endpoint, unused_port
from host_prerequisites import jailed
from proxy_fixture import command

PUBLIC = "protected-public"
TARGET = "1.2.3.4"


def node_table_protects(attempt):
    """Whether an attempt's table on the node keeps the address from its guest."""
    table = "capsid_" + attempt.replace("-", "")
    rows = json.loads(command(["nft", "-json", "list", "table", "inet", table]).stdout)[
        "nftables"
    ]
    protected = next(
        row["set"]["elem"]
        for row in rows
        if row.get("set", {}).get("name") == "protected4"
    )

    def answers_dropped(rule):
        matches = [each["match"] for each in rule["expr"] if "match" in each]
        out = any(
            match["left"].get("meta", {}).get("key") == "oifname" for match in matches
        )
        return out and any(
            match["left"].get("payload", {}).get("field") == "saddr"
            and match["right"] == "@protected4"
            for match in matches
        )

    return TARGET in protected and any(
        answers_dropped(row["rule"]) for row in rows if "rule" in row
    )


def run(lab):
    session, upstream, check = lab.session, lab.upstream, lab.report.check
    instance, port = lab.service, unused_port()
    lab.deploy(
        lab.definition(
            PUBLIC,
            "service",
            "mkdir -p /state; echo PUBLIC-MANAGEMENT > /state/index.html; "
            "echo PUBLIC-READY; touch /state/ready; "
            "exec /bin/busybox httpd -f -p 8080 -h /state",
            egress="public",
            publish=[f"127.0.0.1:{port}:8080"],
        ),
        policy=(),
    )
    public = lab.ready_instance(PUBLIC)

    def published():
        return b"PUBLIC-MANAGEMENT" in fetch(port)

    # A sandbox is ready before its publisher has the route.
    session.wait(published, timeout=30)
    get = "/bin/busybox wget -T 3 -O -"

    def direct():
        return lab.attempt_shell(public, f"{get} -Y off http://{TARGET}/")

    def proxied():
        return lab.attempt_shell(instance, f"{get} -Y on http://page.fixture.test/")

    assert "allowed-page" in direct().stdout
    assert "allowed-page" in proxied().stdout
    owned = {each["id"]: lab.processes(each) for each in (instance, public)}

    def protected():
        path = session.root / "network-protected.json"
        return TARGET in json.loads(path.read_text())["addresses"]

    assert not protected()
    initialized = subprocess.run(
        [
            *(session.capsid, "--json", "peer", "init"),
            *("--state-dir", lab.root / "protected-peer"),
        ],
        capture_output=True,
        check=True,
        timeout=10,
        env=session.environment,
    )
    remote = json.loads(initialized.stdout)["peer"]
    profile = lab.root / "protected-peer.json"
    profile.write_text(
        json.dumps(
            {
                "network": "protected-endpoint",
                "listen": [f"/ip4/127.0.0.1/tcp/{unused_port()}"],
                "advertise": [],
                "peers": [
                    {
                        "id": remote,
                        "addresses": [f"/ip4/{TARGET}/tcp/1/p2p/{remote}"],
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
        )
    )
    session.command(
        *("cluster", "init", "--endpoint", free_endpoint()),
        *("--peer-config", profile, "--control-transport", "tcp"),
    )
    assert protected()

    # Opening the cluster made the worker reconnect, and its gateway answers 503
    # until it can ask the controller again.
    def answered():
        denied = proxied()
        return None if "503" in denied.stderr else denied

    denied = session.wait(answered, 30, 0.5)
    check(
        "the proxy of a running sandbox refuses the address of a new peer",
        denied.returncode == 1 and "403" in denied.stderr,
    )
    if jailed():
        check(
            "a running public sandbox can't reach the address of a new peer",
            node_table_protects(instance["attempt"])
            and "allowed-page" not in direct().stdout,
        )
    else:
        # A confined node has no table of its own: a running guest keeps the protected
        # addresses it started with, and only the proxy sees new ones.
        assert "allowed-page" in direct().stdout
    status = lab.details(instance)
    assert status["brokers"]["api"]["remaining"]["requests"] > 0, status
    count = upstream.requests()
    refused = lab.attempt_shell(
        instance,
        "/bin/busybox wget -T 3 -Y off -O /dev/null --post-data=fixture "
        '"$CAPSID_BROKER_URL/api/v1/stream"',
    )
    check(
        "a broker route to that address is refused before it reaches the upstream",
        "403" in refused.stderr and upstream.requests() == count,
    )

    assert published()
    assert "PUBLIC-READY" in session.command("logs", public["id"])
    assert "allowed-page" in lab.shell(instance, "cat /state/result")
    copied = lab.directory / "protected-public-result"
    session.command("cp", f"{public['id']}:/state/index.html", copied)
    assert "PUBLIC-MANAGEMENT" in copied.read_text()
    check(
        "ports, logs, files, and processes of running sandboxes outlast the change",
        all(
            session.inspect(each["id"])["attempt"] == each["attempt"]
            and lab.processes(each) == owned[each["id"]]
            for each in (instance, public)
        ),
    )
    lab.remove(PUBLIC)
