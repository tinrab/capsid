"""Kill the proxy or the supervisor of a sandbox during a broker request, and check that
the dead attempt's authority is gone before another takes its place."""

import json
import subprocess
import uuid

from acceptance_process import journal, kill, process
from cli_session import UnixHTTP, build
from proxy_fixture import command

REFUSED = (403, 404, 409)


def call(socket, path, payload):
    """Call the worker's egress authority as a sandbox's gateway does."""
    connection = UnixHTTP(socket)
    try:
        body = json.dumps(payload)
        connection.request("POST", path, body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def run(lab, *, victim):
    session, upstream, instance = lab.session, lab.upstream, lab.service
    network = lab.attempt(instance, "network")
    authority = network["uplink"]["restricted"]["authority"]
    handle, socket = authority["handle"], authority["api_socket"]
    owned = lab.processes(instance)
    table = "capsid_" + instance["attempt"].replace("-", "")

    def alive():
        return [each for each in owned if process(each)]

    def tables():
        return command(["nft", "-j", "list", "tables"]).stdout.decode()

    def act(action):
        return call(socket, "/v1/egress/local", {"handle": handle, "action": action})

    before, operation = lab.open_stall()
    count = upstream.requests()
    assert kill(network[victim]), network
    session.wait(upstream.stall_closed, timeout=8)
    session.wait(lambda: not alive(), timeout=20)
    if table in tables():
        record = journal(lab.execution, instance["attempt"])
        assert record and record["cleanup"] == "pending", record
    lab.ended_grant(handle["grant"])
    status, _ = act({"kind": "check"})
    assert status in REFUSED, status
    session.wait(lambda: table not in tables(), timeout=15)
    lab.report.check(
        f"the death of the {victim} ends the sandbox's processes, network, and grant"
    )

    lab.redeploy_service(f"after-{victim}")
    replacement = lab.service
    assert replacement["id"] != instance["id"]
    old = lab.ended_grant(handle["grant"])
    closed = lab.uncertain(handle["grant"], operation)
    assert closed["expires_at"] == operation["expires_at"], closed
    assert old["usage"]["requests"] == before["grant"]["usage"]["requests"], old
    assert old["usage"]["bytes"] >= before["grant"]["usage"]["bytes"], old
    # The replacement fetched its own page once, and nothing repeated the old request.
    assert upstream.requests() == count + 1
    new = lab.details(replacement)["grant"]
    assert new["id"] != handle["grant"]
    for action in [
        {"kind": "check"},
        {"kind": "renew", "id": str(uuid.uuid4())},
        {"kind": "reserve", "id": str(uuid.uuid4()), "target": operation["target"]},
        {
            "kind": "credit",
            "id": operation["id"],
            "through_bytes": operation["bytes"] + 4096,
        },
        {"kind": "dispatch", "id": operation["id"]},
    ]:
        status, _ = act(action)
        assert status in REFUSED, (action, status)
    protocol = build(session.capsid)["formats"]["cluster_protocol"]
    status, _ = call(
        socket,
        "/v1/egress/credential",
        {"version": protocol, "handle": handle, "operation": operation["id"]},
    )
    assert status in REFUSED, status
    replay = subprocess.run(
        [
            *(session.capsid, "internal", "network-proxy"),
            *("--state-dir", lab.execution, "--attempt", instance["attempt"]),
        ],
        capture_output=True,
        timeout=10,
        env=session.environment,
    )
    lab.report.check(
        "the dead attempt's handle can neither act nor start its proxy again",
        replay.returncode != 0,
    )
    status, body = act(
        {"kind": "cancel", "id": operation["id"], "target": operation["target"]}
    )
    assert status == 200, status
    assert json.loads(body)["reply"]["value"] == closed
    assert lab.details(replacement)["grant"]["usage"] == new["usage"]
    grant = session.json("egress", "grant", handle["grant"])
    assert grant["usage"] == old["usage"], grant
    lab.report.check(
        "a late cancellation gets the operation's record and changes no usage",
        upstream.requests() == count + 1,
    )
    lab.post(replacement)
    assert upstream.requests() == count + 2
