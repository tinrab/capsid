"""One sandbox that fetches a page and calls a broker route, until its grant is revoked."""

import json

from acceptance_arguments import APP
from acceptance_network import links, node_names, tables
from acceptance_process import process
from repository import REPO
from restricted_lab import LIMITS, PROXY, broker_route, page_policy

# The broker replaces these headers of the caller.
CALLER_HEADERS = {
    "Authorization": "caller",
    "X-API-Key": "caller",
    "Cookie": "session=caller",
    "X-Original-URL": "http://metadata.invalid/",
}


def program(brokered):
    """What the sandbox runs. Restricted egress goes through a proxy, and brokered
    egress stays public and has only the routes."""
    first = (
        'test -z "$HTTP_PROXY$http_proxy$HTTPS_PROXY"; echo allowed-page > /state/result'
        if brokered
        else "/bin/busybox wget -Y on -O /state/result http://page.fixture.test/"
    )
    headers = " ".join(f'--header="{k}: {v}"' for k, v in CALLER_HEADERS.items())
    return (
        f"set -e; mkdir -p /state; {first}; "
        f"/bin/busybox wget -Y off -S -O /state/stream --post-data=fixture {headers} "
        '"$CAPSID_BROKER_URL/api/v1/stream"; sleep 600'
    )


def run(lab, *, brokered=False, stalled=False):
    """With `stalled`, a stream is open when the grant is revoked."""
    session, upstream, token = lab.session, lab.upstream, lab.upstream.token
    container = lab.runtime != "firecracker"
    image = session.import_image(
        *(REPO / "fixtures/oci/hello.oci.tar" if container else APP, "agent"),
        runtime=lab.runtime,
    )
    secret = session.json("secret", "put", "mock-api", input=token)["reference"]
    routes = {
        "api": broker_route(
            secret, "/v1/stream", "/v1/redirect", limits={"requests": 2}
        ),
        "invalid-tls": broker_route(secret, "/v1/stream", host="wrong.fixture.test"),
        "live": broker_route(secret, "/v1/stall"),
    }
    policy = page_policy(
        {name: lab.publish(f"{name}-route", route) for name, route in routes.items()}
    )
    lab.publish("native", policy)
    session.command(
        *("run", "--detach", "--name", "agent", "--runtime", lab.runtime),
        *(("--entrypoint", "") if container else ()),
        *("--egress-policy", "brokered:native" if brokered else "native"),
        *("--memory-mib", 512, "--writable-mib", 128),
        *(image, "--", "/bin/sh", "-c", program(brokered)),
    )

    def shell(program):
        return session.command("exec", "agent", "--", "/bin/sh", "-c", program)

    def contents(name):
        return shell(f"/bin/busybox cat /state/{name} 2>/dev/null || true")

    def fetch(url, *options, proxy="off"):
        """Try to fetch `url`, and return the finished command."""
        return session.execute(
            *("exec", "agent", "--", "/bin/busybox", "timeout", "3"),
            *("/bin/busybox", "env", f"http_proxy=http://{PROXY}"),
            *("/bin/busybox", "wget", "-S", "-Y", proxy, *options),
            *("-O", "/dev/null", url),
            expected=None,
            timeout=15,
        )

    session.wait(lambda: contents("result") == "allowed-page\n", timeout=30)
    lab.report.check(
        "brokered egress stays public and sets no proxy"
        if brokered
        else "a sandbox fetches an allowed page through the proxy"
    )
    session.wait(lambda: contents("stream") == "data: first\n\n", timeout=8)
    upstream.continue_streams()
    session.wait(
        lambda: contents("stream") == "data: first\n\ndata: second\n\n", timeout=8
    )
    lab.report.check("a broker route streams a response as it arrives")
    observed = upstream.observed()
    assert observed["credential_matches"], observed
    lab.report.check(
        "a broker route adds its credential and removes the caller's headers",
        observed["caller_overrides_removed"] and observed["requests"] == 1,
    )
    environment = shell(
        'for env in /proc/[0-9]*/environ; do /bin/busybox cat "$env" 2>/dev/null || true; done'
    )
    logs = session.command("logs", "agent")
    assert "set-cookie:" not in logs.lower() and "authorization:" not in logs.lower()
    lab.report.check(
        "the credential isn't in the sandbox's environment, files, or responses",
        token not in environment + logs + contents("stream"),
    )
    for path, options, status in [
        ("api/v1/stream", (), "403"),
        ("api/v1/not-granted", ("--post-data=fixture",), "403"),
        ("invalid-tls/v1/stream", ("--post-data=fixture",), "502"),
        ("api/v1/redirect", ("--post-data=fixture",), "302"),
        ("api/v1/stream", ("--post-data=fixture",), "429"),
    ]:
        refused = fetch(f"http://{PROXY}/broker/{path}", *options)
        assert status == "302" or refused.returncode != 0, (path, refused)
        assert status in refused.stderr, (path, refused)
    observed = upstream.observed()
    lab.report.check(
        "other methods, paths, and hosts are refused, and so is a route used up",
        observed["requests"] == 2 and observed["path"] == "/v1/redirect",
    )
    if not brokered:
        lab.report.check(
            "a direct connection to a public address fails",
            fetch("http://1.2.3.4/").returncode != 0,
        )

    instance = session.inspect("agent")
    network = lab.attempt(instance, "network")
    supervised = lab.attempt(instance, "status")
    helpers = [
        network[key]
        for key in ("dns", "proxy", "gateway", "supervisor")
        if network.get(key)
    ]
    assert supervised["runtime"]["kind"] == "running", supervised
    helpers.append(supervised["runtime"]["process"])
    status = session.json("egress", "status", "agent")
    lab.save("grant", status)
    grant = status["grant"]["id"]
    context = lab.attempt(instance, "supervisor")["restricted_context"]
    assert context["handle"]["grant"] == grant, context
    assert status["authorization"] == "active", status

    def usage():
        return session.json("egress", "grant", grant)

    used = usage()
    assert used["usage"]["requests"] >= 1 and used["usage"]["bytes"] > 0, used
    assert status["remaining"]["bytes"] == LIMITS["bytes"] - used["usage"]["bytes"]
    assert status["brokers"]["api"]["remaining"]["requests"] == 0, status
    for name, requests in [("api", 2), ("invalid-tls", 1)]:
        assert used["brokers"][name]["requests"] == requests, used
        assert used["brokers"][name]["bytes"] > 0, used
    lab.report.check("the grant counts requests and bytes, in all and for each route")

    stream = open_stream(lab, grant) if stalled else None
    revoked = session.json("egress", "revoke", grant)
    if stalled:
        check_closed_stream(lab, grant, stream, revoked)
    if not brokered:
        assert fetch("http://page.fixture.test/", proxy="on").returncode != 0
    refused = fetch(f"http://{PROXY}/broker/live/v1/stall", "--post-data=fixture")
    assert refused.returncode != 0, refused
    assert upstream.requests() == 2 + stalled
    lab.report.check(
        "after a revocation the sandbox runs on, without egress",
        session.inspect("agent")["observed"]["kind"] == "running",
    )
    if stalled:
        # Longer than any deadline of the helpers.
        assert shell("sleep 12; cat /state/result; echo MANAGED") == (
            "allowed-page\nMANAGED\n"
        )
        assert session.inspect("agent")["attempt"] == instance["attempt"]
        assert upstream.requests() == 3
        lab.report.check(
            "the same VM and helpers still serve it 12 seconds later",
            all(process(helper) for helper in helpers),
        )

    session.command("stop", "agent")
    session.command("rm", "agent")
    session.wait(lambda: session.json("ps") == [], timeout=15)
    session.wait(lambda: usage()["usage"]["active"] == 0, timeout=10)
    assert usage()["state"]["kind"] == "revoked"
    assert not any(process(helper) for helper in helpers), helpers
    interface, table = node_names(instance["attempt"])
    lab.report.check(
        "removing the sandbox removes its helpers, firewall table, and interface",
        table not in tables() and interface not in links(),
    )
    if not brokered:
        check_flags(lab, image)
    lab.finish(token)


def check_flags(lab, image):
    """The same egress from flags alone."""
    session, upstream = lab.session, lab.upstream
    before = upstream.requests()
    output = session.command(
        *("run", "--rm", "--runtime", lab.runtime, "--entrypoint", "/bin/busybox"),
        *("--memory-mib", 128, "--writable-mib", 64),
        *("--allow-host", "page.fixture.test:80"),
        *("--broker", "api=mock-api@page.fixture.test"),
        *(image, "--", "sh", "-ec"),
        "/bin/busybox wget -q -Y on -O - http://page.fixture.test/; "
        '/bin/busybox wget -q -Y off -O - "$CAPSID_BROKER_URL/api/v1/stream"; '
        "! /bin/busybox wget -q -Y on -O - http://wrong.fixture.test/ 2>/dev/null",
    )
    expected = "allowed-page\ndata: first\n\ndata: second\n\n"
    lab.report.check(
        "with `--allow-host` and `--broker` a sandbox reaches one host and one API",
        output == expected and upstream.requests() == before + 1,
    )
    names = [entry["name"] for entry in session.json("egress", "ls")]
    lab.report.check("the policies of flags aren't listed", None not in names)


def open_stream(lab, grant):
    """Start a request whose response hangs, and return the command that waits for it."""
    session, upstream = lab.session, lab.upstream
    with (lab.directory / "stalled.log").open("wb") as log:
        stream = session.spawn(
            *("exec", "agent", "--", "/bin/busybox", "wget", "-Y", "off"),
            *("-O", "/state/stalled", "--post-data=fixture"),
            f"http://{PROXY}/broker/live/v1/stall",
            stdout=log,
            stderr=log,
        )
    lab.report.defer(stream.kill)
    session.wait(upstream.stalled, timeout=8)
    [operation] = operations(session, grant, "open")
    assert operation["state"]["kind"] == "dispatched", operation
    return stream


def check_closed_stream(lab, grant, stream, revoked):
    session = lab.session
    assert stream.wait(timeout=6) != 0
    session.wait(lab.upstream.stall_closed, timeout=2)

    def usage():
        return session.json("egress", "grant", grant)["usage"]

    session.wait(lambda: usage()["active"] == 0, timeout=5)
    for key in ("requests", "bytes"):
        assert usage()[key] == revoked["usage"][key], usage()
    details = session.json("egress", "grant", grant, "--details")
    assert details["authorization"] == "revoked", details
    assert details["open_operations"] == [], details
    assert lab.upstream.token not in json.dumps(details)
    [closed] = operations(session, grant, "uncertain")
    lab.report.check(
        "a revocation ends an open stream, whose outcome and usage stay on record",
        closed["state"] == {"kind": "closed", "outcome": "uncertain"},
    )


def operations(session, grant, state):
    """The operations of the `live` route in one state."""
    page = session.json("egress", "operations", grant, "--state", state)
    return [
        each for each in page["operations"] if each["target"].get("route") == "live"
    ]
