#!/usr/bin/env python3
"""Reach a cluster's API through the route to it at its edges, as a client on
the internet would: a URL with a certificate the client trusts, commands,
copies, and TCP forwards through any edge, to whichever controller leads.
People sign in there in a browser: an OAuth client registers, a person allows
it, the client runs commands in sandboxes over MCP's streamable HTTP with its
token, and its tokens refresh and end; `capsid login --url` signs in the same
way."""

import hashlib
import http.client
import itertools
import json
import os
import re
import secrets
import socket
import ssl
import subprocess
import time
import urllib.request
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from cluster_fixture import free_endpoint
from oidc_fixture import OidcProvider, b64url

DOMAIN = "capsid.localhost"

# The project's names, below its name and the profile's domain. Names under
# `localhost` resolve to the loopback address without DNS.
PROJECT_DOMAIN = f"ops.{DOMAIN}"

HOST = f"api.{PROJECT_DOMAIN}"

ECHO_PORT = 7100

CLIENT_ID = "capsid-suite"

CLIENT_SECRET = "suite-secret"

PERSON = "alice@acme.example"

# Where the registered client says it listens; nothing does, since the suite
# reads the redirect instead of following it.
CLIENT_REDIRECT = "http://127.0.0.1:9/callback"


def certificate(directory, name):
    """A CA, and the edge's certificate from it for `name` and one level of
    names below it, which rustls takes only apart from its issuer."""
    curve = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]

    def openssl(*argv):
        subprocess.run(["openssl", *map(str, argv)], check=True, capture_output=True)

    # The edge reads every pair in its directory, so the CA lives beside it.
    ca, ca_key = directory.parent / "ca.pem", directory.parent / "ca.key"
    openssl(
        "req", "-x509", *curve, "-days", "2", "-subj", "/CN=test CA",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout", ca_key, "-out", ca,
    )  # fmt: skip
    request = directory / "site.csr"
    openssl(
        "req", "-new", *curve, "-subj", f"/CN={name}",
        "-keyout", directory / "site.key", "-out", request,
    )  # fmt: skip
    extensions = directory / "site.ext"
    extensions.write_text(
        f"subjectAltName=DNS:{name},DNS:*.{name}\nbasicConstraints=CA:FALSE\n"
        "keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n"
    )
    openssl(
        "x509", "-req", "-in", request, "-CA", ca, "-CAkey", ca_key,
        "-CAcreateserial", "-CAserial", directory.parent / "ca.srl",
        "-days", "2", "-extfile", extensions, "-out", directory / "site.crt",
    )  # fmt: skip
    request.unlink()
    extensions.unlink()
    return ca


def edge_status(port, path, trusted, headers=None):
    """The status of a GET through the edge at `port`."""
    context = ssl.create_default_context(cafile=trusted)
    with socket.create_connection(("127.0.0.1", port), timeout=30) as raw:
        with context.wrap_socket(raw, server_hostname=HOST) as stream:
            lines = [f"GET {path} HTTP/1.1", f"Host: {HOST}", "Connection: close"]
            lines += [f"{name}: {value}" for name, value in (headers or {}).items()]
            stream.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            answer = stream.makefile("rb").readline().decode()
    return int(answer.split()[1])


class Browser:
    """Follows a sign-in as a browser would, keeping each host's cookies."""

    def __init__(self, *cafiles):
        self.context = ssl.create_default_context()
        for cafile in cafiles:
            self.context.load_verify_locations(cafile)
        self.cookies = {}

    def request(self, url, method="GET", form=None, json_body=None, headers=None):
        parts = urlsplit(url)
        connection = http.client.HTTPSConnection(
            parts.hostname, parts.port, context=self.context, timeout=30
        )
        sent = dict(headers or {})
        jar = self.cookies.setdefault(parts.netloc, {})
        if jar:
            sent["Cookie"] = "; ".join(f"{k}={v}" for k, v in jar.items())
        body = None
        if form is not None:
            body = urlencode(form)
            sent["Content-Type"] = "application/x-www-form-urlencoded"
        elif json_body is not None:
            body = json.dumps(json_body)
            sent["Content-Type"] = "application/json"
        path = parts.path + (f"?{parts.query}" if parts.query else "")
        connection.request(method, path, body=body, headers=sent)
        response = connection.getresponse()
        data = response.read()
        for cookie in response.headers.get_all("Set-Cookie") or []:
            name, _, value = cookie.split(";")[0].partition("=")
            jar[name.strip()] = value
        connection.close()
        return response.status, response.headers, data.decode()

    def follow(self, url, stop, method="GET", form=None, headers=None):
        """Follows redirects until one leads to `stop`, which it returns, or
        to a page, which it returns with its status."""
        for _ in range(10):
            status, headers_back, body = self.request(
                url, method, form, headers=headers
            )
            location = headers_back.get("Location")
            if status not in (302, 303) or location is None:
                return status, body
            url = urljoin(url, location)
            if url.startswith(stop):
                return status, url
            method, form = "GET", None
        raise RuntimeError(f"too many redirects from {url}")


def challenge(verifier):
    return b64url(hashlib.sha256(verifier.encode()).digest())


def query(url):
    return {name: values[0] for name, values in parse_qs(urlsplit(url).query).items()}


def echoed(port, line):
    with socket.create_connection(("127.0.0.1", port), timeout=30) as connection:
        connection.sendall(line)
        connection.shutdown(socket.SHUT_WR)
        return connection.makefile("rb").read()


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args, "capsid-pa-") as report:
        root = report.root
        certificates = root / "certificates"
        certificates.mkdir(mode=0o700)
        trusted = certificate(certificates, PROJECT_DOMAIN)
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        # Three controllers, each with its worker and an edge on it.
        controllers = []
        for index in range(3):
            state = root / f"c{index}"
            state.mkdir(mode=0o700)
            logs = args.report_dir / f"c{index}"
            logs.mkdir(mode=0o700)
            port = unused_port()
            controller = CliSession(
                args.capsid,
                state,
                logs,
                args.assets,
                daemon_args=[
                    *(("--seal-file", seal) if index == 0 else ()),
                    *("--edge", f"127.0.0.1:{port}"),
                    *("--edge-certificates", certificates),
                ],
            )
            controller.address = free_endpoint()
            controller.api = free_endpoint()
            controller.edge = port
            controllers.append(controller)
            report.defer(controller.stop_daemon)
        first = controllers[0]
        first.start()
        first.command(
            "cluster", "init", "--endpoint", first.address, "--api-listen", first.api
        )
        for controller in controllers[1:]:
            enrollment = root / f"{controller.root.name}.json"
            first.command(
                "cluster", "token", "--role", "controller", "--output", enrollment
            )

            def join(controller=controller, enrollment=enrollment):
                joined = subprocess.run(
                    [
                        controller.capsid, "node", "join-controller",
                        "--state-dir", controller.root,
                        "--enrollment-file", enrollment,
                        "--address", controller.address,
                        "--api-listen", controller.api,
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                    env=controller.environment,
                )  # fmt: skip
                # The previous controller's change of membership may still be
                # settling.
                if "undergoing a configuration change" in joined.stderr:
                    return False
                if joined.returncode != 0:
                    raise RuntimeError(f"join-controller failed: {joined.stderr}")
                return True

            first.wait(join, 60, 2, description="a controller joined", daemon=False)
            controller.start()
        first.wait(
            lambda: len(first.json("cluster", "controllers")["voters"]) == 3, 120
        )

        def running(controller):
            return controller.daemon is not None and controller.daemon.poll() is None

        def leader():
            def find():
                for controller in controllers:
                    if not running(controller):
                        continue
                    found = controller.execute(
                        "--json", "cluster", "controllers", expected=None
                    )
                    if (
                        found.returncode == 0
                        and json.loads(found.stdout)["role"] == "leader"
                    ):
                        return controller
                return None

            return first.wait(find, 120, description="a leader", daemon=False)

        current = leader()
        current.command("profile", "set", "operators", "--hosts", DOMAIN)
        current.command("project", "create", "ops", "--profile", "operators")
        current.import_image(REPO / "fixtures/oci/hello", "base", "--project", "ops")
        current.command(
            "--project", "ops", "route", "put", "api", "--api",
            "--access", "public", "--host", HOST,
        )  # fmt: skip

        def remote(edge, name):
            """A client that knows only the URL of the edge at `edge`."""
            path = root / f"{name}.json"
            if not path.exists():
                current.command(
                    "--project", "ops", "token", "create", name,
                    "--credentials", path, "--url", f"https://{HOST}:{edge}",
                )  # fmt: skip
            client = current.with_credentials(path)
            client.environment = {
                **client.environment,
                "SSL_CERT_FILE": str(trusted),
                "CAPSID_CONFIG_DIR": str(root / f"config-{name}"),
            }
            return client

        followers = [c for c in controllers if c is not current]
        agent = remote(followers[0].edge, "agent")
        failures = []

        def reached():
            answer = agent.execute("whoami", expected=None)
            failures.append(answer.stderr.strip())
            return answer.returncode == 0

        try:
            agent.wait(
                reached, 60, description="the API through the edge", daemon=False
            )
        finally:
            report["whoami_failures"] = failures[-3:]
        whoami = agent.json("whoami")
        report["whoami"] = whoami
        report.check(
            "a client with only a URL and a token reaches the API through an edge",
            "agent" in json.dumps(whoami["principal"]),
        )
        report.check(
            "a request without a bearer is refused",
            edge_status(followers[0].edge, "/v1/whoami", trusted) == 401,
        )

        agent.command(
            "run", "-d", "--name", "box", "--memory-mib", "128", "--writable-mib", "64",
            "--entrypoint", "/bin/busybox", "base", "--", "nc", "-lk", "-p", str(ECHO_PORT), "-e", "/bin/busybox", "cat",
            timeout=300,
        )  # fmt: skip

        def observed():
            kind = agent.json("inspect", "box")["observed"]["kind"]
            assert kind not in ("failed", "unknown", "removed"), kind
            return kind == "running"

        agent.wait(observed, 120, description="the sandbox running", daemon=False)
        said = agent.command("exec", "box", "--", "/bin/busybox", "echo", "hello")
        sent = root / "sent.txt"
        sent.write_text("through the edge\n")
        agent.command("cp", sent, "box:/tmp/sent.txt")
        back = root / "back.txt"
        agent.command("cp", "box:/tmp/sent.txt", back)
        report.check(
            "a follower's edge runs a sandbox, a command, and copies both ways at the leader",
            said.strip() == "hello" and back.read_text() == sent.read_text(),
        )

        forwarded = unused_port()
        forward = subprocess.Popen(
            [str(agent.capsid), "forward", "box", f"{forwarded}:{ECHO_PORT}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=agent.environment,
        )
        report.defer(forward.kill)
        heard = agent.wait(
            lambda: echoed(forwarded, b"both ways\n"),
            60,
            description="the forward through the edge",
            daemon=False,
            ignored=(OSError,),
        )
        forward.kill()
        report.check("a TCP forward goes through the edge", heard == b"both ways\n")

        member = remote(current.edge, "member")
        refused = member.execute(
            "route", "put", "second", "--api", "--access", "public",
            "--host", f"second.{PROJECT_DOMAIN}", expected=FAILURE,
        )  # fmt: skip
        report.check(
            "only a cluster administrator puts the API on the internet",
            "may not" in refused.stderr,
        )

        browser_sign_in(report, current, followers[0].edge, trusted)

        # The leader stops with its edge; the others reach its successor. The
        # sandbox may have been on the stopped node, so only the API is asked.
        current.stop_daemon()
        survivor = next(c for c in followers if running(c))
        after = remote(survivor.edge, "agent")
        started = time.monotonic()
        after.wait(
            lambda: after.execute("whoami", expected=None).returncode == 0,
            180,
            description="the API through an edge after the leader stopped",
            daemon=False,
        )
        report["successor_seconds"] = time.monotonic() - started
        report.check("an edge reaches the leader that follows a stopped one")
        report.succeed()


def browser_sign_in(report, current, edge, trusted):
    """A person signs in at the edge, once for a registered client and once
    for the CLI."""
    root = report.root
    fixture = root / "provider"
    fixture.mkdir()
    provider = OidcProvider(fixture, CLIENT_ID, CLIENT_SECRET)
    report.defer(provider.close)
    secret = root / "client-secret"
    secret.write_text(CLIENT_SECRET + "\n")
    current.command(
        "oidc", "create", "corp", "--cluster", "--browser",
        "--issuer", provider.issuer, "--client-id", CLIENT_ID,
        "--client-secret-file", secret, "--ca-file", provider.ca_file,
    )  # fmt: skip
    current.command(
        "--project", "ops", "access", "grant", "member", "--to", f"person/corp/{PERSON}"
    )
    issuer = f"https://{HOST}:{edge}"
    browser = Browser(trusted, provider.ca_file)
    status, _, body = browser.request(
        f"{issuer}/.well-known/oauth-authorization-server"
    )
    metadata = json.loads(body)
    report.check(
        "the edge serves the authorization server's metadata with its own address",
        status == 200
        and metadata["issuer"] == issuer
        and metadata["code_challenge_methods_supported"] == ["S256"],
    )

    status, _, body = browser.request(
        f"{issuer}/oauth/register",
        "POST",
        json_body={"redirect_uris": [CLIENT_REDIRECT], "client_name": "Suite agent"},
    )
    client_id = json.loads(body)["client_id"]
    verifier = secrets.token_urlsafe(48)
    authorize = f"{issuer}/oauth/authorize?" + urlencode(
        {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": CLIENT_REDIRECT,
            "state": "suite-state",
            "code_challenge": challenge(verifier),
            "code_challenge_method": "S256",
            "resource": f"{issuer}/v1/mcp",
        }
    )
    provider.browser_person = {"email": PERSON}
    status, page = browser.follow(authorize, CLIENT_REDIRECT)
    hidden = re.search(r'name="state" value="([^"]+)"', page)
    report["consent_status"] = status
    report.check(
        "after the provider, the person sees the client and where it sends them",
        status == 200
        and hidden is not None
        and "Suite agent" in page
        and "registered itself" in page
        and "a program on this computer" in page,
    )
    _, back = browser.follow(
        f"{issuer}/oauth/consent",
        CLIENT_REDIRECT,
        "POST",
        {"state": hidden.group(1), "decision": "allow"},
    )
    returned = query(back)
    report.check(
        "an allowed client gets a code with its state and the issuer",
        returned.get("state") == "suite-state" and returned.get("iss") == issuer,
    )

    def token(**form):
        status, _, body = browser.request(f"{issuer}/oauth/token", "POST", form)
        return status, json.loads(body)

    exchange = {
        "grant_type": "authorization_code",
        "code": returned["code"],
        "redirect_uri": CLIENT_REDIRECT,
        "client_id": client_id,
        "code_verifier": verifier,
    }
    status, tokens = token(**exchange)
    again, reused = token(**exchange)
    report["tokens"] = {k: v for k, v in tokens.items() if not k.endswith("token")}
    report.check(
        "the code turns once into an access token and a refresh token",
        status == 200
        and tokens["expires_in"] <= 3600
        and "refresh_token" in tokens
        and again == 400
        and reused["error"] == "invalid_grant",
    )

    def whoami(access):
        status, _, body = browser.request(
            f"{issuer}/v1/whoami", headers={"Authorization": f"Bearer {access}"}
        )
        return status, body

    status, body = whoami(tokens["access_token"])
    report.check(
        "the access token acts as the person",
        status == 200 and PERSON in body,
    )
    over_mcp(report, current, browser, issuer, tokens["access_token"])

    status, renewed = token(
        grant_type="refresh_token",
        refresh_token=tokens["refresh_token"],
        client_id=client_id,
    )
    old, _ = whoami(tokens["access_token"])
    new, _ = whoami(renewed["access_token"])
    report.check(
        "a refresh gives new tokens and ends the old access token",
        status == 200 and old == 401 and new == 200,
    )
    status, _, _ = browser.request(
        f"{issuer}/oauth/revoke", "POST", {"token": renewed["refresh_token"]}
    )
    ended, _ = whoami(renewed["access_token"])
    replayed, refused = token(
        grant_type="refresh_token",
        refresh_token=tokens["refresh_token"],
        client_id=client_id,
    )
    report.check(
        "revoking the refresh token ends the session, and an old one does nothing",
        status == 200
        and ended == 401
        and replayed == 400
        and refused["error"] == "invalid_grant",
    )

    status, _, _ = browser.request(
        f"{issuer}/oauth/authorize?"
        + urlencode(
            {
                "response_type": "code",
                "client_id": "https://127.0.0.1:1/client.json",
                "redirect_uri": CLIENT_REDIRECT,
            }
        )
    )
    report.check(
        "a client's document is never fetched from a private address", status == 400
    )

    # A route for people sends a browser without a pass to the same sign-in,
    # which comes back with a ticket for the page. Nothing runs behind the
    # route, so a 503 says that the pass got through.
    page = f"page.{PROJECT_DOMAIN}"
    current.command(
        "--project", "ops", "route", "put", "page", "--service", "web",
        "--port", "8080", "--access", "people", "--host", page,
    )  # fmt: skip
    wanted = f"https://{page}:{edge}/data?a=b"

    def sent_to_sign_in():
        status, headers, _ = browser.request(wanted, headers={"Accept": "text/html"})
        location = headers.get("Location") or ""
        return status == 303 and location.startswith(f"{issuer}/oauth/authorize?")

    current.wait(sent_to_sign_in, 60, description="the route for people", daemon=False)
    status, _ = browser.follow(wanted, "about:", headers={"Accept": "text/html"})
    report.check(
        "a browser on a route for people signs in and comes back with a pass",
        status == 503 and "__Host-capsid" in browser.cookies.get(f"{page}:{edge}", {}),
    )

    # No browser opens on the suite's host: the CLI prints the link instead.
    stub = root / "no-browser"
    stub.mkdir()
    (stub / "xdg-open").write_text("#!/bin/sh\nexit 1\n")
    (stub / "xdg-open").chmod(0o755)
    environment = {
        **current.environment,
        "SSL_CERT_FILE": str(trusted),
        "CAPSID_CONFIG_DIR": str(root / "config-alice"),
        "PATH": f"{stub}:{os.environ['PATH']}",
    }
    login = subprocess.Popen(
        [str(current.capsid), "login", "--url", issuer, "--context", "alice"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=environment,
    )
    report.defer(login.kill)
    link = None
    for line in login.stderr:
        if line.startswith("To sign in, open "):
            link = line.removeprefix("To sign in, open ").strip()
            break
    if link is None:
        raise RuntimeError("capsid login --url printed no link")
    _, callback = browser.follow(link, "http://127.0.0.1:")
    with urllib.request.urlopen(callback, timeout=30) as answer:
        answer.read()
    login.wait(timeout=60)
    whoami = subprocess.run(
        [str(current.capsid), "--json", "whoami"],
        capture_output=True,
        text=True,
        env=environment,
        timeout=60,
    )
    report.check(
        "capsid login --url signs a person in through the browser",
        login.returncode == 0 and PERSON in whoami.stdout,
    )


def over_mcp(report, current, browser, issuer, access):
    """An MCP client over streamable HTTP uses a sandbox with the person's
    access token, in the project its URL names."""
    endpoint = f"{issuer}/v1/mcp/ops"
    numbers = itertools.count(1)

    def rpc(method, params, url=endpoint, bearer=access, origin=None):
        number = next(numbers)
        headers = {"Accept": "application/json, text/event-stream"}
        if bearer is not None:
            headers["Authorization"] = f"Bearer {bearer}"
        if origin is not None:
            headers["Origin"] = origin
        message = {"jsonrpc": "2.0", "id": number, "method": method, "params": params}
        status, back, body = browser.request(
            url, "POST", json_body=message, headers=headers
        )
        if status != 200:
            return status, back, None
        if back.get("Content-Type", "").startswith("text/event-stream"):
            for line in body.splitlines():
                if line.startswith("data:"):
                    answer = json.loads(line.removeprefix("data:"))
                    if answer.get("id") == number:
                        return status, back, answer
            return status, back, None
        return status, back, json.loads(body)

    def call(tool, url=endpoint, **arguments):
        _, _, answer = rpc("tools/call", {"name": tool, "arguments": arguments}, url)
        result = answer["result"]
        return json.loads(result["content"][0]["text"]), result.get("isError", False)

    def answer(tool, **arguments):
        value, failed = call(tool, **arguments)
        assert not failed, (tool, value)
        return value

    initialize = {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "suite", "version": "1"},
    }
    status, headers, _ = rpc("initialize", initialize, bearer=None)
    metadata = f"{issuer}/.well-known/oauth-protected-resource/v1/mcp/ops"
    _, _, body = browser.request(metadata)
    report.check(
        "MCP without a bearer gets a challenge that names the resource's metadata",
        status == 401
        and f'resource_metadata="{metadata}"' in headers.get("WWW-Authenticate", "")
        and json.loads(body)["resource"] == endpoint,
    )
    refused, _, _ = rpc("tools/list", {}, origin="https://elsewhere.example")
    report.check("a page of another origin may not call MCP", refused == 403)

    _, _, initialized = rpc("initialize", initialize)
    _, _, listed = rpc("tools/list", {})
    tools = {tool["name"] for tool in listed["result"]["tools"]}
    report.check(
        "an MCP client over HTTP starts and lists the tools",
        initialized["result"]["serverInfo"]["name"] == "capsid"
        and {"sandbox_run", "sandbox_exec", "fs_write", "sandbox_fork"} <= tools,
    )

    started = answer(
        "sandbox_run",
        image="base",
        name="mcp-box",
        entrypoint="/bin/sh",
        command=["-c", "exec sleep 3600"],
        user="0:0",
        memory_mib=128,
        writable_mib=64,
    )
    ran = answer("sandbox_exec", sandbox="mcp-box", command=["echo", "over mcp"])
    answer(
        "fs_write", sandbox="mcp-box", path="/tmp/mcp.txt", content="written over MCP\n"
    )
    read = answer("fs_read", sandbox="mcp-box", path="/tmp/mcp.txt")
    forked = answer("sandbox_fork", sandbox="mcp-box")
    for name in [*forked["names"], "mcp-box"]:
        answer("sandbox_remove", sandbox=name)
    report["mcp_sandbox"] = started
    report.check(
        "tools over HTTP run a sandbox, exec, write and read a file, fork, and remove",
        started["name"] == "mcp-box"
        and ran["stdout"] == "over mcp\n"
        and read["content"] == "written over MCP\n"
        and len(forked["names"]) == 1,
    )

    current.command("project", "create", "other", "--profile", "operators")
    value, failed = call("sandbox_list", url=f"{issuer}/v1/mcp/other")
    report["mcp_other_project"] = value
    report.check(
        "the token acts in no project where the person holds no role",
        failed and value["failure"] in ("permission_denied", "not_found"),
    )


if __name__ == "__main__":
    main()
