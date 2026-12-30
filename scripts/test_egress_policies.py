#!/usr/bin/env python3
"""Sandboxes that reach only the hosts they may, by name, and secrets that requests
get outside the sandbox.

Everything runs in a disposable user and network namespace, where a second one
plays the internet. The programs in the sandboxes are ordinary ones: Python's own
client, with the certificates that its image has.
"""

import json

import egress_upstream
from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_network import reenter_namespace
from acceptance_suite import suite
from certificate_fixture import signed
from cli_session import CliSession, seal_key
from committed_image import IDLE, PYTHON, PYTHON_BASE
from local_internet import DNS, WEB, World

SECRET = "only-outside-the-sandbox"
CHANGED = "a-new-value-of-the-secret"

# Prints what the server saw, or how the request failed.
FETCH = """
import json, sys, urllib.error, urllib.request
url, headers = sys.argv[1], json.loads(sys.argv[2])
try:
    reply = urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=10)
    print(json.dumps({"status": reply.status, **json.load(reply)}))
except urllib.error.HTTPError as error:
    print(json.dumps({"status": error.code, "reason": json.load(error).get("reason")}))
except OSError as error:
    print(json.dumps({"status": None, "reason": str(error)}))
"""

# The issuer of the certificate that a host shows, without a check of it.
ISSUER = """
import socket, ssl, sys
context = ssl._create_unverified_context()
with socket.create_connection((sys.argv[1], 443), 10) as stream:
    with context.wrap_socket(stream, server_hostname=sys.argv[1]) as secure:
        print(b"Test CA" in secure.getpeercert(True))
"""

UPGRADE = """
import socket, ssl, sys
with socket.create_connection((sys.argv[1], 443), 10) as stream:
    with ssl.create_default_context().wrap_socket(stream, server_hostname=sys.argv[1]) as secure:
        request = f"GET / HTTP/1.1\\r\\nHost: {sys.argv[1]}\\r\\nConnection: Upgrade\\r\\nUpgrade: echo\\r\\n\\r\\n"
        secure.sendall(request.encode())
        reply = secure.makefile("rb")
        assert b" 101 " in reply.readline()
        while reply.readline().strip():
            pass
        secure.sendall(b"both ways\\n")
        print(reply.readline().decode().strip())
"""

# Holds a connection open in the background, and notes when it ended.
HOLD = """
import os, pathlib, socket, sys
stream = socket.create_connection((sys.argv[1], 80), 10)
if os.fork() == 0:
    os.setsid()
    for descriptor in range(3):
        os.close(descriptor)
    try:
        stream.recv(1)
    except OSError:
        pass
    pathlib.Path("/tmp/ended").touch()
"""


class Lab:
    def __init__(self, args, report):
        self.report = report
        self.directory = report.directory / "upstream"
        self.directory.mkdir()
        authority = signed(self.directory, "page", "DNS:*.capsid.test")
        world = World(DNS, WEB)
        report.defer(world.close)
        world.serve(
            report.directory / "internet.log", egress_upstream.__file__, self.directory
        )
        root = report.state()
        self.session = CliSession(
            args.capsid,
            root,
            report.directory,
            args.assets,
            daemon_args=(
                *("--dns-upstream", DNS),
                *("--seal-file", seal_key(args.capsid, report.root / "seal")),
            ),
            # The gateway trusts what its host trusts.
            environment={"SSL_CERT_FILE": str(authority)},
        )
        report.defer(self.session.stop_daemon)
        report.defer(self.session.remove_everything)
        self.session.start()
        self.session.import_image(args.python_layout, PYTHON_BASE)
        self.secret = self.session.json("secret", "put", "api", input=SECRET)

    def start(self, name, *options, image=PYTHON_BASE):
        self.session.command(
            *("run", "--detach", "--name", name, "--memory-mib", 256),
            *("--writable-mib", 128, *options, image, "--", *IDLE),
        )
        self.running(name)

    def running(self, name):
        self.session.wait(
            lambda: self.session.inspect(name)["observed"]["kind"] == "running", 120
        )

    def python(self, sandbox, program, *arguments):
        return self.session.command(
            "exec", sandbox, "--", PYTHON, "-c", program, *arguments
        )

    def fetch(self, sandbox, url, **headers):
        return json.loads(self.python(sandbox, FETCH, url, json.dumps(headers)))

    def seen(self, name):
        path = self.directory / name
        return path.read_text().splitlines() if path.exists() else []


def hosts(lab):
    """One sandbox that names its hosts itself, one of them with a secret."""
    lab.start(
        *("agent", "--allow-host", "page.capsid.test:80"),
        *("--allow-host", "page.capsid.test"),
        *("--secret-host", "API_KEY=api@api.capsid.test"),
    )
    page = lab.fetch("agent", "http://page.capsid.test/page")
    assert page["status"] == 200 and page["Authorization"] is None, page
    assert lab.python("agent", ISSUER, "page.capsid.test").strip() == "True"
    lab.report.check("an allowed host is reached by name, and its TLS isn't opened")

    api = lab.fetch(
        *("agent", "https://api.capsid.test/v1/models"),
        **{"Authorization": "Bearer mine", "X-Api-Key": "mine", "Cookie": "mine"},
    )
    assert api["status"] == 200, api
    assert api["Authorization"] == f"Bearer {SECRET}", api
    assert api["X-Api-Key"] is None and api["Cookie"] == "mine", api
    inside = lab.session.command(
        "exec", "agent", "--", "/bin/sh", "-c", "env; cat /run/capsid/trust/ca.pem"
    )
    assert "API_KEY=" in inside and SECRET not in inside, inside
    lab.report.check("a request gets the secret outside, in place of the program's own")
    other = lab.fetch("agent", "https://api.capsid.test/", Host="page.capsid.test")
    assert other["status"] == 421, other
    assert lab.python("agent", UPGRADE, "api.capsid.test").strip() == "both ways"
    lab.report.check("a connection names one host only, and may switch protocols")

    for url in (
        "https://other.capsid.test/",
        "http://api.capsid.test/",
        f"http://{WEB}/",
        "http://169.254.169.254/",
    ):
        refused = lab.fetch("agent", url)
        assert refused["status"] is None, (url, refused)
    assert "other.capsid.test" not in lab.seen("names"), lab.seen("names")
    lab.report.check("nothing else is reached, and no other name leaves the host")

    def reported():
        status = lab.session.json("egress", "status", "agent")
        reached = {row["host"]: row["traffic"] for row in status["hosts"]}
        refused = {row["host"] for row in status["refusals"]}
        return "other.capsid.test" in refused and reached.get("api.capsid.test")

    traffic = lab.session.wait(reported, 30)
    assert traffic["requests"] >= 2, traffic
    lab.report.check("the status shows what was reached and what was refused")


def version(record):
    reference = record["reference"]
    return f"{reference['id']}:{reference['revision']}"


def policy(lab):
    """A named policy that changes while a sandbox uses it."""
    session = lab.session
    path = lab.report.root / "policy.json"
    rule = {"secret": "api", "host": "api.capsid.test", "form": "x-api-key"}

    def put(*options, **fields):
        path.write_text(json.dumps(fields))
        return session.json("egress", "put", "tools", "--file", path, *options)

    entry = put(reach=[], secrets=[{**rule, "paths": ["/v1/*"], "methods": ["GET"]}])
    lab.start("follower", "--egress-policy", "tools")
    allowed = lab.fetch("follower", "https://api.capsid.test/v1/models")
    assert allowed["X-Api-Key"] == SECRET, allowed
    for path_below in ("/v2/models", "/v1/%2e%2e/admin"):
        refused = lab.fetch("follower", f"https://api.capsid.test{path_below}")
        assert refused["status"] == 403, refused
    assert lab.fetch("follower", "http://page.capsid.test/")["status"] is None
    lab.report.check("a rule covers its own paths only")

    session.json(
        *("secret", "put", "api", "--expect", version(lab.secret)), input=CHANGED
    )
    put(
        *("--expect", version(entry)),
        reach=["page.capsid.test:80"],
        secrets=[rule],
    )

    def followed():
        page = lab.fetch("follower", "http://page.capsid.test/")
        api = lab.fetch("follower", "https://api.capsid.test/v2/models")
        return page["status"] == 200 and api.get("X-Api-Key") == CHANGED

    session.wait(followed, 30)
    lab.report.check("a sandbox follows its policy and the values of its secrets")


def images(lab):
    """The certificate that programs trust stays out of images."""
    digest = "find /etc/ssl /usr/local/share/ca-certificates -type f -exec sha256sum {} + | sort"

    def files(sandbox):
        return lab.session.command("exec", sandbox, "--", "/bin/sh", "-c", digest)

    lab.start("plain", "--egress", "none")
    lab.session.command("commit", "agent", "committed")
    lab.start("again", "--egress", "none", image="committed")
    assert files("again") == files("plain") != files("agent")
    lab.report.check("a commit has the certificates of its image")


def forks(lab):
    """A fork goes on with the hosts of its source."""
    lab.session.command("checkpoint", "create", "agent", "--name", "saved")
    lab.session.command("checkpoint", "fork", "saved", "--name", "fork")
    lab.running("fork")
    api = lab.fetch("fork", "https://api.capsid.test/fork")
    assert api["Authorization"] == f"Bearer {CHANGED}", api
    assert lab.fetch("fork", "https://other.capsid.test/")["status"] is None
    lab.report.check("a fork has the same network and trusts the same gateway")


def changes(lab):
    """A sandbox changes while it runs, and a change holds once its call returns."""
    session = lab.session
    lab.start("changed", "--egress", "closed", "--lifetime", "1h")
    # Before it connected anywhere.
    session.command("set", "changed", "--allow-host", "page.capsid.test:80")
    api = "https://api.capsid.test/changed"
    assert lab.fetch("changed", api)["status"] is None
    session.command("set", "changed", "--secret-host", "api@api.capsid.test")
    opened = lab.fetch("changed", api)
    assert opened["Authorization"] == f"Bearer {CHANGED}", opened
    session.command("set", "changed", "--deny-host", "api.capsid.test")
    assert lab.fetch("changed", api)["status"] is None
    assert lab.fetch("changed", "http://page.capsid.test/")["status"] == 200
    lab.report.check("hosts and secrets come and go while a sandbox runs")

    def ended():
        return session.command(
            *("exec", "changed", "--", "/bin/sh", "-c"),
            "test ! -e /tmp/ended || echo ended",
        )

    session.command("set", "changed", "--egress", "public")
    assert lab.fetch("changed", "http://other.capsid.test/")["status"] == 200
    lab.python("changed", HOLD, "page.capsid.test")
    assert ended() == ""
    session.command("set", "changed", "--egress", "closed")
    assert lab.fetch("changed", "http://page.capsid.test/")["status"] is None
    session.wait(ended, 10)
    lab.report.check("closing the network also ends the connections")

    session.command("fork", "changed", "--name", "copy")
    assert lab.fetch("copy", "http://page.capsid.test/")["status"] is None
    session.command("set", "copy", "--allow-host", "page.capsid.test:80")
    assert lab.fetch("copy", "http://page.capsid.test/")["status"] == 200
    lab.report.check("a fork starts as its source was changed")

    session.command("set", "changed", "--tag", "kind=agent", "--lifetime", "3s")
    tagged = session.json("ps", "--tag", "kind=agent")
    assert [each["spec"]["name"] for each in tagged] == ["changed"], tagged
    session.wait(
        lambda: session.inspect("changed")["observed"]["kind"] == "stopped", 60
    )
    lab.report.check("a sandbox ends when its changed lifetime does")


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", python_layout=PYTHON_LAYOUT
    ).parse_args()
    reenter_namespace()
    with suite(args) as report:
        lab = Lab(args, report)
        hosts(lab)
        policy(lab)
        images(lab)
        forks(lab)
        changes(lab)
        report.succeed()


if __name__ == "__main__":
    main()
