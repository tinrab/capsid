#!/usr/bin/env python3
"""Call services of two projects through two edges: names, API keys, limits that
hold across edges, waking from zero, TLS, requests while the leader is down, and
routes for people, who come in with a link from `capsid open`."""

import concurrent.futures
import http.client
import json
import os
import shlex
import socket
import ssl
import subprocess
import time

from acceptance_arguments import suite_parser
from acceptance_http import follow, unused_port
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint
from service_programs import SERVER

# What the docs promise for a removed key.
REVOCATION_SECONDS = 5

# Answers one upgrade on each connection, and then says what it hears.
UPGRADE = r"""#!/bin/sh
while read -r line && [ "$line" != "$(printf '\r')" ]; do :; done
printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n'
exec /bin/busybox cat
"""
# Says which cookies a request brought.
COOKIES = """#!/bin/sh
echo Content-Type: text/plain
echo
echo "$HTTP_COOKIE"
"""
PROGRAM = (
    f"mkdir -p /tmp/www/cgi-bin; printf %s {shlex.quote(COOKIES)} > /tmp/www/cgi-bin/cookies; "
    "/bin/busybox chmod +x /tmp/www/cgi-bin/cookies; "
    f"printf %s {shlex.quote(UPGRADE)} > /tmp/upgrade; "
    "/bin/busybox chmod +x /tmp/upgrade; "
    "/bin/busybox nc -lk -p 8081 -e /tmp/upgrade & " + SERVER
)


def certificate(directory, name):
    """A self-signed certificate for `name` and one level of names below it."""
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "ec", "-nodes", "-days", "2"]
        + ["-pkeyopt", "ec_paramgen_curve:prime256v1", "-subj", f"/CN={name}"]
        + ["-addext", f"subjectAltName=DNS:{name},DNS:*.{name}"]
        + ["-keyout", str(directory / "site.key"), "-out", str(directory / "site.crt")],
        check=True,
        capture_output=True,
    )


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()
    with suite(args, "capsid-eg-") as report:
        root, output = report.root, report.directory
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        certificates = root / "certificates"
        certificates.mkdir(mode=0o700)
        certificate(certificates, "acme.apps.example")
        plain, secure = unused_port(), unused_port()
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.assets.resolve(),
            daemon_args=["--edge", f"127.0.0.1:{plain}"]
            + ["--api-listen", free_endpoint(), "--seal-file", seal],
        )
        cluster = Cluster(report, session, 1, cpus=None)
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=16)
        report.defer(lambda: pool.shutdown(wait=False, cancel_futures=True))

        def call(
            host,
            path="/data",
            key=None,
            port=plain,
            headers=None,
            timeout=90,
            method="GET",
        ):
            if port == secure:
                context = ssl.create_default_context(cafile=certificates / "site.crt")
                client = http.client.HTTPSConnection(
                    "127.0.0.1", port, timeout=timeout, context=context
                )
                # Names the host in the handshake, not the address.
                client.connect = lambda: connect_tls(client, host, context)
            else:
                client = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
            sent = {"Host": host, **(headers or {})}
            if key:
                sent["Authorization"] = f"Bearer {key}"
            try:
                client.request(method, path, headers=sent)
                response = client.getresponse()
                return response.status, response.read().decode()
            finally:
                client.close()

        def connect_tls(client, host, context):
            http.client.HTTPConnection.connect(client)
            client.sock = context.wrap_socket(client.sock, server_hostname=host)

        def settled(expected, *arguments, timeout=30, **options):
            """Waits until a call answers with `expected`, and returns how long it took."""
            started = time.monotonic()
            session.wait(
                lambda: call(*arguments, **options)[0] == expected, timeout=timeout
            )
            return time.monotonic() - started

        def deploy(project, name, replicas, autoscale="", placement="", value=None):
            path = root / f"{project}-{name}.toml"
            path.write_text(
                f"""name = "{name}"
kind = "service"
image = "base"
replicas = {replicas}
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {json.dumps(PROGRAM)}]
{placement}
exposed_ports = [8080, 8081]
[environment]
VALUE = "{value or f"{project}-{name}"}"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
[readiness]
kind = "tcp"
port = 8080
{autoscale}"""
            )
            detach = ["-d"] if autoscale else []
            session.command("--project", project, "deploy", path, *detach, timeout=150)

        def route(project, name, *arguments, expected=0):
            return session.execute(
                "--json",
                "--project",
                project,
                "route",
                "put",
                name,
                *arguments,
                expected=expected,
            )

        def key(project, name, *arguments):
            created = session.json(
                "--project", project, "key", "create", name, *arguments
            )
            return created["secret"]

        session.start()
        session.command("profile", "set", "customer", "--hosts", "apps.example")
        for project in ("acme", "globex"):
            session.command("project", "create", project, "--profile", "customer")
            session.command(
                "--project",
                project,
                "image",
                "import",
                REPO / "fixtures/oci/hello",
                "--name",
                "base",
            )
            deploy(project, "web", 1)
            put = json.loads(
                route(project, "web", "--service", "web", "--port", "8080").stdout
            )
            assert put["host"] == f"web.{project}.apps.example", put
        acme, globex = "web.acme.apps.example", "web.globex.apps.example"
        ours, theirs = key("acme", "app"), key("globex", "app")
        settled(200, acme, key=ours)
        settled(200, globex, key=theirs)
        report.check(
            "two projects share an address, each with names of its own",
            call(acme, key=ours) == (200, "acme-web\n")
            and call(globex, key=theirs) == (200, "globex-web\n"),
        )
        report.check(
            "a key opens nothing of another project",
            call(globex, key=ours)[0] == 401
            and call(acme)[0] == 401
            and call(acme, key="csk_wrong")[0] == 401
            and call("web.nobody.apps.example", key=ours)[0] == 404,
        )
        stolen = route(
            "globex",
            "steal",
            *("--service", "web", "--port", "8080", "--host", acme, "--path", "/x"),
            expected=None,
        )
        report.check(
            "a project can't take the host of another",
            stolen.returncode != 0 and "globex.apps.example" in stolen.stderr,
        )

        session.command("--project", "acme", "key", "rm", "app")
        seconds = settled(401, acme, key=ours)
        report["revocation_seconds"] = seconds
        report.check("a removed key stops within seconds", seconds < REVOCATION_SECONDS)
        ours = key("acme", "second")
        settled(200, acme, key=ours)

        own = ["--service", "web", "--port", "8080", "--host", "shop.example"]
        early = route("acme", "own", *own, expected=None)
        session.command("project", "set", "acme", "--domain", "shop.example")
        route("acme", "own", *own)
        settled(200, "shop.example", key=ours)
        session.command("project", "set", "acme", "--remove-domain", "shop.example")
        settled(404, "shop.example", key=ours)
        report.check(
            "a project uses a domain of its own for as long as it has it",
            early.returncode != 0,
        )

        # Tokens reach the network API, which a cluster names.
        session.command("cluster", "init", "--endpoint", free_endpoint())

        def member(name, role):
            credentials = root / f"{name}.json"
            session.command(
                *("--project", "acme", "token", "create", name),
                *("--role", role, "--credentials", credentials),
            )
            return session.with_credentials(credentials)

        developer, viewer = member("ana", "developer"), member("vic", "viewer")
        page = "page.acme.apps.example"
        people = ["--service", "web", "--port", "8080", "--access", "people"]
        route("acme", "page", *people)
        settled(401, page)
        refused = call(page), call(page, headers={"Accept": "text/html"})
        report.check(
            "a route for people tells a browser the command that opens it",
            all(status == 401 for status, _ in refused)
            and "capsid open" not in refused[0][1]
            and f"capsid open 'http://{page}/data'" in refused[1][1],
        )
        link = developer.command(
            "open", "--print", f"http://{page}/cgi-bin/cookies?a=b"
        ).strip()
        entered = follow(link)
        cookie = entered[2]
        again = follow(link)
        seen = call(
            page, "/cgi-bin/cookies", headers={"Cookie": f"theme=dark; {cookie}"}
        )
        report["entered"] = {"first": entered[:2], "again": again, "seen": seen}
        report.check(
            "a link lets one browser in, and the service never sees its pass",
            entered[:2] == (303, "/cgi-bin/cookies?a=b")
            and again == (403, None, "")
            and seen == (200, "theme=dark\n"),
        )
        posted = [
            call(
                page,
                "/cgi-bin/cookies",
                headers={"Cookie": cookie, "Origin": origin},
                method="POST",
            )[0]
            for origin in (f"http://{page}", f"http://{acme}")
        ]
        report["posted"] = posted
        report.check(
            "a page of another host can't post with a pass", posted == [200, 403]
        )

        session.command("project", "create", "acme/ben")
        route("acme/ben", "page", *people)
        theirs_too = "page.ben.acme.apps.example"
        settled(401, theirs_too)
        link = developer.command("open", "--print", theirs_too).strip()
        # Nothing runs behind the route, so a 503 says that the pass got through.
        passed = call(theirs_too, headers={"Cookie": follow(link)[2]})[0]
        unseen = [
            viewer.execute("open", "--print", url, expected=None)
            for url in (theirs_too, "page.nobody.apps.example")
        ]
        report.check(
            "a developer opens a teammate's page, and a viewer isn't told it exists",
            passed == 503
            and call(theirs_too, headers={"Cookie": cookie})[0] == 401
            and all(answer.returncode != 0 for answer in unseen)
            and unseen[0].stderr.replace("ben.acme", "nobody") == unseen[1].stderr,
        )
        session.command("--project", "acme", "token", "revoke", "ana")
        seconds = settled(401, page, headers={"Cookie": cookie})
        report["withdrawn_seconds"] = seconds
        report.check(
            "a pass ends with the token that asked for it", seconds < REVOCATION_SECONDS
        )

        # A second edge, on a worker that has to be let in.
        node = cluster.join(0, timeout=90)
        cluster.start(
            0,
            labels=["place=far"],
            arguments=["--edge", f"127.0.0.1:{secure}"]
            + ["--edge-certificates", certificates],
        )
        time.sleep(2)
        refused = call(acme, key=ours, port=secure)
        session.command("node", "allow-edge", node)
        settled(200, acme, key=ours, port=secure)
        report.check(
            "a worker serves nothing before an operator allows it",
            refused[0] == 404,
        )
        report.check(
            "an edge ends TLS with the certificate of the host",
            call(acme, key=ours, port=secure) == (200, "acme-web\n"),
        )

        limited = ["--service", "web", "--port", "8080", "--concurrency", "2"]
        route("acme", "web", *limited, "--waiting", "8")
        time.sleep(2)
        started = time.monotonic()
        slow = [
            pool.submit(
                call, acme, "/cgi-bin/slow", key=ours, port=[plain, secure][index % 2]
            )
            for index in range(6)
        ]
        answers = [request.result(timeout=90) for request in slow]
        seconds = time.monotonic() - started
        report["limited"] = {"seconds": seconds, "answers": answers}
        # Each takes three seconds, so two at a time take nine.
        report.check(
            "a replica's limit holds across two edges",
            all(answer == (200, "slow\n") for answer in answers) and seconds > 8.5,
        )

        route(
            "acme",
            "web",
            *("--service", "web", "--port", "8080", "--concurrency", "1"),
            *("--waiting", "1", "--wait-timeout", "1s"),
        )
        time.sleep(2)
        slow = []
        for _ in range(3):
            slow.append(pool.submit(call, acme, "/cgi-bin/slow", key=ours))
            time.sleep(0.3)
        statuses = [request.result(timeout=90)[0] for request in slow]
        report["full"] = statuses
        report.check(
            "a request that waits too long gets 504, and one too many gets 503",
            statuses == [200, 504, 503],
        )

        route("acme", "web", "--service", "web", "--port", "8080")
        route("acme", "echo", "--service", "web", "--port", "8081")
        echo = "echo.acme.apps.example"
        session.wait(lambda: call(echo)[0] == 401, timeout=30)
        with socket.create_connection(("127.0.0.1", plain), timeout=10) as upgraded:
            upgraded.sendall(
                f"GET / HTTP/1.1\r\nHost: {echo}\r\nAuthorization: Bearer {ours}\r\n"
                "Connection: upgrade\r\nUpgrade: echo\r\n\r\n".encode()
            )
            reply = upgraded.makefile("rb")
            status = reply.readline()
            while reply.readline().strip():
                pass
            upgraded.sendall(b"both ways\n")
            heard = reply.readline()
        report.check(
            "an upgraded connection carries bytes both ways",
            b" 101 " in status and heard == b"both ways\n",
        )

        spoken = subprocess.run(
            ["curl", "--silent", "--show-error", "--http2", "--max-time", "30"]
            + ["--cacert", str(certificates / "site.crt")]
            + ["--resolve", f"{acme}:{secure}:127.0.0.1"]
            + ["--header", f"Authorization: Bearer {ours}"]
            + ["--write-out", "%{http_version}", f"https://{acme}:{secure}/data"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        report.check("clients can speak HTTP/2", spoken == "acme-web\n2")

        leaving = pool.submit(call, acme, "/cgi-bin/slow", key=ours)
        time.sleep(0.5)
        deploy("acme", "web", 1, value="acme-new")
        during = [call(acme, key=ours) for _ in range(5)]
        report["during_update"] = during
        report.check(
            "an update drops no request",
            leaving.result(timeout=90) == (200, "slow\n")
            and all(status == 200 for status, _ in during),
        )
        settled(200, acme, key=ours)

        deploy(
            "acme",
            "idle",
            0,
            """[autoscale]
min_replicas = 0
max_replicas = 2
scale_up_window_ms = 1000
scale_down_window_ms = 4000
[autoscale.source]
kind = "http"
concurrency_per_replica = 4
""",
        )
        route("acme", "idle", "--service", "idle", "--port", "8080")
        idle = "idle.acme.apps.example"
        session.wait(lambda: call(idle)[0] == 401, timeout=30)

        def desired():
            found = session.json("--project", "acme", "workload", "inspect", "idle")
            return found["workload"]["desired_replicas"]

        assert desired() == 0
        started = time.monotonic()
        waking = [
            pool.submit(call, idle, key=ours, port=[plain, secure][index % 2])
            for index in range(8)
        ]
        answers = [request.result(timeout=90) for request in waking]
        report["wake"] = {"seconds": time.monotonic() - started, "answers": answers}
        report.check(
            "requests at both edges wake a service and are all answered",
            all(answer == (200, "acme-idle\n") for answer in answers),
        )
        session.wait(lambda: desired() == 0, timeout=90)
        report.check("the service returns to zero when nobody calls it")

        # On the other worker, so that only the leader is gone.
        deploy("acme", "far", 1, placement='placement = { labels = { place = "far" } }')
        route("acme", "far", "--service", "far", "--port", "8080")
        far = "far.acme.apps.example"
        settled(200, far, key=ours, port=secure)
        session.stop_daemon()
        answers = [call(far, key=ours, port=secure, timeout=10) for _ in range(5)]
        refused = call(far, key="csk_wrong", port=secure, timeout=10)
        report["without_leader"] = answers
        report.check(
            "an edge serves and checks keys without a leader",
            all(answer == (200, "acme-far\n") for answer in answers)
            and refused[0] == 401,
        )
        session.start()
        settled(200, acme, key=ours, timeout=60)
        settled(200, acme, key=ours, port=secure, timeout=60)
        report.check("both edges serve again after the daemon's restart")

        def metered():
            totals = session.json("--project", "acme", "usage")
            return sum(
                total["milli"] for total in totals if total["meter"] == "route_requests"
            )

        report["requests"] = session.wait(metered, timeout=30)
        report.check("requests are on the project's account")
        for project, name in [
            ("acme", "web"),
            ("acme", "idle"),
            ("acme", "far"),
            ("globex", "web"),
        ]:
            session.command("--project", project, "workload", "rm", name, timeout=90)
        report.succeed()


if __name__ == "__main__":
    main()
