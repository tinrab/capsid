#!/usr/bin/env python3
"""Certificates for route hosts from Pebble, a test ACME CA, through TLS-ALPN-01.

A route's host gets a certificate and a client that trusts Pebble reaches the
route over HTTPS; the leader renews it before it expires and the edge serves
the new one. A host that Pebble can't validate fails with its error and waits
before the next try. A certificate in the edge's own directory wins for its
name, and no ACME certificate is ordered for it. A second edge on a worker
serves the same certificate, and after a restart without a controller it
serves what it kept.
"""

import json
import os
import socket
import ssl
import subprocess
import urllib.request

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_http import listening, unused_port
from acceptance_process import stop
from acceptance_suite import suite
from certificate_fixture import self_signed, signed
from cli_session import CliSession, seal_key
from cluster_fixture import Cluster
from host_prerequisites import prerequisites, tools
from service_programs import SERVER

# Pebble's certificates last this long, so a renewal happens during the run.
LIFETIME_SECONDS = 120


def served(port, host, cafile):
    """The DER of the leaf the edge at `port` presents for `host` to a client
    that trusts `cafile`, or None when the handshake fails."""
    context = ssl.create_default_context(cafile=str(cafile))
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=10) as raw:
            with context.wrap_socket(raw, server_hostname=host) as stream:
                return stream.getpeercert(binary_form=True)
    except (OSError, ssl.SSLError):
        return None


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    args = parser.parse_args()

    def missing():
        return tools("pebble", "pebble-challtestsrv", "openssl") or prerequisites()

    with suite(args, requires=missing) as report:
        root, output = report.root, report.directory
        state = report.state()
        files = root / "files"
        files.mkdir(mode=0o700)
        own = root / "own"
        own.mkdir(mode=0o700)
        edge, second = unused_port(), unused_port()
        acme, management = unused_port(), unused_port()
        dns, dns_management = unused_port(), unused_port()

        # Pebble's own HTTPS certificate, whose CA `--roots` trusts.
        authority = signed(files, "pebble", "IP:127.0.0.1", "DNS:localhost")
        own_certificate = self_signed(own, "own", "DNS:own.acme.apps.example")
        (files / "pebble.json").write_text(
            json.dumps(
                {
                    "pebble": {
                        "listenAddress": f"127.0.0.1:{acme}",
                        "managementListenAddress": f"127.0.0.1:{management}",
                        "certificate": str(files / "pebble.crt"),
                        "privateKey": str(files / "pebble.key"),
                        "httpPort": unused_port(),
                        # The CA checks TLS-ALPN-01 at the controller's edge.
                        "tlsPort": edge,
                        "ocspResponderURL": "",
                        "externalAccountBindingRequired": False,
                        "certificateValidityPeriod": LIFETIME_SECONDS,
                    }
                }
            )
        )
        environment = {**os.environ, "PEBBLE_VA_NOSLEEP": "1", "PEBBLE_AUTHZREUSE": "0"}

        def background(name, argv):
            log = (output / f"{name}.log").open("wb")
            child = subprocess.Popen(
                argv, stdout=log, stderr=subprocess.STDOUT, env=environment
            )
            report.defer(stop, child)

        # Every name resolves to 127.0.0.1 unless the suite says otherwise.
        background(
            "challtestsrv",
            [
                "pebble-challtestsrv",
                *("-defaultIPv4", "127.0.0.1", "-defaultIPv6", ""),
                *("-dns01", f"127.0.0.1:{dns}"),
                *("-management", f"127.0.0.1:{dns_management}"),
                *("-http01", "", "-https01", "", "-tlsalpn01", "", "-doh", ""),
            ],
        )
        background(
            "pebble",
            ["pebble", "-config", files / "pebble.json"]
            + ["-dnsserver", f"127.0.0.1:{dns}"],
        )

        key = seal_key(args.capsid, root / "seal.key")
        session = CliSession(
            args.capsid,
            state,
            output,
            args.assets,
            daemon_args=[
                *("--seal-file", key),
                *("--edge", f"127.0.0.1:{edge}", "--edge-acme"),
                *("--edge-certificates", own),
            ],
        )
        cluster = Cluster(report, session, 1, cpus=None)
        session.start()
        session.wait(lambda: listening(f"127.0.0.1:{acme}"), timeout=30)
        pebble = ssl.create_default_context(cafile=authority)

        def pebble_get(path):
            url = f"https://127.0.0.1:{management}{path}"
            with urllib.request.urlopen(url, context=pebble, timeout=10) as response:
                return response.read()

        issuer = files / "issuer.pem"
        issuer.write_bytes(pebble_get("/roots/0"))

        session.command(
            *("certificate", "acme", "put"),
            *("--directory", f"https://127.0.0.1:{acme}/dir"),
            *("--contact", "ops@example.com", "--agree-terms"),
            *("--roots", authority),
        )
        session.command("profile", "put", "customer", "--hosts", "apps.example")
        session.command("project", "create", "acme", "--profile", "customer")
        session.import_image(LAYOUT, "base", "--project", "acme")
        manifest = root / "web.toml"
        manifest.write_text(
            f"""name = "web"
kind = "service"
image = "base"
replicas = 1
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {json.dumps(SERVER)}]
exposed_ports = [8080]
[environment]
VALUE = "acme-web"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
[readiness]
kind = "tcp"
port = 8080
"""
        )
        session.command("--project", "acme", "deploy", manifest, timeout=150)
        for name in ("web", "bad", "own"):
            session.command(
                *("--project", "acme", "route", "put", name),
                *("--service", "web", "--port", "8080"),
            )
        api_key = session.json("--project", "acme", "key", "create", "app")["secret"]
        web, bad, ours = (f"{name}.acme.apps.example" for name in ("web", "bad", "own"))

        # Pebble reaches this name at an address where no edge listens.
        request = urllib.request.Request(
            f"http://127.0.0.1:{dns_management}/add-a",
            data=json.dumps({"host": f"{bad}.", "addresses": ["127.0.0.2"]}).encode(),
            method="POST",
        )
        urllib.request.urlopen(request, timeout=10).close()

        def certificate(host):
            return session.json("certificate", "inspect", host, expected=None)

        def state_of(host):
            found = certificate(host)
            return found and found["state"]

        session.wait(lambda: state_of(web) == "ready", timeout=120)
        first = session.wait(lambda: served(edge, web, issuer), timeout=30)
        answered = subprocess.run(
            [
                *("curl", "--silent", "--show-error", "--max-time", "60"),
                *("--cacert", issuer, "--resolve", f"{web}:{edge}:127.0.0.1"),
                *("--header", f"Authorization: Bearer {api_key}"),
                f"https://{web}:{edge}/data",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        report["first"] = certificate(web)
        report.check(
            "a route's host gets a certificate from the CA and serves HTTPS with it",
            answered.stdout == "acme-web\n",
        )
        routes = session.json("--project", "acme", "route", "ls")
        report.check(
            "the project sees its host's certificate",
            any(
                route["host"] == web and route.get("certificate") == "ready"
                for route in routes
            ),
        )

        failed = session.wait(
            lambda: (
                (found := certificate(bad)) and found.get("failures", 0) >= 1 and found
            ),
            timeout=120,
        )
        report["failed"] = failed
        report.check(
            "a host the CA can't validate fails with its error and waits",
            failed["state"] == "failed"
            and bool(failed.get("error"))
            and failed.get("next_try_at") is not None,
        )

        report.check(
            "the edge's own certificate wins, and nothing is ordered for it",
            certificate(ours) is None
            and served(edge, ours, own_certificate) is not None,
        )

        session.wait(
            lambda: (now := served(edge, web, issuer)) is not None and now != first,
            timeout=LIFETIME_SECONDS + 60,
        )
        renewed = certificate(web)
        report["renewed"] = renewed
        report.check(
            "the leader renews the certificate before it expires, and the edge serves the new one",
            renewed["state"] == "ready",
        )

        # A second edge, on a worker.
        worker_edge = ["--edge", f"127.0.0.1:{second}", "--edge-acme"]
        [node] = cluster.up(arguments=worker_edge)
        session.command("node", "allow-edge", node)
        session.wait(
            lambda: served(second, web, issuer) == served(edge, web, issuer), timeout=60
        )
        report.check("a second edge serves the same certificate")

        session.stop_daemon()
        kept = served(second, web, issuer)
        cluster.restart(
            0,
            arguments=worker_edge,
            expect_online=False,
        )
        restarted = session.wait(
            lambda: served(second, web, issuer), timeout=60, daemon=False
        )
        report.check(
            "an edge restarted without a controller serves the certificate it kept",
            kept is not None and restarted == kept,
        )

        session.start()
        session.command("--project", "acme", "workload", "rm", "web", timeout=90)
        cluster.close()
        report.succeed()


if __name__ == "__main__":
    main()
