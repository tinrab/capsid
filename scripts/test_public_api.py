#!/usr/bin/env python3
"""Reach a cluster's API through the route to it at its edges, as a client on
the internet would: a URL with a certificate the client trusts, commands,
copies, and TCP forwards through any edge, to whichever controller leads."""

import json
import socket
import ssl
import subprocess
import time

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from cluster_fixture import free_endpoint

DOMAIN = "capsid.localhost"

# The project's names, below its name and the profile's domain. Names under
# `localhost` resolve to the loopback address without DNS.
PROJECT_DOMAIN = f"ops.{DOMAIN}"

HOST = f"api.{PROJECT_DOMAIN}"

ECHO_PORT = 7100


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


def status(port, path, trusted, headers=None):
    """The status of a GET through the edge at `port`."""
    context = ssl.create_default_context(cafile=trusted)
    with socket.create_connection(("127.0.0.1", port), timeout=30) as raw:
        with context.wrap_socket(raw, server_hostname=HOST) as stream:
            lines = [f"GET {path} HTTP/1.1", f"Host: {HOST}", "Connection: close"]
            lines += [f"{name}: {value}" for name, value in (headers or {}).items()]
            stream.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            answer = stream.makefile("rb").readline().decode()
    return int(answer.split()[1])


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
            status(followers[0].edge, "/v1/whoami", trusted) == 401,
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

        # The leader stops with its edge; the others reach its successor.
        current.stop_daemon()
        survivor = next(c for c in followers if running(c))
        after = remote(survivor.edge, "agent")
        started = time.monotonic()
        after.wait(
            lambda: (
                after.execute(
                    "exec", "box", "--", "/bin/busybox", "true", expected=None
                ).returncode
                == 0
            ),
            180,
            description="the API through an edge after the leader stopped",
            daemon=False,
        )
        report["successor_seconds"] = time.monotonic() - started
        report.check("an edge reaches the leader that follows a stopped one")
        report.succeed()


if __name__ == "__main__":
    main()
