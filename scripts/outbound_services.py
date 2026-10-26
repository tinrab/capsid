"""Published-service acceptance through the existing outbound worker fixture."""

import http.client
import json
import socket
import subprocess
from types import SimpleNamespace

from acceptance_http import unused_port
from acceptance_network import command, stop
from node_observer import NodeObserver

SERVER = r"""/bin/busybox mkdir -p /tmp/www/cgi-bin
/bin/busybox cat > /tmp/www/cgi-bin/query <<'CGI'
#!/bin/sh
/bin/busybox sleep 0.3
printf 'Content-Type: text/plain\r\n\r\n'
exec /app/private-network query db:5432
CGI
/bin/busybox chmod 755 /tmp/www/cgi-bin/query
echo api-ready
exec /bin/busybox httpd -f -p 8080 -h /tmp/www
"""


def qualify(session, root, output, network, wait, checked, observers):
    """Own one declarative API, service proxy, forwarder, and log follower."""
    host_port, proxy_port, forward_port = [unused_port() for _ in range(3)]
    manifest = root / "outbound-web.toml"
    manifest.write_text(
        'name = "outbound-web"\nkind = "service"\nimage = "api"\n'
        'replicas = 1\negress = "none"\nentrypoint = "/bin/sh"\n'
        f'command = ["-c", {json.dumps(SERVER)}]\n'
        f'publish = ["127.0.0.1:{host_port}:8080"]\n'
        '[resources]\ncpu = 1\nmemory = "256MiB"\nwritable = "64MiB"\n'
        f'[private_network]\nnetwork = "{network}"\nallow = ["db:5432"]\n'
        '[placement]\nmode = "cluster"\n[placement.labels]\npool = "worker0"\n'
    )
    children = []

    def spawn(label, *argv):
        path = output / f"{label}.log"
        with path.open("wb") as log:
            child = subprocess.Popen(
                [str(session.cell), *map(str, argv)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=session.environment,
            )
        children.append(child)
        return child, path

    def fetch(port):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            connection.request("GET", "/cgi-bin/query")
            response = connection.getresponse()
            return response.status == 200 and response.read() == b"cell-private\n"
        finally:
            connection.close()

    def running():
        workload = json.loads(session.command("workload", "inspect", "outbound-web"))
        return next(
            (
                row["instance"]
                for row in workload["replicas"]
                if row["instance"] and row["instance"]["observed"]["kind"] == "running"
            ),
            None,
        )

    try:
        session.command("deploy", manifest, "-d", "--json")
        instance = wait(running)
        wait(lambda: fetch(host_port))
        checked(
            "controller_publisher_reaches_a_declared_service_over_outbound_worker_ingress"
        )

        proxy_root, grant = root / "service-proxy", root / "service-proxy-grant.json"
        session.command("cluster", "token", "--role", "proxy", "--output", grant)
        command(
            session.cell,
            "proxy",
            "join",
            "--state-dir",
            proxy_root,
            "--enrollment-file",
            grant,
        )
        proxy, _ = spawn(
            "service-proxy",
            "proxy",
            "serve",
            "--state-dir",
            proxy_root,
            "--service",
            "outbound-web",
            "--publish",
            f"127.0.0.1:{proxy_port}:8080",
        )
        observers.append(NodeObserver(SimpleNamespace(root=proxy_root, daemon=proxy)))
        wait(lambda: fetch(proxy_port))
        checked(
            "enrolled_service_proxy_delivers_published_traffic_over_the_worker_outbound_session"
        )

        forward, _ = spawn(
            "port-forward",
            "--socket",
            session.socket_path,
            "forward",
            instance["id"],
            f"{forward_port}:8080",
        )
        wait(lambda: fetch(forward_port))
        with socket.create_connection(("127.0.0.1", forward_port), timeout=5) as stream:
            stream.sendall(
                b"GET /cgi-bin/query HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n"
            )
            stream.shutdown(socket.SHUT_WR)
            with http.client.HTTPResponse(stream) as response:
                response.begin()
                assert response.status == 200 and response.read() == b"cell-private\n"
        checked("outbound_tcp_half_close_preserves_a_delayed_application_response")
        session.execute("forward", instance["id"], "0:9090", expected=1)
        stop(forward)
        checked(
            "outbound_declared_port_forwarding_works_and_undeclared_ports_are_rejected"
        )

        follow, path = spawn(
            "live-logs",
            "--socket",
            session.socket_path,
            "logs",
            "-f",
            instance["id"],
        )
        wait(lambda: "api-ready" in path.read_text())
        assert follow.poll() is None, path.read_text()
        stop(follow)
        assert session.inspect(instance["id"])["attempt"] == instance["attempt"]
        checked(
            "outbound_live_logs_can_be_cancelled_without_changing_the_service_attempt"
        )
    finally:
        for child in reversed(children):
            stop(child)
        declarations = json.loads(session.command("workload", "ls", "--json"))
        if any(row["name"] == "outbound-web" for row in declarations):
            session.command("workload", "rm", "outbound-web", timeout=120)
