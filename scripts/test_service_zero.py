#!/usr/bin/env python3
"""Wake services from zero through two proxies and the leader, over HTTP and TCP,
while proxies and the leader fail."""

import concurrent.futures
import http.client
import json
import os
import signal
import socket
import subprocess
import time
from types import SimpleNamespace

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster
from service_programs import SERVER

DOWN_WINDOW = 4


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-sz-") as report:
        root, output = report.root, report.directory
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            worker=False,
        )
        cluster = Cluster(report, session, 2, cpus=4, shared=True)
        proxies = [
            SimpleNamespace(
                root=root / f"proxy{index}",
                address=f"127.0.0.{index + 4}",
                port=unused_port(),
                daemon=None,
            )
            for index in range(2)
        ]
        for proxy in proxies:
            cluster.observe(proxy)
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=16)
        report.defer(lambda: pool.shutdown(wait=False, cancel_futures=True))
        streams = []

        @report.defer
        def close_streams():
            for stream in streams:
                stream.close()

        def inspect(name):
            return session.json("workload", "inspect", name)

        def desired(name):
            return inspect(name)["workload"]["desired_replicas"]

        def asleep(name):
            value = inspect(name)
            return value["workload"]["desired_replicas"] == 0 and all(
                entry["replica"]["state"]["kind"] == "removed"
                for entry in value["replicas"]
            )

        def deploy(name, port, source, extra=""):
            path = root / f"{name}.toml"
            path.write_text(
                f"""name = "{name}"
kind = "service"
image = "base"
replicas = 0
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {json.dumps(SERVER)}]
published_ports = ["127.0.0.1:{port}:8080"]
[environment]
VALUE = "{name}"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
[readiness]
kind = "tcp"
port = 8080
[autoscale]
min_replicas = 0
max_replicas = 3
scale_up_window_ms = 1000
scale_down_window_ms = {DOWN_WINDOW * 1000}
[autoscale.source]
{source}
{extra}"""
            )
            session.command("deploy", path, "-d")

        def get(address, port, path="/data"):
            client = http.client.HTTPConnection(address, port, timeout=70)
            try:
                client.request("GET", path)
                response = client.getresponse()
                return response.status, response.read()
            finally:
                client.close()

        def stream(proxy):
            client = http.client.HTTPConnection(proxy.address, proxy.port, timeout=70)
            client.request("GET", "/cgi-bin/stream")
            response = client.getresponse()
            assert response.status == 200 and response.read(5) == b"tick\n"
            streams.extend([response, client])
            return response

        def close_all():
            close_streams()
            streams.clear()

        def start_proxy(proxy):
            with (output / f"{proxy.root.name}.log").open("ab") as log:
                proxy.daemon = subprocess.Popen(
                    [
                        str(session.capsid),
                        "proxy",
                        "serve",
                        "--state-dir",
                        str(proxy.root),
                        "--service",
                        "web",
                        "--publish",
                        f"{proxy.address}:{proxy.port}:8080",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                )
            cluster.agents.append(proxy.daemon)

        def bound(proxy):
            assert proxy.daemon.poll() is None, "a proxy exited; see its log"
            status = proxy.root / "proxy-status.json"
            return status.exists() and json.loads(status.read_bytes())["bound"]

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        for index in range(2):
            cluster.join(index, timeout=90)
            cluster.start(
                index,
                ingress=f"127.0.0.{index + 2}:{unused_port()}",
                unjailed=args.diagnostic_unjailed,
            )
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        web_port, raw_port = unused_port(), unused_port()
        deploy(
            "web", web_port, 'kind = "http"\nconcurrency_per_replica = 1', "[http]\n"
        )
        deploy("raw", raw_port, 'kind = "connections"\nconnections_per_replica = 1')
        for proxy in proxies:
            grant = root / f"{proxy.root.name}-grant.json"
            session.command("cluster", "token", "--role", "proxy", "--output", grant)
            joined = subprocess.run(
                [
                    str(session.capsid),
                    "--json",
                    "proxy",
                    "join",
                    "--state-dir",
                    str(proxy.root),
                    "--enrollment-file",
                    str(grant),
                ],
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            assert joined.returncode == 0, joined.stderr
            start_proxy(proxy)
        for proxy in proxies:
            session.wait(lambda proxy=proxy: bound(proxy), timeout=60)
        assert asleep("web") and asleep("raw")

        started = time.monotonic()
        assert get(proxies[0].address, proxies[0].port) == (200, b"web\n")
        report["http_wake_seconds"] = time.monotonic() - started
        assert asleep("raw")
        report.check("an http request to a proxy wakes a service on another worker")

        started = time.monotonic()
        with socket.create_connection(("127.0.0.1", raw_port), timeout=70) as early:
            early.sendall(b"GET /data HTTP/1.0\r\n\r\n")
            reply = b""
            while part := early.recv(4096):
                reply += part
        report["tcp_wake_seconds"] = time.monotonic() - started
        report.check(
            "a tcp connection waits for a replica, with what it sent",
            reply.endswith(b"raw\n"),
        )

        session.wait(lambda: asleep("web") and asleep("raw"), timeout=60)
        report.check("both services return to zero when nobody uses them")

        statuses = []
        for index in range(8):
            proxy = proxies[index % 2]
            statuses.append(get(proxy.address, proxy.port))
            # Around the moment when the last replica is withdrawn.
            time.sleep(DOWN_WINDOW - 0.6 + index * 0.25)
        report["around_zero"] = [status for status, _ in statuses]
        report.check(
            "requests on the way to zero are all answered",
            all(reply == (200, b"web\n") for reply in statuses),
        )

        session.wait(lambda: asleep("web"), timeout=60)
        held = socket.create_connection(("127.0.0.1", raw_port), timeout=70)
        streams.append(held)
        held.sendall(b"GET /cgi-bin/stream HTTP/1.0\r\n\r\n")
        assert held.recv(1)
        deadline = time.monotonic() + DOWN_WINDOW * 2
        while time.monotonic() < deadline:
            assert desired("raw") == 1
            time.sleep(0.5)
        close_all()
        report.check("an open connection keeps a service up")

        stream(proxies[0])
        session.wait(lambda: desired("web") == 1, timeout=30)
        proxies[1].daemon.send_signal(signal.SIGSTOP)
        # Its last report has to be out of date.
        session.wait(
            lambda: inspect("web")["autoscale"]["status"]["missing"], timeout=30
        )
        loads = [pool.submit(stream, proxies[0]) for _ in range(2)]
        for load in loads:
            load.result(timeout=70)
        session.wait(lambda: desired("web") == 3, timeout=60)
        close_all()
        deadline = time.monotonic() + DOWN_WINDOW * 3
        while time.monotonic() < deadline:
            assert desired("web") == 3
            time.sleep(0.5)
        report.check("with a proxy cut off, a service scales up and not down")
        proxies[1].daemon.send_signal(signal.SIGCONT)
        session.wait(lambda: asleep("web"), timeout=90)
        report.check("once the proxy is back, the service scales down")

        for _ in range(2):
            stream(proxies[0])
        session.wait(lambda: desired("web") == 2, timeout=60)
        session.crash_daemon()
        time.sleep(DOWN_WINDOW)
        session.start()
        deadline = time.monotonic() + DOWN_WINDOW * 2
        while time.monotonic() < deadline:
            assert desired("web") >= 2
            time.sleep(0.5)
        report.check("the count doesn't fall when the leader is killed under load")
        close_all()
        session.wait(lambda: asleep("web") and asleep("raw"), timeout=90)

        session.crash_daemon()
        requests = [pool.submit(get, proxy.address, proxy.port) for proxy in proxies]
        time.sleep(2)
        assert not any(request.done() for request in requests)
        session.start()
        replies = [request.result(timeout=70) for request in requests]
        report["after_the_leader"] = [
            [status, body.decode()] for status, body in replies
        ]
        report.check(
            "requests held while there is no leader are answered by the next one",
            all(reply == (200, b"web\n") for reply in replies),
        )
        for name in ("web", "raw"):
            session.command("workload", "rm", name)
        report.succeed()


if __name__ == "__main__":
    main()
