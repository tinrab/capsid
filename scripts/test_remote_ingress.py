#!/usr/bin/env python3
"""Exercise direct mTLS service ingress across real enrolled workers and Firecracker."""

import http.client
import json
import socket
import ssl
import subprocess
import time
import uuid
from types import SimpleNamespace

from acceptance_arguments import LAYOUT, suite_parser
from acceptance_http import close_all, free_endpoint, unused_port
from acceptance_http import fetch as fetch_from
from acceptance_http import fetch_ready as fetch
from acceptance_process import process, stop
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from guest_channel import forward, receive, receive_data, send, send_data
from service_programs import SERVER

REQUEST = b"GET /data HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"

# How long no controller runs: longer than a leader waits for a silent proxy.
LEADERLESS = 310


def main():
    args = suite_parser(__doc__, "capsid", "assets").parse_args()
    proxy_address, proxy_port = "127.0.0.4", unused_port()
    endpoints = [free_endpoint(f"127.0.0.{index + 2}") for index in range(2)]
    with suite(args) as report:
        root, report_dir = report.root, report.directory
        state = report.state()
        session = CliSession(args.capsid, state, report_dir, args.assets, worker=False)
        cluster = Cluster(report, session, 2, cpus=2, shared=True)
        workers = cluster.workers
        proxy = SimpleNamespace(root=root / "proxy", daemon=None)
        cluster.observe(proxy)
        port = unused_port()
        streams = []

        report.defer(close_all, streams)

        def run(*argv):
            result = subprocess.run(
                [str(session.capsid), "--json", *map(str, argv)],
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
                env=session.environment,
            )
            assert result.returncode == 0, (result.stdout, result.stderr)
            return json.loads(result.stdout)

        def start_agent(index, ingress=True):
            return cluster.start(index, ingress=endpoints[index] if ingress else False)

        def inspect(name="web"):
            return session.json("workload", "inspect", name)

        def running(count, name="web"):
            current = inspect(name)
            active = [
                r
                for r in current["replicas"]
                if r["replica"]["state"]["kind"]
                not in ("removed", "retiring", "deleting")
            ]
            instances = [
                r["instance"]
                for r in active
                if r["instance"] and r["instance"]["observed"]["kind"] == "running"
            ]
            return (
                instances if len(active) == count and len(instances) == count else None
            )

        def snapshot(instance):
            index = ids.index(instance["worker"])
            return json.loads(
                (
                    workers[index].root
                    / "attempts"
                    / instance["attempt"]
                    / "status.json"
                ).read_bytes()
            )

        def definition(value):
            file = root / f"web-{value}.toml"
            file.write_text(
                f'name = "web"\nkind = "service"\nimage = "base"\nreplicas = 1\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\nargv = ["-c", {json.dumps(SERVER)}]\npublished_ports = ["127.0.0.1:{port}:8080"]\n[environment]\nVALUE = "{value}"\n[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n[placement.labels]\npool = "compute"\n[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 10000\n'
            )
            return file

        def publisher():
            return json.loads((directory / "status.json").read_bytes())

        def new_stream():
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            assert response.status == 200 and response.read(5) == b"tick\n"
            streams.extend([response, connection])
            return response

        def member(state):
            """The certificate of the enrolled host in `state`, with its key."""
            saved = json.loads((state / "membership.json").read_bytes())
            return saved["certificate"]["certificate"], saved["key"]

        def controller():
            saved = json.loads((state / "cluster/credentials.json").read_bytes())
            return saved["certificates"]["member"]["certificate"], saved["key"]

        def context(credential):
            saved = json.loads((proxy.root / "membership.json").read_bytes())
            context = ssl.create_default_context(
                cadata=saved["cluster"]["ca_certificate"]
            )
            context.set_alpn_protocols(["capsid-service-ingress-v2"])
            file = root / "client.pem"
            file.touch(mode=0o600)
            file.write_text("".join(credential))
            context.load_cert_chain(file)
            return context

        def direct(replica, credential, **changes):
            """A stream to port 8080 of `replica` as its worker gives it to the
            host with `credential`."""
            saved = json.loads((directory / "workers.json").read_bytes())
            worker = saved["replicas"][replica["attempt"]]
            address, number = worker["ingress"]["endpoint"].rsplit(":", 1)
            stream = context(credential).wrap_socket(
                socket.create_connection((address, int(number)), timeout=3),
                server_hostname=f"worker-{worker['node']}.capsid.invalid",
            )
            try:
                call = {
                    "workload": workload,
                    "instance": replica["id"],
                    "attempt": replica["attempt"],
                    "port": 8080,
                }
                send(stream, call | changes)
                assert receive(stream)["accepted"]
                return stream
            except BaseException:
                stream.close()
                raise

        def refused(replica, credential, **changes):
            try:
                direct(replica, credential, **changes).close()
            except (ssl.SSLError, ConnectionError):
                return True
            return False

        def direct_request(replica):
            with direct(replica, controller()) as stream:
                return forward(stream, REQUEST)

        def direct_ready(replica):
            try:
                return b"200" in direct_request(replica)[:64]
            except (ssl.SSLError, ConnectionError):
                return False

        session.start()
        session.initialize_cluster()
        ids = [cluster.join(i, ["pool=compute"]) for i in range(2)]
        start_agent(0, ingress=False)
        before = json.loads((workers[0].root / "membership.json").read_bytes())[
            "certificate"
        ]["member"]
        session.import_image(LAYOUT, "base")
        file = definition("v1")
        session.command("deploy", file, "-d")
        session.wait(
            lambda: any(r["replica"].get("blocked") for r in inspect()["replicas"]),
            timeout=90,
        )
        report.check(
            "a published service waits while no worker takes connections",
            not any(r["instance"] for r in inspect()["replicas"]),
        )
        cluster.stop(0)
        start_agent(0)
        first = session.wait(lambda: running(1), timeout=90)[0]
        workload = inspect()["workload"]["id"]
        directory = state / "publishers" / workload
        session.wait(lambda: fetch(port) == b"v1\n", timeout=90)
        after = json.loads((workers[0].root / "membership.json").read_bytes())[
            "certificate"
        ]["member"]
        assert before["node"] == after["node"]
        report["worker_certificate_renewed"] = (
            before["certificate_sha256"] != after["certificate_sha256"]
        )
        assert not (state / "attempts" / first["attempt"]).exists()
        assert not (workers[0].root / "controller.db").exists()
        producer = publisher()["process"]
        report.check(
            "a worker restarted with an ingress keeps its identity, and the publisher serves HTTP from its VM"
        )
        start_agent(1)
        session.command("scale", "web", "--replicas", 2, "-d")
        current = session.wait(lambda: running(2), timeout=90)
        assert {i["worker"] for i in current} == set(ids)
        for instance in current:
            session.command(
                "exec",
                instance["id"],
                "--",
                "/bin/sh",
                "-c",
                f"echo {instance['worker']} > /tmp/www/data",
            )
        session.wait(lambda: len(publisher()["targets"]) == 2, timeout=90)
        report.check(
            "two replicas on two workers take turns behind one port",
            {fetch(port) for _ in range(8)} == {(node + "\n").encode() for node in ids},
        )
        grant = root / "proxy-grant.json"
        session.command("cluster", "token", "--role", "proxy", "--output", grant)
        run("proxy", "join", "--state-dir", proxy.root, "--enrollment-file", grant)
        with (report_dir / "proxy.log").open("wb") as log:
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
                    f"{proxy_address}:{proxy_port}:8080",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=session.environment,
            )
        cluster.agents.append(proxy.daemon)

        def proxy_response():
            assert proxy.daemon.poll() is None, (
                "enrolled proxy exited; inspect proxy.log"
            )
            try:
                return fetch_from(proxy_port, "/data", address=proxy_address)
            except (OSError, http.client.HTTPException):
                return None

        session.wait(proxy_response, timeout=90)
        report.check(
            "a proxy at another address reaches both workers over mTLS",
            {proxy_response() for _ in range(8)}
            == {(node + "\n").encode() for node in ids},
        )
        response = new_stream()
        vmms = [snapshot(i)["runtime"]["process"] for i in current]
        session.crash_daemon()
        assert response.read(5) == b"tick\n"
        assert fetch(port) in {(node + "\n").encode() for node in ids}
        assert proxy_response() in {(node + "\n").encode() for node in ids}
        assert all(process(p) for p in vmms) and process(producer)
        time.sleep(LEADERLESS)
        for ask in (lambda: fetch(port), proxy_response):
            assert {ask() for _ in range(8)} == {(node + "\n").encode() for node in ids}
        assert response.read(5) == b"tick\n"
        report.check(
            "new connections reach both workers through the port and the proxy long after the last controller"
        )
        session.start()
        session.wait(
            lambda: all(
                n["availability"] == "online"
                for n in session.json("cluster", "nodes")
                if n["id"] in ids
            ),
            timeout=90,
        )
        assert publisher()["process"] == producer and response.read(5) == b"tick\n"
        close_all(streams)
        report.check(
            "requests, open streams, the publisher, and the VMs outlive a killed controller"
        )
        assert stop(proxy.daemon, 30), "the proxy was killed"
        run("proxy", "release", "--state-dir", proxy.root)
        report.check(
            "the proxy serves from its own routes while no controller runs, and stops without ending a VM"
        )
        selected = current[0]
        assert b"200" in direct_request(selected)[:64]
        worker = member(workers[ids.index(selected["worker"])].root)
        report.check(
            "a worker's certificate, an undeclared port, and an old attempt reach no application",
            refused(selected, worker)
            and refused(selected, controller(), port=8081)
            and refused(selected, controller(), attempt=str(uuid.uuid4())),
        )
        # The worker hears of the release with its next table.
        session.wait(lambda: refused(selected, member(proxy.root)), 10)
        report.check("a proxy that has released its port no longer opens it")
        limit = session.json("limits")["connections_per_replica"]
        held = []

        def filled():
            try:
                while len(held) < limit:
                    held.append(direct(selected, controller()))
                    streams.append(held[-1])
            except (ssl.SSLError, ConnectionError):
                return False
            return True

        # An earlier request may hold its place for a moment longer.
        session.wait(filled, 10)
        report["data_connections_held"] = len(held)
        assert refused(selected, controller())
        started = time.monotonic()
        session.command("exec", selected["id"], "--", "/bin/busybox", "true")
        assert time.monotonic() - started < 10
        send_data(held[-1], REQUEST)
        assert b"200" in receive_data(held[-1])[:64]
        close_all(streams)
        session.wait(lambda: direct_ready(selected), timeout=10)
        report.check(
            "a full replica refuses connections but not exec, and takes new ones once others close"
        )
        response = new_stream()
        old_targets = publisher()["targets"]
        original_generation = publisher()["generation"]
        session.command("deploy", definition("v2"), "-d")
        session.wait(lambda: fetch(port) == b"v2\n", timeout=90)
        assert publisher()["generation"] > original_generation
        assert response.read(5) == b"tick\n"
        close_all(streams)
        session.wait(
            lambda: all(t not in publisher()["targets"] for t in old_targets),
            timeout=120,
        )
        session.wait(lambda: len(publisher()["targets"]) == 1, timeout=120)
        report.check(
            "an update moves the routes, keeps the open streams, and keeps the port",
            publisher()["process"] == producer,
        )
        session.command("scale", "web", "--replicas", 0, "-d")
        session.wait(lambda: not publisher()["targets"], timeout=90)
        session.wait(
            lambda: all(
                r["replica"]["state"]["kind"] == "removed"
                for r in inspect()["replicas"]
            ),
            timeout=120,
        )
        assert publisher()["bound"] and fetch(port) is None
        session.command("workload", "rm", "web")
        session.wait(lambda: not process(producer), timeout=90)
        assert all(
            not list((w.root / "instances").glob("*/private.ext4")) for w in workers
        )
        report.check(
            "scaling to zero withdraws the routes, and removal releases the disks and the port"
        )
        report.succeed()


if __name__ == "__main__":
    main()
