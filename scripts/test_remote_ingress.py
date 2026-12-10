#!/usr/bin/env python3
"""Exercise direct mTLS service ingress across real enrolled workers and Firecracker."""

import argparse
import datetime
import http.client
import json
import os
import shutil
import socket
import ssl
import struct
import subprocess
import time
import uuid
from types import SimpleNamespace

from acceptance_arguments import suite_parser
from acceptance_http import fetch as fetch_from
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import Cluster
from service_programs import SERVER


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument(
        "--pause-before-probes", action="store_true", help=argparse.SUPPRESS
    )
    args = parser.parse_args()
    proxy_address, proxy_port = "127.0.0.4", unused_port()
    endpoints = [f"127.0.0.{index + 2}:{unused_port()}" for index in range(2)]
    with suite(
        args,
        "capsid-ri-",
        actual_separate_machine=False,
        scope="one Linux kernel and routing table; workers and proxy on distinct loopback addresses; actual direct and proxy-to-worker mTLS and Firecracker",
        diagnostic_unjailed=args.diagnostic_unjailed,
        worker_ingress_endpoints=endpoints,
        proxy_endpoint=f"{proxy_address}:{proxy_port}",
    ) as report:
        root, report_dir = report.root, report.directory
        shutil.copyfile(__file__, report_dir / "driver.py")
        os.environ["CAPSID_CONFIG_DIR"] = str(root / "client")
        state = root / "s"
        state.mkdir(mode=0o700)
        guest_assets = args.assets.resolve()
        report["guest_assets"] = json.loads(guest_assets.read_bytes())
        session = CliSession(
            args.capsid.resolve(),
            state,
            report_dir,
            args.diagnostic_unjailed,
            guest_assets,
            worker=False,
        )
        capsid = session.capsid
        cluster = Cluster(report, session, 2, cpus=2, shared=True)
        workers = cluster.workers
        proxy = SimpleNamespace(root=root / "proxy", daemon=None)
        cluster.observe(proxy)
        port = unused_port()
        streams = []

        @report.defer
        def close_streams():
            for stream in streams:
                stream.close()

        def run(*argv):
            result = subprocess.run(
                [str(capsid), "--json", *map(str, argv)],
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            assert result.returncode == 0, (result.stdout, result.stderr)
            return json.loads(result.stdout)

        def start_agent(index, ingress=True):
            return cluster.start(
                index,
                ["pool=compute"],
                ingress=endpoints[index] if ingress else False,
                unjailed=args.diagnostic_unjailed,
            )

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
            streams.extend([connection, response])
            return connection, response

        def context(config, credential):
            context = ssl.create_default_context(
                cadata=config["cluster"]["ca_certificate"]
            )
            context.set_alpn_protocols(["capsid-service-ingress-v1"])
            certificate, key = root / "client.pem", root / "key.pem"
            certificate.write_text(credential["certificate"])
            certificate.chmod(0o600)
            key.write_text(credential["key"])
            key.chmod(0o600)
            context.load_cert_chain(certificate, key)
            return context

        def direct(config, credential):
            address, number = config["ingress"]["endpoint"].rsplit(":", 1)
            return context(config, credential).wrap_socket(
                socket.create_connection((address, int(number)), timeout=3),
                server_hostname=f"worker-{config['node']}.capsid.invalid",
            )

        def exact(stream, count):
            chunks = bytearray()
            while len(chunks) < count:
                part = stream.recv(count - len(chunks))
                if not part:
                    raise EOFError("framed ingress stream ended")
                chunks.extend(part)
            return bytes(chunks)

        def is_open(stream):
            # A session ticket makes the socket readable too, so only a read
            # through TLS tells whether the peer closed it.
            stream.settimeout(0)
            try:
                return stream.recv(1) != b""
            except ssl.SSLWantReadError:
                return True
            except (ssl.SSLError, ConnectionError):
                return False
            finally:
                stream.settimeout(3)

        def send_data(stream, data):
            assert len(data) <= 16384
            stream.sendall(struct.pack(">I", len(data)) + data)

        def read_data(stream):
            count = struct.unpack(">I", exact(stream, 4))[0]
            assert count <= 16384, "oversized guest TCP data frame"
            return exact(stream, count) if count else b""

        def direct_request(config):
            stream = direct(config, config["ports"]["8080"])
            try:
                send_data(
                    stream,
                    b"GET /data HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                send_data(stream, b"")
                response = bytearray()
                while data := read_data(stream):
                    response.extend(data)
                stream.sendall(b"DONE")
                assert exact(stream, 4) == b"DONE"
                return bytes(response)
            finally:
                stream.close()

        def direct_ready(config):
            try:
                return b"200" in direct_request(config)[:64]
            except (ssl.SSLError, ConnectionError, EOFError):
                return False

        def reject(config, credential):
            stream = None
            try:
                stream = direct(config, credential)
                send_data(
                    stream,
                    b"GET /data HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                assert read_data(stream) == b"", (
                    "unauthorized ingress returned application data"
                )
            except (ssl.SSLError, ConnectionError, EOFError):
                pass
            finally:
                if stream is not None:
                    stream.close()

        def signed(config, *, guest_port=8080, attempt=None, seconds=60):
            key = root / "scoped-key.pem"
            key.write_text(config["ports"]["8080"]["key"])
            key.chmod(0o600)
            identity = json.loads((state / "cluster/identity.json").read_bytes())
            ca, ca_key = root / "ca.pem", root / "ca-key.pem"
            ca.write_text(config["cluster"]["ca_certificate"])
            ca.chmod(0o600)
            ca_key.write_text(identity["ca_key"])
            ca_key.chmod(0o600)
            csr, certificate, extensions = (
                root / "request.csr",
                root / "scoped.pem",
                root / "extensions",
            )
            target = config["target"]
            uri = f"spiffe://capsid/{config['cluster']['id']}/ingress/{config['node']}/{config['workload']}/{target['revision']}/{target['instance']}/{attempt or target['attempt']}/{guest_port}"
            extensions.write_text(
                f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nsubjectAltName=URI:{uri}\n"
            )
            current = datetime.datetime.now(datetime.UTC)
            for command in (
                [
                    "req",
                    "-new",
                    "-key",
                    key,
                    "-subj",
                    "/CN=scoped-fixture",
                    "-out",
                    csr,
                ],
                [
                    "x509",
                    "-req",
                    "-in",
                    csr,
                    "-CA",
                    ca,
                    "-CAkey",
                    ca_key,
                    "-set_serial",
                    str(uuid.uuid4().int),
                    "-not_before",
                    (current - datetime.timedelta(seconds=10)).strftime(
                        "%Y%m%d%H%M%SZ"
                    ),
                    "-not_after",
                    (current + datetime.timedelta(seconds=seconds)).strftime(
                        "%Y%m%d%H%M%SZ"
                    ),
                    "-extfile",
                    extensions,
                    "-out",
                    certificate,
                ],
            ):
                result = subprocess.run(
                    ["openssl", *map(str, command)],
                    capture_output=True,
                    timeout=20,
                    check=False,
                )
                assert result.returncode == 0, result.stderr.decode(errors="replace")
            return {"certificate": certificate.read_text(), "key": key.read_text()}

        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        ids = [cluster.join(i, timeout=90) for i in range(2)]
        control_only = start_agent(0, ingress=False)
        before = json.loads((workers[0].root / "membership.json").read_bytes())[
            "certificate"
        ]["member"]
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        file = definition("v1")
        session.command("deploy", file, "-d")
        session.wait(
            lambda: any(r["replica"].get("blocked") for r in inspect()["replicas"]),
            timeout=90,
        )
        assert not any(r["instance"] for r in inspect()["replicas"])
        report.check(
            "published_cluster_service_waits_for_a_worker_with_direct_ingress_without_binding_an_application"
        )
        control_only.terminate()
        control_only.wait(timeout=20)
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
            "agent_renewal_adds_its_scoped_server_identity_and_the_independent_publisher_serves_http_from_the_worker_vm"
            if report["worker_certificate_renewed"]
            else "existing_worker_server_identity_supports_enabled_ingress_and_the_independent_publisher_serves_http_from_the_worker_vm"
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
        assert {fetch(port) for _ in range(8)} == {
            (node + "\n").encode() for node in ids
        }
        report.check(
            "manual_scale_spreads_two_remote_replicas_behind_one_stable_round_robin_listener"
        )
        grant = root / "proxy-grant.json"
        session.command("cluster", "token", "--role", "proxy", "--output", grant)
        run("proxy", "join", "--state-dir", proxy.root, "--enrollment-file", grant)
        with (report_dir / "proxy.log").open("wb") as log:
            proxy.daemon = subprocess.Popen(
                [
                    str(capsid),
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
        assert {proxy_response() for _ in range(8)} == {
            (node + "\n").encode() for node in ids
        }
        report.check(
            "enrolled_proxy_on_a_distinct_loopback_address_routes_to_both_workers_using_mtls"
        )
        connection, response = new_stream()
        vmms = [snapshot(i)["runtime"]["process"] for i in current]
        session.crash_daemon()
        assert response.read(5) == b"tick\n"
        assert fetch(port) in {(node + "\n").encode() for node in ids}
        assert proxy_response() in {(node + "\n").encode() for node in ids}
        assert all(process(p) for p in vmms) and process(producer)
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
        response.close()
        connection.close()
        streams.remove(response)
        streams.remove(connection)
        report.check(
            "controller_sigkill_and_restart_preserve_new_http_requests_existing_streams_the_publisher_and_actual_vms"
        )
        proxy.daemon.terminate()
        proxy.daemon.wait(timeout=30)
        run("proxy", "release", "--state-dir", proxy.root)
        report.check(
            "proxy_cached_routes_serve_during_controller_outage_and_release_without_losing_worker_execution"
        )
        selected = current[0]
        config = json.loads(
            (directory / "ingress" / f"{selected['attempt']}.json").read_bytes()
        )
        member = json.loads(
            (
                workers[ids.index(selected["worker"])].root / "membership.json"
            ).read_bytes()
        )
        if args.pause_before_probes:
            (report_dir / "debug.json").write_text(
                json.dumps(
                    {
                        "state_root": str(root),
                        "config_path": str(
                            directory / "ingress" / f"{selected['attempt']}.json"
                        ),
                        "worker_root": str(workers[ids.index(selected["worker"])].root),
                        "source_socket": str(session.socket_path),
                        "port": port,
                    }
                )
            )
            session.wait(lambda: (report_dir / "continue").exists(), timeout=180)
        assert b"200" in direct_request(config)[:64]
        reject(
            config,
            {"certificate": member["certificate"]["certificate"], "key": member["key"]},
        )
        reject(config, signed(config, guest_port=8081))
        reject(config, signed(config, attempt=str(uuid.uuid4())))
        report.check(
            "worker_identity_undeclared_ports_and_stale_attempt_grants_cannot_receive_application_bytes"
        )
        limit = session.json("limits")["connections_per_replica"]
        held = []
        try:
            # The TLS handshake ends before the guest decides, so a stream
            # counts as admitted only if the guest has not closed it.
            def filled():
                held[:] = filter(is_open, held)
                for _ in range(limit - len(held)):
                    stream = direct(config, config["ports"]["8080"])
                    held.append(stream)
                    streams.append(stream)
                time.sleep(1)
                return all(map(is_open, held))

            # An earlier request may hold its place for a moment longer.
            session.wait(filled, 10)
            report["data_connections_held"] = len(held)
            reject(config, config["ports"]["8080"])
            started = time.monotonic()
            session.command("exec", selected["id"], "--", "/bin/busybox", "true")
            assert time.monotonic() - started < 10
            send_data(
                held[-1],
                b"GET /data HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            assert b"200" in read_data(held[-1])[:64]
        finally:
            for stream in held:
                stream.close()
                streams.remove(stream)
        session.wait(lambda: direct_ready(config), timeout=10)
        report.check(
            "a_saturated_replica_rejects_excess_connections_without_blocking_exec_and_reclaims_admission_after_disconnect"
        )
        short = signed(config, seconds=5)
        stream = direct(config, short)
        streams.append(stream)
        send_data(
            stream,
            b"GET /cgi-bin/stream HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        received = bytearray()
        deadline = time.monotonic() + 7
        while time.monotonic() < deadline:
            data = read_data(stream)
            assert data, "admitted stream ended during certificate refresh window"
            received.extend(data)
        assert b"tick\n" in received, bytes(received[:512])
        reject(config, short)
        assert b"tick\n" in read_data(stream)
        stream.close()
        streams.remove(stream)
        report.check(
            "an_admitted_stream_survives_its_admission_certificate_expiry_while_new_channels_are_rejected"
        )
        connection, response = new_stream()
        old_targets = publisher()["targets"]
        original_generation = publisher()["generation"]
        session.command("deploy", definition("v2"), "-d")
        session.wait(lambda: fetch(port) == b"v2\n", timeout=90)
        assert publisher()["generation"] > original_generation
        assert response.read(5) == b"tick\n"
        response.close()
        connection.close()
        streams.remove(response)
        streams.remove(connection)
        session.wait(
            lambda: all(t not in publisher()["targets"] for t in old_targets),
            timeout=120,
        )
        session.wait(lambda: len(publisher()["targets"]) == 1, timeout=120)
        assert publisher()["process"] == producer
        report.check(
            "rolling_revision_replacement_advances_routes_preserves_captured_old_streams_and_keeps_the_listener"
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
        assert not list((directory / "ingress").glob("*.json"))
        report.check(
            "scale_to_zero_withdraws_routes_and_workload_removal_collects_workers_disks_and_the_stable_listener"
        )
        report.succeed()


if __name__ == "__main__":
    main()
