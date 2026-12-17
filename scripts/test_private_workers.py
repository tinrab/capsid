#!/usr/bin/env python3
"""Qualify private TCP services across two disposable worker network namespaces."""

import argparse
import concurrent.futures
import json
import os
import shutil
import socket
import ssl
import struct
import subprocess
import time
import traceback
import uuid

from acceptance_arguments import POSTGRES_LAYOUT, PRIVATE_LAYOUT, suite_parser
from acceptance_capture import TcpCapture
from acceptance_http import unused_port
from acceptance_network import (
    POSTGRES,
    command,
    exact,
    frame,
    host_namespace,
    namespaced,
    receive,
)
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from cluster_fixture import Cluster
from guest_images import PROTOCOL_VERSION, digest
from service_programs import SERVER


def start_database_query(stream):
    """Start a real PostgreSQL operation inside the guest forwarding frames."""

    def send(data):
        stream.sendall(struct.pack("!I", len(data)) + data)

    pending = bytearray()

    def message():
        while len(pending) < 5:
            size = struct.unpack("!I", exact(stream, 4))[0]
            assert 0 < size <= 16384
            pending.extend(exact(stream, size))
        size = struct.unpack("!I", pending[1:5])[0]
        assert 4 <= size <= 65536
        while len(pending) < size + 1:
            length = struct.unpack("!I", exact(stream, 4))[0]
            assert 0 < length <= 16384
            pending.extend(exact(stream, length))
        kind = pending[0]
        del pending[: size + 1]
        return kind

    startup = struct.pack("!I", 196608) + b"user\0capsid\0database\0capsid\0\0"
    send(struct.pack("!I", len(startup) + 4) + startup)
    while (kind := message()) != ord("Z"):
        assert kind != ord("E"), "database rejected startup"
    sql = b"SELECT pg_sleep(30)\0"
    send(b"Q" + struct.pack("!I", len(sql) + 4) + sql)


def lab(args):
    original = host_namespace()
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("worker acceptance requires a disposable namespace")
    with suite(
        args,
        "capsid-pw-",
        scope="two routed isolated worker namespaces on one kernel; real Firecracker and worker mTLS; diagnostic unjailed",
    ) as report:
        root = report.root
        shutil.copyfile(__file__, args.report_dir / "driver.py")
        report["probe_sha256"] = digest(REPO / "guest/private-network.rs")
        report["guest_assets"] = json.loads(args.assets.read_bytes())
        report["postgres_manifest"] = json.loads(
            (args.postgres_layout / "index.json").read_bytes()
        )["manifests"][0]["digest"]
        assert report["postgres_manifest"] == POSTGRES, (
            "select the pinned PostgreSQL fixture"
        )
        state = root / "c"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid, state, args.report_dir, True, args.assets, worker=False
        )
        holders, namespaces, ids, contexts = [], [], [], []
        control_port, ingress_port = unused_port(), unused_port()
        control_host, backend_host = "10.44.1.1", "10.44.2.2"

        # Runs after the cluster closes, once no worker uses the namespaces.
        @report.defer
        def remove_namespaces():
            for child in holders:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=10)

            # A veth goes with its namespace, so a link listed here may be
            # gone by the time it is deleted.
            def linked(name):
                links = json.loads(command("ip", "-j", "link"))
                return any(link["ifname"] == name for link in links)

            for index in range(len(namespaces)):
                name = f"control{index}"
                if linked(name):
                    try:
                        command("ip", "link", "del", name)
                    except RuntimeError:
                        if linked(name):
                            raise

        cluster = Cluster(report, session, 2, cpus=2, shared=True)
        workers = cluster.workers

        @report.defer
        def remove_instances(diagnose=True):
            if session.daemon is None or session.daemon.poll() is not None:
                return
            instances = session.json("ps")
            if diagnose:
                report["instances_at_failure"] = instances
                for instance in instances:
                    diagnostic = session.execute(
                        "logs", instance["id"], expected=None, timeout=10
                    )
                    (args.report_dir / f"failed-{instance['id']}.log").write_text(
                        (diagnostic.stdout + diagnostic.stderr)[-32768:]
                    )
            for instance in instances:
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])

        def start_agent(index):
            cluster.start(
                index,
                [f"pool=worker{index}"],
                ingress=f"10.44.{index + 1}.2:{ingress_port}",
                namespace=namespaces[index],
                timeout=90,
            )
            return next(
                node
                for node in session.json("cluster", "nodes")
                if node["id"] == workers[index].node
            )

        def ready(name):
            def inspect():
                instance = session.inspect(name)
                assert instance["observed"]["kind"] != "failed", instance
                return instance if instance["observed"]["kind"] == "running" else None

            return session.wait(inspect, timeout=90)

        def run(name, index, image, *options, argv=(), network="app"):
            session.command(
                "run",
                "-d",
                "--name",
                name,
                "--node",
                ids[index],
                "--egress",
                "none",
                "--memory-mib",
                "256",
                "--writable-mib",
                "128",
                "--network",
                network,
                *options,
                image,
                "--",
                *argv,
            )
            return ready(name)

        def probe(name, mode="query", address="db:5432", expected=0):
            return session.command(
                "exec",
                name,
                "--",
                "/app/private-network",
                mode,
                address,
                expected=expected,
            )

        def fetch(instance):
            # Trusted inspection reaches the API over vsock even while the controller is down.
            path = workers[0].root / "attempts" / instance["attempt"] / "vm/vsock.sock"
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
                stream.settimeout(10)
                stream.connect(str(path))
                stream.sendall(b"CONNECT 1026\n")
                line = bytearray()
                while not line.endswith(b"\n"):
                    line.extend(exact(stream, 1))
                assert line.startswith(b"OK "), line
                frame(
                    stream,
                    {
                        "version": PROTOCOL_VERSION,
                        "attempt": instance["attempt"],
                        "port": 8080,
                    },
                )
                assert receive(stream)["accepted"]
                request = (
                    b"GET /query HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n"
                )
                stream.sendall(
                    struct.pack("!I", len(request)) + request + struct.pack("!I", 0)
                )
                response = bytearray()
                while size := struct.unpack("!I", exact(stream, 4))[0]:
                    assert size <= 16384
                    response.extend(exact(stream, size))
                stream.sendall(b"DONE")
                assert exact(stream, 4) == b"DONE"
                header, body = response.split(b"\r\n\r\n", 1)
                return int(header.split(b" ")[1]), body.decode()

        # Sends the backend's worker a call as worker INDEX's gateway would.
        def call(body, index=0):
            try:
                with socket.create_connection(
                    (backend_host, ingress_port), timeout=5
                ) as raw:
                    with contexts[index].wrap_socket(
                        raw, server_hostname=f"worker-{ids[1]}.capsid.invalid"
                    ) as stream:
                        frame(stream, body)
                        return receive(stream)["accepted"]
            except (OSError, ConnectionError):
                return False

        def refused_call(body, index=0):
            assert not call(body, index), f"private call was accepted: {body}"

        # Whether the backend at ADDRESS answers NAME with any HTTP response; the
        # gate below has no database, so it answers 503.
        def answered(name, address):
            result = session.execute(
                "exec",
                name,
                "--",
                "/app/private-network",
                "http",
                address,
                expected=None,
            )
            return "HTTP/1.1 " in result.stdout + result.stderr

        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        assert {v["ifname"] for v in json.loads(command("ip", "-j", "link"))} == {"lo"}
        for index in range(2):
            holder = subprocess.Popen(["unshare", "--net", "sleep", "3600"])
            holders.append(holder)
            namespace = f"/proc/{holder.pid}/ns/net"
            session.wait(
                lambda: os.readlink(namespace) != os.readlink("/proc/self/ns/net"),
                timeout=90,
                daemon=False,
            )
            namespaces.append(namespace)
            prefix = ["nsenter", f"--net={namespace}"]
            command(
                "ip",
                "link",
                "add",
                f"control{index}",
                "type",
                "veth",
                "peer",
                "name",
                f"worker{index}",
            )
            command("ip", "link", "set", f"worker{index}", "netns", str(holder.pid))
            command(
                "ip",
                "addr",
                "add",
                f"10.44.{index + 1}.1/30",
                "dev",
                f"control{index}",
            )
            command("ip", "link", "set", f"control{index}", "up")
            command(*prefix, "ip", "link", "set", "lo", "up")
            command(
                *prefix,
                "ip",
                "addr",
                "add",
                f"10.44.{index + 1}.2/30",
                "dev",
                f"worker{index}",
            )
            command(*prefix, "ip", "link", "set", f"worker{index}", "up")
            command(
                *prefix,
                "ip",
                "route",
                "add",
                "default",
                "via",
                f"10.44.{index + 1}.1",
            )
        session.start()
        initialized = session.initialize_cluster(f"{control_host}:{control_port}")
        for index, worker in enumerate(workers):
            ids.append(cluster.join(index))
            node = start_agent(index)
            assert "private_networks" in node["report"]["capabilities"]
            membership = json.loads((worker.root / "membership.json").read_bytes())
            ca, certificate, key = [
                root / f"worker{index}.{suffix}" for suffix in ("ca", "crt", "key")
            ]
            for path, value in [
                (ca, initialized["ca_certificate"]),
                (certificate, membership["certificate"]["certificate"]),
                (key, membership["key"]),
            ]:
                path.write_text(value)
                path.chmod(0o600)
            context = ssl.create_default_context(cafile=str(ca))
            context.load_cert_chain(certificate, key)
            context.set_alpn_protocols(["capsid-private-service-v1"])
            contexts.append(context)
        report["worker_namespaces"] = [os.readlink(p) for p in namespaces]
        assert len(set(report["worker_namespaces"])) == 2
        report.check(
            "two_enrolled_workers_advertise_private_gateways_in_isolated_networks"
        )

        network = session.json(
            "network",
            "create",
            "app",
            "--service",
            "db:5432",
            "--service",
            "db:5433",
            "--service",
            "api:8080",
        )
        vip = next(s["address"] for s in network["services"] if s["name"] == "db")
        session.command("image", "import", args.layout, "--name", "api", timeout=300)
        session.command(
            "image", "import", args.postgres_layout, "--name", "postgres", timeout=300
        )
        backend = run(
            "db",
            1,
            "postgres",
            "--private-service",
            "db:5432",
            "--readiness-file",
            "/var/lib/postgresql/data/.capsid-ready",
            "-e",
            "POSTGRES_USER=capsid",
            "-e",
            "POSTGRES_DB=capsid",
            "-e",
            "POSTGRES_HOST_AUTH_METHOD=trust",
            "--entrypoint",
            "/bin/sh",
            argv=(
                "-c",
                "mkdir -p /dev/shm; chmod 1777 /dev/shm; exec /usr/local/bin/docker-entrypoint.sh postgres",
            ),
        )
        session.wait(
            lambda: (
                "database system is ready to accept connections"
                in session.command("logs", "db")
            ),
            timeout=90,
        )
        api = run(
            "api",
            0,
            "api",
            "--private-service",
            "api:8080",
            "--allow-service",
            "db:5432",
            "--entrypoint",
            "/app/private-network",
            argv=("serve", "db:5432"),
        )
        session.wait(lambda: fetch(api)[0] == 503, timeout=90)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.capsid-ready"
        )
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        assert probe("api", "resolve").strip() == vip
        assert session.inspect("db")["spec"].get("published_ports", []) == []
        report.check(
            "api_reads_and_writes_postgres_across_workers_by_name_with_no_public_egress_or_db_host_port"
        )
        capture_path = args.report_dir / "private-worker.pcap"
        capture = TcpCapture(
            "control0",
            ["10.44.1.2", "10.44.2.2"],
            ingress_port,
            capture_path,
        )
        try:
            assert probe("api") == "capsid-private\n"
        finally:
            report["traffic_capture"] = capture.close()
        assert report["traffic_capture"]["packets"] > 0
        assert sorted(["10.44.1.2", "10.44.2.2"]) in [
            sorted(peer) for peer in report["traffic_capture"]["peers"]
        ]
        assert b"INSERT INTO records" not in capture_path.read_bytes()
        report["traffic_capture_sha256"] = digest(capture_path)
        report.check(
            "application_bytes_cross_worker_addresses_over_encrypted_direct_ingress"
        )

        source = {
            "instance": api["id"],
            "attempt": api["attempt"],
            "address": vip,
            "port": 5432,
        }
        database = next(s["id"] for s in network["services"] if s["name"] == "db")
        db_call = {
            "source": source,
            "service": database,
            "backend": backend["id"],
            "attempt": backend["attempt"],
        }
        assert call(db_call), "the caller's own worker was refused"
        refused_call(db_call, index=1)
        refused_call({**db_call, "attempt": str(uuid.uuid4())})
        refused_call({**db_call, "source": {**source, "attempt": str(uuid.uuid4())}})
        refused_call({**db_call, "source": {**source, "port": 5433}})
        report.check(
            "destination_worker_admits_only_callers_its_routes_name_from_their_own_worker"
        )
        assert probe("api", "query", f"{vip}:5432") == "capsid-private\n"
        probe("api", "query", f"{vip}:5433", expected=1)
        outsider = run(
            "outsider", 0, "api", "--entrypoint", "/bin/sleep", argv=("3600",)
        )
        probe("outsider", "query", f"{vip}:5432", expected=1)
        report.check(
            "direct_addresses_unauthorized_ports_and_membership_cannot_bypass_policy"
        )
        session.command(
            "exec", "db", "--", "/bin/rm", "/var/lib/postgresql/data/.capsid-ready"
        )
        session.wait(
            lambda: not session.inspect("db")["observed"].get("application_ready"),
            timeout=90,
        )
        # Each worker learns of the change at its next poll.
        session.wait(lambda: fetch(api)[0] == 503, timeout=90)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.capsid-ready"
        )
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        report.check(
            "remote_readiness_changes_withdraw_and_restore_private_connections"
        )

        session.stop_daemon()
        assert all(worker.daemon.poll() is None for worker in workers)
        for _ in range(5):
            assert fetch(api) == (200, "capsid-private\n")
        session.start()
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        refused_call({**db_call, "attempt": str(uuid.uuid4())})
        report.check("new_private_connections_keep_working_while_no_controller_answers")
        workers[1].daemon.terminate()
        workers[1].daemon.wait(timeout=20)
        assert fetch(api)[0] == 503
        start_agent(1)
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        assert session.inspect("db")["attempt"] == backend["attempt"]
        report.check(
            "destination_worker_restart_recovers_live_backend_and_rejects_stale_sessions"
        )

        command("ip", "link", "set", "control1", "down")
        try:
            session.wait(
                lambda: (
                    json.loads((workers[1].root / "agent-status.json").read_bytes())[
                        "state"
                    ]["kind"]
                    == "disconnected"
                ),
                timeout=30,
            )
            assert workers[1].daemon.poll() is None
            assert fetch(api)[0] == 503
        finally:
            command("ip", "link", "set", "control1", "up")
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        assert session.inspect("db")["attempt"] == backend["attempt"]
        report.check(
            "worker_network_partition_denies_new_connections_and_recovers_without_restarting_the_vm"
        )

        session.command("stop", "db")
        assert fetch(api)[0] == 503
        session.command("start", "db")
        backend2 = ready("db")
        assert backend2["attempt"] != backend["attempt"]
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        assert probe("api", "resolve").strip() == vip
        refused_call(db_call)
        report.check(
            "remote_backend_replacement_preserves_dns_and_cannot_restore_old_routes"
        )
        limit = session.json("limits")["connections_per_replica"]
        assert (
            session.command(
                "exec",
                "api",
                "--",
                "/app/private-network",
                "saturate",
                "db:5432",
                limit,
            ).strip()
            == "saturated-and-recovered: capsid-private"
        )
        report.check("remote_connection_saturation_recovers_without_leaked_capacity")

        workers[0].daemon.terminate()
        workers[0].daemon.wait(timeout=20)
        assert fetch(api)[0] == 503
        start_agent(0)
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        session.command("stop", "api")
        session.command("start", "api")
        restarted_api = ready("api")
        assert restarted_api["attempt"] != api["attempt"]
        assert (
            restarted_api["spec"]["private_network"] == api["spec"]["private_network"]
        )
        refused_call(
            {**db_call, "backend": backend2["id"], "attempt": backend2["attempt"]}
        )
        api = restarted_api
        session.wait(lambda: fetch(api) == (200, "capsid-private\n"), timeout=90)
        report.check(
            "source_worker_recovery_and_retained_restart_deny_obsolete_caller_attempts"
        )
        probe("outsider", "query", f"{vip}:5432", expected=1)
        report.check(
            "previously_denied_callers_remain_denied_after_controller_and_worker_reconnections"
        )

        session.command("stop", outsider["id"])
        session.command("rm", outsider["id"])
        manifest = root / "private-job.toml"
        manifest.write_text(
            'name = "private-job"\nkind = "job"\nimage = "api"\negress = "none"\n'
            'entrypoint = "/app/private-network"\nargv = ["query", "db:5432"]\n'
            "[resources]\nvcpus = 1\nmemory_mib = 256\nwritable_mib = 64\n"
            f'[private_network]\nnetwork = "{network["id"]}"\nallow = ["db:5432"]\n'
            '[placement.labels]\npool = "worker0"\n'
        )
        session.command("--json", "deploy", manifest)
        job = session.json("workload", "wait", "private-job")
        assert job["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        session.command("workload", "rm", "private-job")
        report.check(
            "declarative_cluster_job_uses_the_same_private_name_and_permission_contract"
        )

        # Each worker has two CPUs and a stopped instance keeps its share, so
        # make room on worker 0; the stopped db keeps the network in use.
        session.command("stop", "api")
        session.command("rm", "api")
        session.command("stop", "db")
        session.json("network", "create", "rules", "--service", "gate:8080")
        run(
            "gate",
            1,
            "api",
            "--private-service",
            "gate:8080",
            "--allow-caller",
            "instance/allowed",
            "--entrypoint",
            "/app/private-network",
            argv=("serve", "db:5432"),
            network="rules",
        )
        for name in ("allowed", "refused"):
            run(
                name,
                0,
                "api",
                "--allow-service",
                "gate:8080",
                "--entrypoint",
                "/bin/sleep",
                argv=("3600",),
                network="rules",
            )
        session.wait(lambda: answered("allowed", "gate:8080"), timeout=90)
        assert not answered("refused", "gate:8080")
        members = session.json("network", "inspect", "rules")["members"]
        refused = next(m for m in members if m["name"] == "refused")
        assert refused["connections"][0]["denial"] == "not_a_caller", refused
        report.check("a_backend_on_another_worker_admits_only_the_callers_it_lists")

        # Make room on both workers for an HTTP backend and its caller.
        for name in ("gate", "refused"):
            session.command("stop", name)
            session.command("rm", name)
        session.json("network", "create", "filtered", "--service", "api:8080")
        run(
            "reflector",
            1,
            "api",
            "--private-service",
            "api:8080",
            "--http-rule",
            "api:8080 GET /v1/*",
            "--entrypoint",
            "/app/private-network",
            argv=("reflect",),
            network="filtered",
        )
        run(
            "client",
            0,
            "api",
            "--allow-service",
            "api:8080",
            "--entrypoint",
            "/bin/sleep",
            argv=("3600",),
            network="filtered",
        )

        def request(method, path):
            return session.command(
                "exec",
                "client",
                "--",
                "/app/private-network",
                "request",
                method,
                "api:8080",
                path,
            ).strip()

        session.wait(
            lambda: (
                request("GET", "/v1/orders") == "200 GET /v1/orders instance/client"
            ),
            timeout=90,
        )
        assert request("POST", "/v1/orders").startswith("403 ")
        assert request("GET", "/v1/%2e%2e/admin").startswith("400 ")
        report.check("http_rules_on_the_backends_worker_refuse_requests_across_workers")

        # Make room again, for a service that has no replica yet and two callers.
        for name in ("reflector", "client", "allowed"):
            session.command("stop", name)
            session.command("rm", name)
        wake = session.json("network", "create", "wake", "--service", "web:8080")
        for name in ("friend", "stranger"):
            run(
                name,
                0,
                "api",
                "--allow-service",
                "web:8080",
                "--entrypoint",
                "/bin/sleep",
                argv=("3600",),
                network="wake",
            )

        def deploy_web(value):
            path = root / "web.toml"
            path.write_text(
                f"""name = "web"
kind = "service"
image = "api"
replicas = 0
user = "0:0"
egress = "none"
entrypoint = "/bin/sh"
argv = ["-c", {json.dumps(SERVER.replace("sleep 3", "sleep 8"))}]
[environment]
VALUE = "{value}"
[resources]
vcpus = 1
memory_mib = 128
writable_mib = 32
[readiness]
kind = "tcp"
port = 8080
[update]
drain_timeout_ms = 20000
[private_network]
network = "{wake["id"]}"
provide = ["web:8080"]
callers = ["instance/friend"]
[placement.labels]
pool = "worker1"
[autoscale]
min_replicas = 0
max_replicas = 1
scale_up_window_ms = 1000
scale_down_window_ms = 3000
"""
            )
            session.command("deploy", path, "-d")

        def web():
            return session.json("workload", "inspect", "web")

        def asleep():
            value = web()
            return value["workload"]["desired_replicas"] == 0 and all(
                entry["replica"]["state"]["kind"] == "removed"
                for entry in value["replicas"]
            )

        def get(name, path, *options, expected=0):
            return session.command(
                "exec",
                name,
                "--",
                "/bin/busybox",
                "wget",
                "-q",
                *options,
                "-O",
                "-",
                f"http://web:8080/{path}",
                expected=expected,
                timeout=90,
            )

        deploy_web("v1")
        get("stranger", "data", "-T", "5", expected=1)
        time.sleep(2)
        report.check("a_caller_without_access_does_not_wake_a_service", asleep())
        started = time.monotonic()
        assert get("friend", "data") == "v1\n"
        report["private_wake_seconds"] = time.monotonic() - started
        report.check("a_private_call_waits_for_the_replica_that_it_wakes")
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            # It takes longer than the window for scaling down.
            slow = pool.submit(get, "friend", "cgi-bin/slow")
            while not slow.done():
                assert slow.done() or web()["workload"]["desired_replicas"] == 1
                time.sleep(0.5)
            assert slow.result() == "slow\n"
            report.check("an_open_private_call_keeps_the_service_up")
            slow = pool.submit(get, "friend", "cgi-bin/slow")
            time.sleep(1)
            deploy_web("v2")
            assert slow.result(timeout=60) == "slow\n"
        session.wait(lambda: get("friend", "data") == "v2\n", timeout=90)
        report.check("an_update_waits_for_the_private_calls_of_the_old_replica")
        session.wait(asleep, timeout=90)
        assert get("friend", "data") == "v2\n"
        report.check("the_service_returns_to_zero_and_wakes_again")
        session.command("workload", "rm", "web")

        session.command("network", "rm", "app", expected=FAILURE)
        for instance in session.json("ps"):
            session.command("stop", instance["id"])
            session.command("rm", instance["id"])
        session.command("network", "rm", "app")
        session.command("network", "rm", "rules")
        session.command("network", "rm", "filtered")
        session.command("network", "rm", "wake")
        replacement = session.json("network", "create", "app", "--service", "db:5432")
        assert replacement["id"] != network["id"]
        assert replacement["services"][0]["address"] != vip
        session.command("network", "rm", "app")
        report.check(
            "retained_members_block_removal_and_network_name_reuse_allocates_new_identity_and_address"
        )
        remove_instances(diagnose=False)
        cluster.close()
        report["process_cleanup"] = "all recorded processes stopped"
        for index, namespace in enumerate(namespaces):
            links = json.loads(
                command("nsenter", f"--net={namespace}", "ip", "-j", "link")
            )
            assert {v["ifname"] for v in links} == {
                "lo",
                f"worker{index}",
            }
            assert not (workers[index].root / "private.sock").exists()
        report.check(
            "worker_shutdown_reclaims_private_listeners_and_all_guest_attachments"
        )
        report.succeed(diagnostic=True)
        print(f"PASS: {len(report['checks'])} private worker checks", flush=True)


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        layout=PRIVATE_LAYOUT,
        postgres_layout=POSTGRES_LAYOUT,
    )
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    for field in ("capsid", "assets", "layout", "postgres_layout", "report_dir"):
        setattr(args, field, getattr(args, field).resolve())
    if not args.inside:
        argv, env = namespaced(
            __file__,
            [
                "--inside",
                "--capsid",
                args.capsid,
                "--assets",
                args.assets,
                "--layout",
                args.layout,
                "--postgres-layout",
                args.postgres_layout,
                "--report-dir",
                args.report_dir,
            ],
        )
        return subprocess.run(argv, env=env).returncode
    lab(args)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        raise SystemExit(1) from None
