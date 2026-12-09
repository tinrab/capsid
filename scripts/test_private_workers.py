#!/usr/bin/env python3
"""Qualify private TCP services across two disposable worker network namespaces."""

import argparse
import http.client
import json
import os
import shutil
import socket
import ssl
import struct
import subprocess
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_arguments import POSTGRES_LAYOUT, PRIVATE_LAYOUT, REPO, suite_parser
from acceptance_capture import TcpCapture
from acceptance_http import unused_port
from acceptance_network import POSTGRES, command, host_namespace, namespaced
from acceptance_process import process, wait_until
from acceptance_report import Report
from cli_session import CliSession
from cluster_fixture import join
from guest_images import PROTOCOL_VERSION, digest
from node_observer import NodeObserver


def frame(stream, value):
    data = json.dumps(value).encode()
    stream.sendall(struct.pack("!I", len(data)) + data)


def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        chunk = stream.recv(size - len(data))
        if not chunk:
            raise ConnectionError("private connection closed before acceptance")
        data.extend(chunk)
    return data


def receive(stream):
    size = struct.unpack("!I", exact(stream, 4))[0]
    assert 0 < size <= 65536
    return json.loads(exact(stream, size))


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
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="capsid-pw-", default_dir="/var/tmp"))
    state = root / "c"
    state.mkdir(mode=0o700)
    session = CliSession(args.capsid, state, args.report_dir, True, args.assets)
    workers = [SimpleNamespace(root=root / f"w{i}", daemon=None) for i in range(2)]
    holders, agents, terminals = [], [], []
    observers = [NodeObserver(owner) for owner in [session, *workers]]
    namespaces, ids, contexts = [], [], []
    control_port, ingress_port = unused_port(), unused_port()
    control_host, backend_host = "10.44.1.1", "10.44.2.2"
    report = Report(
        args.report_dir,
        capsid=session.capsid,
        scope="two routed isolated worker namespaces on one kernel; real Firecracker and worker mTLS; diagnostic unjailed",
        probe_sha256=digest(REPO / "guest/private-network.rs"),
        guest_assets=json.loads(args.assets.read_bytes()),
        postgres_manifest=json.loads(
            (args.postgres_layout / "index.json").read_bytes()
        )["manifests"][0]["digest"],
        state_root=str(root),
    )
    assert report["postgres_manifest"] == POSTGRES, (
        "select the pinned PostgreSQL fixture"
    )

    def wait(predicate, timeout=90):
        return wait_until(
            predicate,
            timeout,
            0.1,
            description="expected private worker state",
            ignored=(OSError, http.client.HTTPException),
        )

    # cluster_fixture.start_worker cannot run the worker inside its own network
    # namespace through nsenter, so this suite keeps its own launcher.
    def start_agent(index, ingress=True):
        worker = workers[index]
        path = args.report_dir / f"worker-{index}-{len(agents)}.log"
        with path.open("wb") as log:
            child = subprocess.Popen(
                [
                    "nsenter",
                    f"--net={namespaces[index]}",
                    "taskset",
                    "-c",
                    ",".join(map(str, sorted(os.sched_getaffinity(0))[:2])),
                    str(session.capsid),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                    "--label",
                    f"pool=worker{index}",
                    *(
                        [
                            "--ingress-endpoint",
                            f"10.44.{index + 1}.2:{ingress_port}",
                        ]
                        if ingress
                        else []
                    ),
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=session.environment,
            )
        worker.daemon = child
        agents.append(child)

        def online():
            assert child.poll() is None, f"worker exited; inspect {path}"
            for node in session.json("cluster", "nodes"):
                if node["id"] == ids[index] and node["availability"] == "online":
                    record = json.loads(
                        (worker.root / "agent-status.json").read_bytes()
                    )
                    if (
                        record["process"]["pid"] == child.pid
                        and node["agent"] == record["agent"]
                    ):
                        return node
            return None

        return wait(online)

    def ready(name):
        def inspect():
            instance = session.inspect(name)
            assert instance["observed"]["kind"] != "failed", instance
            return instance if instance["observed"]["kind"] == "running" else None

        return wait(inspect)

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
            "exec", name, "--", "/app/private-network", mode, address, expected=expected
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
            request = b"GET /query HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n"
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
            "exec", name, "--", "/app/private-network", "http", address, expected=None
        )
        return "HTTP/1.1 " in result.stdout + result.stderr

    clean, cleanup_complete = False, False
    try:
        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        assert {v["ifname"] for v in json.loads(command("ip", "-j", "link"))} == {"lo"}
        for index in range(2):
            holder = subprocess.Popen(["unshare", "--net", "sleep", "3600"])
            holders.append(holder)
            namespace = f"/proc/{holder.pid}/ns/net"
            wait(lambda: os.readlink(namespace) != os.readlink("/proc/self/ns/net"))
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
        cluster = session.initialize_cluster(f"{control_host}:{control_port}")
        for index, worker in enumerate(workers):
            grant = root / f"grant{index}.json"
            session.command("cluster", "token", "--output", grant)
            ids.append(join(session, worker.root, grant))
            node = start_agent(index)
            assert "private_networks" in node["report"]["capabilities"]
            membership = json.loads((worker.root / "membership.json").read_bytes())
            ca, certificate, key = [
                root / f"worker{index}.{suffix}" for suffix in ("ca", "crt", "key")
            ]
            for path, value in [
                (ca, cluster["ca_certificate"]),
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
        wait(
            lambda: (
                "database system is ready to accept connections"
                in session.command("logs", "db")
            )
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
        wait(lambda: fetch(api)[0] == 503)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.capsid-ready"
        )
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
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
        wait(lambda: not session.inspect("db")["observed"].get("application_ready"))
        # Each worker learns of the change at its next poll.
        wait(lambda: fetch(api)[0] == 503)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.capsid-ready"
        )
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
        report.check(
            "remote_readiness_changes_withdraw_and_restore_private_connections"
        )

        session.stop_daemon()
        assert all(worker.daemon.poll() is None for worker in workers)
        for _ in range(5):
            assert fetch(api) == (200, "capsid-private\n")
        session.start()
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
        refused_call({**db_call, "attempt": str(uuid.uuid4())})
        report.check("new_private_connections_keep_working_while_no_controller_answers")
        workers[1].daemon.terminate()
        workers[1].daemon.wait(timeout=20)
        assert fetch(api)[0] == 503
        start_agent(1)
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
        assert session.inspect("db")["attempt"] == backend["attempt"]
        report.check(
            "destination_worker_restart_recovers_live_backend_and_rejects_stale_sessions"
        )

        command("ip", "link", "set", "control1", "down")
        try:
            wait(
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
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
        assert session.inspect("db")["attempt"] == backend["attempt"]
        report.check(
            "worker_network_partition_denies_new_connections_and_recovers_without_restarting_the_vm"
        )

        session.command("stop", "db")
        assert fetch(api)[0] == 503
        session.command("start", "db")
        backend2 = ready("db")
        assert backend2["attempt"] != backend["attempt"]
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
        assert probe("api", "resolve").strip() == vip
        refused_call(db_call)
        report.check(
            "remote_backend_replacement_preserves_dns_and_cannot_restore_old_routes"
        )
        assert (
            probe("api", "saturate").strip()
            == "saturated-and-recovered: capsid-private"
        )
        report.check("remote_connection_saturation_recovers_without_leaked_capacity")

        workers[0].daemon.terminate()
        workers[0].daemon.wait(timeout=20)
        assert fetch(api)[0] == 503
        start_agent(0)
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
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
        wait(lambda: fetch(api) == (200, "capsid-private\n"))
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
            '[placement]\nmode = "cluster"\n[placement.labels]\npool = "worker0"\n'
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
        wait(lambda: answered("allowed", "gate:8080"))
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

        wait(
            lambda: request("GET", "/v1/orders") == "200 GET /v1/orders instance/client"
        )
        assert request("POST", "/v1/orders").startswith("403 ")
        assert request("GET", "/v1/%2e%2e/admin").startswith("400 ")
        report.check("http_rules_on_the_backends_worker_refuse_requests_across_workers")

        session.command("network", "rm", "app", expected=1)
        for instance in session.json("ps"):
            session.command("stop", instance["id"])
            session.command("rm", instance["id"])
        session.command("network", "rm", "app")
        session.command("network", "rm", "rules")
        session.command("network", "rm", "filtered")
        replacement = session.json("network", "create", "app", "--service", "db:5432")
        assert replacement["id"] != network["id"]
        assert replacement["services"][0]["address"] != vip
        session.command("network", "rm", "app")
        report.check(
            "retained_members_block_removal_and_network_name_reuse_allocates_new_identity_and_address"
        )
        clean = True
    finally:
        try:
            for terminal in terminals:
                terminal.close()
            if session.daemon is not None and session.daemon.poll() is None:
                instances = session.json("ps")
                if not clean:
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
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=20)
            session.stop_daemon()
            identities = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in identities),
                timeout=30,
            )
            report["process_identities"] = identities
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
            cleanup_complete = True
        finally:
            network_clean = False
            try:
                for child in holders:
                    if child.poll() is None:
                        child.terminate()
                        child.wait(timeout=10)
                for index in range(len(namespaces)):
                    links = json.loads(command("ip", "-j", "link"))
                    if any(v["ifname"] == f"control{index}" for v in links):
                        command("ip", "link", "del", f"control{index}")
                network_clean = True
            finally:
                success = clean and cleanup_complete and network_clean
                if success:
                    report.succeed(diagnostic=True)
                report.save()
                if success:
                    shutil.rmtree(root)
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
