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
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_capture import TcpCapture
from acceptance_http import unused_port
from acceptance_network import command
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from test_private_network import POSTGRES

REPO = Path(__file__).resolve().parent.parent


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

    startup = struct.pack("!I", 196608) + b"user\0cell\0database\0cell\0\0"
    send(struct.pack("!I", len(startup) + 4) + startup)
    while (kind := message()) != ord("Z"):
        assert kind != ord("E"), "database rejected startup"
    sql = b"SELECT pg_sleep(30)\0"
    send(b"Q" + struct.pack("!I", len(sql) + 4) + sql)


def lab(args):
    original = os.environ.get("CELL_PRIVATE_HOST_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("worker acceptance requires a disposable namespace")
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-pw-", default_dir="/var/tmp"))
    state = root / "controller"
    state.mkdir(mode=0o700)
    session = CliSession(args.cell, state, args.report_dir, True, args.assets)
    workers = [SimpleNamespace(root=root / f"worker{i}", daemon=None) for i in range(2)]
    holders, agents, terminals = [], [], []
    observers = [NodeObserver(owner) for owner in [session, *workers]]
    namespaces, ids, contexts = [], [], []
    control_port, ingress_port = unused_port(), unused_port()
    control_host, backend_host = "10.44.1.1", "10.44.2.2"
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "scope": "two routed isolated worker namespaces on one kernel; real Firecracker and worker mTLS; diagnostic unjailed",
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(REPO / "guest/private-network.rs"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "postgres_manifest": json.loads(
            (args.postgres_layout / "index.json").read_bytes()
        )["manifests"][0]["digest"],
        "state_root": str(root),
    }
    assert report["postgres_manifest"] == POSTGRES, (
        "select the pinned PostgreSQL fixture"
    )

    def checked(label):
        report["checks"].append(label)
        print("PASS:", label, flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if value := predicate():
                    return value
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.1)
        raise TimeoutError("expected private worker state did not arrive")

    def node_session(index):
        record = json.loads((workers[index].root / "agent-status.json").read_bytes())
        assert record["state"]["kind"] == "connected", record["state"]
        return {
            "cluster": record["cluster"],
            "node": record["node"],
            "agent": record["agent"],
            "controller_epoch": record["state"]["controller_epoch"],
        }

    def control(index, body, expected=200):
        connection = http.client.HTTPSConnection(
            control_host, control_port, context=contexts[index], timeout=5
        )
        try:
            connection.request("POST", "/worker/v1/private", json.dumps(body))
            response = connection.getresponse()
            data = response.read()
            assert (
                response.status != 200
                if expected is None
                else response.status == expected
            ), (response.status, data)
            return json.loads(data) if expected == 200 else data
        finally:
            connection.close()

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
                    str(session.cell),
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
            for node in json.loads(session.command("cluster", "nodes", "--json")):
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

    def run(name, index, image, *options, argv=()):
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
            "app",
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
            frame(stream, {"version": 1, "attempt": instance["attempt"], "port": 8080})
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

    def denied_plan(plan, index=0):
        try:
            with socket.create_connection(
                (backend_host, ingress_port), timeout=5
            ) as raw:
                with contexts[index].wrap_socket(
                    raw, server_hostname=f"worker-{ids[1]}.cell.invalid"
                ) as stream:
                    frame(stream, plan)
                    assert not receive(stream)["accepted"], (
                        "stale private plan was accepted"
                    )
        except (OSError, ConnectionError):
            pass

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
            joined = json.loads(
                command(
                    str(session.cell),
                    "node",
                    "join",
                    "--state-dir",
                    str(worker.root),
                    "--enrollment-file",
                    str(grant),
                )
            )
            ids.append(joined["node"])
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
            context.set_alpn_protocols(["cell-private-service-v1"])
            contexts.append(context)
        report["worker_namespaces"] = [os.readlink(p) for p in namespaces]
        assert len(set(report["worker_namespaces"])) == 2
        checked("two_enrolled_workers_advertise_private_gateways_in_isolated_networks")

        network = json.loads(
            session.command(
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
            "/var/lib/postgresql/data/.cell-ready",
            "-e",
            "POSTGRES_USER=cell",
            "-e",
            "POSTGRES_DB=cell",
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
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.cell-ready"
        )
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        assert probe("api", "resolve").strip() == vip
        assert session.inspect("db")["spec"].get("published_ports", []) == []
        checked(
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
            assert probe("api") == "cell-private\n"
        finally:
            report["traffic_capture"] = capture.close()
        assert report["traffic_capture"]["packets"] > 0
        assert sorted(["10.44.1.2", "10.44.2.2"]) in [
            sorted(peer) for peer in report["traffic_capture"]["peers"]
        ]
        assert b"INSERT INTO records" not in capture_path.read_bytes()
        report["traffic_capture_sha256"] = digest(capture_path)
        checked(
            "application_bytes_cross_worker_addresses_over_encrypted_direct_ingress"
        )

        source = {
            "instance": api["id"],
            "attempt": api["attempt"],
            "address": vip,
            "port": 5432,
        }
        plan = control(
            0, {"kind": "connect", "session": node_session(0), "source": source}
        )
        denied_plan(plan, index=1)
        denied_plan({**plan, "expires_ms": 0})
        denied_plan({**plan, "attempt": str(uuid.uuid4())})
        checked(
            "worker_certificate_expired_permission_and_destination_attempt_mismatches_are_denied"
        )
        assert probe("api", "query", f"{vip}:5432") == "cell-private\n"
        probe("api", "query", f"{vip}:5433", expected=1)
        outsider = run(
            "outsider", 0, "api", "--entrypoint", "/bin/sleep", argv=("3600",)
        )
        probe("outsider", "query", f"{vip}:5432", expected=1)
        control(
            1,
            {"kind": "connect", "session": node_session(1), "source": source},
            expected=None,
        )
        checked(
            "direct_addresses_unauthorized_ports_membership_and_foreign_worker_callers_cannot_bypass_policy"
        )
        session.command(
            "exec", "db", "--", "/bin/rm", "/var/lib/postgresql/data/.cell-ready"
        )
        wait(lambda: not session.inspect("db")["observed"].get("application_ready"))
        assert fetch(api)[0] == 503
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.cell-ready"
        )
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        checked("remote_readiness_changes_withdraw_and_restore_private_connections")

        session.stop_daemon()
        assert fetch(api)[0] == 503
        assert all(worker.daemon.poll() is None for worker in workers)
        session.start()
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        denied_plan(plan)
        checked(
            "controller_loss_denies_new_connections_and_old_epoch_plans_after_recovery"
        )
        workers[1].daemon.terminate()
        workers[1].daemon.wait(timeout=20)
        assert fetch(api)[0] == 503
        start_agent(1)
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        assert session.inspect("db")["attempt"] == backend["attempt"]
        checked(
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
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        assert session.inspect("db")["attempt"] == backend["attempt"]
        checked(
            "worker_network_partition_denies_new_connections_and_recovers_without_restarting_the_vm"
        )

        session.command("stop", "db")
        assert fetch(api)[0] == 503
        session.command("start", "db")
        backend2 = ready("db")
        assert backend2["attempt"] != backend["attempt"]
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        assert probe("api", "resolve").strip() == vip
        denied_plan({**plan, "expires_ms": int(time.time() * 1000) + 5000})
        checked(
            "remote_backend_replacement_preserves_dns_and_cannot_restore_old_routes"
        )
        assert (
            probe("api", "saturate").strip() == "saturated-and-recovered: cell-private"
        )
        checked("remote_connection_saturation_recovers_without_leaked_capacity")

        workers[0].daemon.terminate()
        workers[0].daemon.wait(timeout=20)
        assert fetch(api)[0] == 503
        start_agent(0)
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        session.command("stop", "api")
        session.command("start", "api")
        restarted_api = ready("api")
        assert restarted_api["attempt"] != api["attempt"]
        assert (
            restarted_api["spec"]["private_network"] == api["spec"]["private_network"]
        )
        control(
            0,
            {"kind": "connect", "session": node_session(0), "source": source},
            expected=None,
        )
        api = restarted_api
        wait(lambda: fetch(api) == (200, "cell-private\n"))
        checked(
            "source_worker_recovery_and_retained_restart_deny_obsolete_caller_attempts"
        )
        probe("outsider", "query", f"{vip}:5432", expected=1)
        checked(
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
        session.command("deploy", manifest, "--json")
        job = json.loads(session.command("workload", "wait", "private-job", "--json"))
        assert job["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        session.command("workload", "rm", "private-job")
        checked(
            "declarative_cluster_job_uses_the_same_private_name_and_permission_contract"
        )

        session.command("network", "rm", "app", expected=1)
        for instance in json.loads(session.command("ps", "--json")):
            session.command("stop", instance["id"])
            session.command("rm", instance["id"])
        session.command("network", "rm", "app")
        replacement = json.loads(
            session.command("network", "create", "app", "--service", "db:5432")
        )
        assert replacement["id"] != network["id"]
        assert replacement["services"][0]["address"] != vip
        session.command("network", "rm", "app")
        checked(
            "retained_members_block_removal_and_network_name_reuse_allocates_new_identity_and_address"
        )
        clean = True
    finally:
        try:
            for terminal in terminals:
                terminal.close()
            if session.daemon is not None and session.daemon.poll() is None:
                instances = json.loads(session.command("ps", "--json"))
                if not clean:
                    report["instances_at_failure"] = instances
                    for instance in instances:
                        diagnostic = subprocess.run(
                            [
                                str(session.cell),
                                "--socket",
                                str(session.socket_path),
                                "logs",
                                instance["id"],
                            ],
                            capture_output=True,
                            text=True,
                            timeout=10,
                            env=session.environment,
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
            checked(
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
                report["result"] = "diagnostic_pass" if success else "failed"
                (args.report_dir / "report.json").write_text(
                    json.dumps(report, indent=2) + "\n"
                )
                if success:
                    shutil.rmtree(root)
    print(f"PASS: {len(report['checks'])} private worker checks", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets",
        type=Path,
        default=REPO / ".artifacts/private-network/lifecycle-assets/builder.json",
    )
    parser.add_argument(
        "--layout",
        type=Path,
        default=REPO / ".artifacts/private-network/lifecycle-api-oci",
    )
    parser.add_argument(
        "--postgres-layout",
        type=Path,
        default=REPO / ".artifacts/private-network/postgres-oci",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    for field in ("cell", "assets", "layout", "postgres_layout", "report_dir"):
        setattr(args, field, getattr(args, field).resolve())
    if not args.inside:
        return subprocess.run(
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--net",
                sys.executable,
                str(Path(__file__).resolve()),
                "--inside",
                "--cell",
                str(args.cell),
                "--assets",
                str(args.assets),
                "--layout",
                str(args.layout),
                "--postgres-layout",
                str(args.postgres_layout),
                "--report-dir",
                str(args.report_dir),
            ],
            env={
                **os.environ,
                "CELL_PRIVATE_HOST_NETNS": os.readlink("/proc/self/ns/net"),
                "CELL_OUTBOUND_HOST_NETNS": os.readlink("/proc/self/ns/net"),
            },
        ).returncode
    lab(args)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
