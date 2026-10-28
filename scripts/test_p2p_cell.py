#!/usr/bin/env python3
"""Run an enrolled Cell service over explicit direct or relayed peer routes."""

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import tomllib
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

from acceptance_http import fetch_ready, unused_port
from acceptance_network import command
from acceptance_process import process, resources, terminate_owned
from cli_session import CliSession, UnixHTTP
from node_observer import NodeObserver
from p2p_operations import PeerCopy, PrivateService, stopped_copy
from test_p2p import sha256, wait
from test_readiness import PROGRAM
from test_templates import ResourceLimits, terminal

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--relay", action="store_true")
    parser.add_argument(
        "--tcp-control",
        action="store_true",
        help="Use TCP control while retaining peer data routes",
    )
    parser.add_argument(
        "--tcp-data",
        action="store_true",
        help="Use TCP worker and proxy data ingress independently of control",
    )
    parser.add_argument(
        "--replace-peer",
        action="store_true",
        help="replace the private caller worker's peer key during its guest-owned stream",
    )
    parser.add_argument(
        "--files",
        action="store_true",
        help="exercise binary guest copy and retained upload receipts",
    )
    parser.add_argument(
        "--private-services",
        action="store_true",
        help="exercise private services across two peer-connected workers",
    )
    parser.add_argument(
        "--restart-controller",
        action="store_true",
        help="restart the controller during a live service and verify retained identity and execution",
    )
    parser.add_argument(
        "--restart-peers",
        action="store_true",
        help="restart the worker, selected proxies, and selected relay during a live service",
    )
    parser.add_argument(
        "--proxy",
        action="store_true",
        help="exercise peer attachment and public service proxy roles",
    )
    parser.add_argument(
        "--tcp-proxy",
        action="store_true",
        help="exercise explicit TCP attachment ingress with peer control and worker data",
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    if args.replace_peer and not args.private_services:
        parser.error("--replace-peer requires --private-services")
    if args.replace_peer and args.tcp_data:
        parser.error(
            "--replace-peer requires peer data to qualify active peer-stream fencing"
        )
    if args.tcp_proxy and (not args.proxy or args.relay):
        parser.error(
            "--tcp-proxy requires --proxy and cannot combine with blocked direct peer listeners"
        )
    original = os.environ.get("CELL_P2P_CELL_HOST_NETNS")
    if not original:
        os.execvpe(
            "unshare",
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--net",
                sys.executable,
                str(Path(__file__).resolve()),
                *sys.argv[1:],
            ],
            {
                **os.environ,
                "CELL_P2P_CELL_HOST_NETNS": os.readlink("/proc/self/ns/net"),
            },
        )
    assert original != os.readlink("/proc/self/ns/net")
    command("ip", "link", "set", "lo", "up")
    assert shutil.disk_usage(REPO).free >= 20 * 1024**3
    output = args.report.resolve()
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    binary = output / "cell"
    shutil.copy2(args.binary.resolve(strict=True), binary)
    (output / "driver.py").write_bytes(Path(__file__).read_bytes())
    root = Path(tempfile.mkdtemp(prefix="pc", dir="/var/tmp"))
    controller, worker, relay = (root / name for name in ("c", "w", "r"))
    proxy, service_proxy = root / "p", root / "s"
    roles = {"controller": controller, "worker": worker}
    worker_roles = {"worker"}
    if args.private_services:
        roles["client_worker"] = root / "v"
        worker_roles.add("client_worker")
    if args.proxy:
        roles.update(proxy=proxy, service_proxy=service_proxy)
    directories = {**roles, "relay": relay}
    if args.replace_peer:
        directories["replacement"] = root / "k"
    for directory in directories.values():
        directory.mkdir(mode=0o700)
    environment = {
        **os.environ,
        "CELL_CONFIG_DIR": str(root / "client"),
        "CELL_EGRESS": "none",
    }
    session = CliSession(
        binary, controller, output, True, args.assets.resolve(), environment=environment
    )
    worker_session = SimpleNamespace(root=worker, daemon=None)
    role_sessions = {"worker": worker_session}
    observers = [NodeObserver(session), NodeObserver(worker_session)]
    if args.private_services:
        role_sessions["client_worker"] = SimpleNamespace(
            root=roles["client_worker"], daemon=None
        )
        observers.append(NodeObserver(role_sessions["client_worker"]))
    role_nodes = {}
    files = private = None
    limits = ResourceLimits()
    children = []
    expected_child_exits = {}
    report = {
        "status": "failed",
        "checks": [],
        "state_root": str(root),
        "binary_sha256": sha256(binary),
        "assets_sha256": sha256(args.assets),
        "driver_sha256": sha256(Path(__file__)),
        "relay_selected": args.relay,
        "control_transport": "tcp" if args.tcp_control else "libp2p",
        "data_transport": "tcp" if args.tcp_data else "libp2p",
        "proxy_selected": args.proxy,
        "tcp_proxy_selected": args.tcp_proxy or args.tcp_data,
        "controller_restart_selected": args.restart_controller,
        "peer_restarts_selected": args.restart_peers,
        "files_selected": args.files,
        "private_services_selected": args.private_services,
        "peer_replacement_selected": args.replace_peer,
        "scope": "One kernel, disposable user and network namespace, unjailed application evidence. No physical-host containment or internet NAT qualification.",
        "source": {
            str(path.relative_to(REPO)): sha256(path)
            for path in [
                REPO / "Cargo.toml",
                REPO / "Cargo.lock",
                REPO / "justfile",
                *sorted(REPO.glob("cell*/Cargo.toml")),
                *sorted(REPO.glob("cell*/src/**/*.rs")),
                *sorted(REPO.glob("cell*/tests/**/*.rs")),
                *sorted(REPO.glob("scripts/*.py")),
            ]
        },
        "reference_revision": command(
            "git", "-C", REPO / "thirdparty/rust-libp2p", "rev-parse", "HEAD"
        ).strip(),
        "reference_clean": not command(
            "git", "-C", REPO / "thirdparty/rust-libp2p", "status", "--porcelain"
        ).strip(),
        "dependencies": {
            package["name"]: package["version"]
            for package in tomllib.loads((REPO / "Cargo.lock").read_text())["package"]
            if package["name"].startswith("libp2p")
            or package["name"] in ("yamux", "multiaddr", "tokio")
        },
        "guest_assets": json.loads(args.assets.read_bytes()),
    }
    started = time.monotonic()
    allocated_ports = set()

    def allocate_port():
        while True:
            port = unused_port()
            if port not in allocated_ports:
                allocated_ports.add(port)
                return port

    def local(*argv, timeout=60):
        result = subprocess.run(
            [str(binary), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=environment,
        )
        if result.returncode:
            raise RuntimeError(result.stderr)
        return result.stdout

    def run(*argv, timeout=60):
        return json.loads(local(*argv, timeout=timeout))

    def checked(label):
        assert limits.valid(), "native resource budget exceeded"
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def start(label, argv):
        with (output / f"{label}.log").open("wb") as log:
            child = subprocess.Popen(
                [str(binary), *map(str, argv)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=environment,
            )
        children.append(child)
        child.cell_log = output / f"{label}.log"
        return child

    def profile(name, peers, port, relays=(), relay_server=None):
        value = {
            "network": "cell-native",
            "listen": [f"/ip4/127.0.0.1/tcp/{port}"],
            "advertise": [f"/ip4/127.0.0.1/tcp/{port}"]
            if relay_server is not None
            else [],
            "peers": peers,
            "protocols": [],
            "topics": [],
            "relays": list(relays),
            "relay_server": relay_server,
            "limits": {"operation_seconds": 600},
        }
        if name != "relay":
            value["management"] = {
                "domain": "auto",
                "protocols": ["cell-control-v1", "cell-bulk-v1", "cell-data-v1"],
            }
        path = root / f"{name}.json"
        path.write_text(json.dumps(value))
        (output / path.name).write_text(json.dumps(value, indent=2) + "\n")
        return path

    def permission(peer, addresses=(), management=True):
        return {
            "id": peer,
            "addresses": list(addresses),
            "protocols": ["cell-control-v1", "cell-bulk-v1", "cell-data-v1"]
            if management
            else [],
            "gossip": False,
        }

    def online(node, role="worker"):
        if role_sessions[role].daemon.poll() is not None:
            raise RuntimeError("worker exited")
        nodes = json.loads(session.command("cluster", "nodes", "--json"))
        return next(
            (
                item
                for item in nodes
                if item["id"] == node
                and item["availability"] == "online"
                and item.get("report", {}).get("ingress", {}).get("kind")
                == ("direct" if args.tcp_data else "libp2p")
            ),
            None,
        )

    def running():
        value = json.loads(session.command("workload", "inspect", "peer-web"))
        return next(
            (
                item["instance"]
                for item in value["replicas"]
                if item["instance"]
                and item["instance"]["observed"]["kind"] == "running"
            ),
            None,
        )

    try:
        identities = {
            name: run("peer", "init", "--state-dir", directory / "peer")["peer"]
            for name, directory in directories.items()
        }
        ports = {name: allocate_port() for name in identities}
        data_ports = {name: allocate_port() for name in worker_roles}
        worker_ingress = {
            name: ["--ingress-endpoint", f"127.0.0.1:{data_ports[name]}"]
            if args.tcp_data
            else ["--libp2p-ingress"]
            for name in worker_roles
        }
        addresses = {
            name: f"/ip4/127.0.0.1/tcp/{ports[name]}/p2p/{peer}"
            for name, peer in identities.items()
        }
        relays = [addresses["relay"]] if args.relay else []
        profiles = {}
        if args.relay:
            blocked_ports = ", ".join(str(ports[name]) for name in roles)
            relay_names = [*roles, *(["replacement"] if args.replace_peer else [])]
            relay_profile = profile(
                "relay",
                [
                    permission(identities[name], management=False)
                    for name in relay_names
                ],
                ports["relay"],
                relay_server={},
            )
            relay_child = start(
                "relay",
                [
                    "peer",
                    "run",
                    "--state-dir",
                    relay / "peer",
                    "--config",
                    relay_profile,
                ],
            )
            role_sessions["relay"] = SimpleNamespace(root=relay, daemon=relay_child)
            wait(
                lambda: run("peer", "inspect", "--state-dir", relay / "peer"),
                "relay API",
            )
            command(
                "nft",
                "-f",
                "-",
                # Dialed connections may reuse a peer listener's source port.
                # Block direct SYNs without dropping relay replies to that port.
                input=f"table inet cell_peer_native {{\nchain output {{\ntype filter hook output priority 0; policy accept;\nip daddr 127.0.0.1 tcp dport {{ {blocked_ports} }} tcp flags & (syn | ack) == syn counter drop;\n}}\n}}\n",
            )
        for name in roles:
            others = [
                other
                for other in roles
                if other != name
                and (
                    name == "controller"
                    or name in worker_roles
                    or other == "controller"
                    or other in worker_roles
                )
            ]
            peers = []
            for other in others:
                address = (
                    f"{addresses['relay']}/p2p-circuit/p2p/{identities[other]}"
                    if args.relay
                    else addresses[other]
                )
                # One side initiates each pair, including behind the relay.
                dial = name != "controller" and (
                    other == "controller"
                    or name not in worker_roles
                    or (name == "client_worker" and other == "worker")
                )
                peers.append(permission(identities[other], [address] if dial else []))
            if args.replace_peer and name != "client_worker":
                peers.append(permission(identities["replacement"], []))
            if args.relay:
                peers.append(
                    permission(
                        identities["relay"], [addresses["relay"]], management=False
                    )
                )
            profiles[name] = profile(name, peers, ports[name], relays)
        session.start()
        endpoint = allocate_port()
        initialized = json.loads(
            session.command(
                "cluster",
                "init",
                "--endpoint",
                f"127.0.0.1:{endpoint}",
                "--peer-config",
                profiles["controller"],
                "--control-transport",
                report["control_transport"],
            )
        )
        assert initialized["control_transport"] == report["control_transport"]
        assert initialized["libp2p"] == identities["controller"]
        report["cluster"] = initialized
        networking = json.loads(session.command("cluster", "networking"))
        assert networking["role"] == "controller"
        assert networking["cluster"] == initialized["id"]
        assert networking["control_transport"] == report["control_transport"]
        assert networking["local_peer"] == identities["controller"]
        assert networking["runtime"]["status"]["peer"] == identities["controller"]
        report["controller_networking"] = networking
        with socket.socket() as probe:
            probe.settimeout(1)
            assert (
                probe.connect_ex(("127.0.0.1", endpoint)) == 0
            ) == args.tcp_control, (
                "TCP control listener differs from the selected transport"
            )
        session.command(
            "image",
            "import",
            REPO / "fixtures/oci/hello",
            "--name",
            "base",
            timeout=180,
        )
        checked("trusted source prepared before worker application boot")
        grant = root / "enrollment.json"
        session.command("cluster", "token", "--output", grant)
        node = run(
            "node",
            "join",
            "--state-dir",
            worker,
            "--enrollment-file",
            grant,
            "--peer-config",
            profiles["worker"],
        )["node"]
        role_nodes["worker"] = node
        networking = run("node", "networking", "--state-dir", worker)
        assert networking["node"] == node
        assert networking["local_peer"] == identities["worker"]
        assert networking["controller_peer"] == identities["controller"]
        assert networking["authority_source"] == "local_snapshot"
        report["enrolled_worker_networking"] = networking
        worker_session.daemon = start(
            "worker",
            [
                "worker",
                "--state-dir",
                worker,
                *worker_ingress["worker"],
                "--diagnostic-unjailed",
                "--label",
                "pool=peer",
            ],
        )
        report["worker_report"] = wait(
            lambda: online(node), "enrolled peer worker online"
        )
        reservation = report["worker_report"]["report"]["peer_network"]
        runtime_reservation = run("peer", "inspect", "--state-dir", worker / "peer")[
            "status"
        ]["memory_reservation"]
        assert reservation == runtime_reservation
        assert reservation["version"] == 2 and reservation["memory_mib"] >= 64
        checked("peer networking memory is reserved in the worker capacity report")
        controller_reservation = json.loads(session.command("node", "inspect"))[
            "peer_network"
        ]
        assert (
            controller_reservation
            == run("peer", "inspect", "--state-dir", controller / "peer")["status"][
                "memory_reservation"
            ]
        )
        report["controller_memory_reservation"] = controller_reservation
        checked(
            "controller peer networking is reserved alongside its local workload admission"
        )
        if args.private_services:
            grant = root / "client-enrollment.json"
            session.command("cluster", "token", "--output", grant)
            client_node = run(
                "node",
                "join",
                "--state-dir",
                roles["client_worker"],
                "--enrollment-file",
                grant,
                "--peer-config",
                profiles["client_worker"],
            )["node"]
            role_nodes["client_worker"] = client_node
            role_sessions["client_worker"].daemon = start(
                "client-worker",
                [
                    "worker",
                    "--state-dir",
                    roles["client_worker"],
                    *worker_ingress["client_worker"],
                    "--diagnostic-unjailed",
                    "--label",
                    "pool=private-client",
                ],
            )
            report["client_worker_report"] = wait(
                lambda: online(client_node, "client_worker"),
                "private caller worker online",
            )
            private_network = json.loads(
                session.command(
                    "network",
                    "create",
                    "peer-private",
                    "--service",
                    "web:8080",
                    "--service",
                    "hidden:8080",
                )
            )
            checked(
                "second peer-connected worker and private service catalogue are ready"
            )
        assert not (worker / "outbound-status.json").exists()
        with socket.socket() as probe:
            probe.settimeout(1)
            report["direct_peer_probe_errno"] = probe.connect_ex(
                ("127.0.0.1", ports["worker"])
            )
        assert (report["direct_peer_probe_errno"] != 0) == args.relay
        checked(
            f"enrolled {report['control_transport']} control and {report['data_transport']} worker data use their selected routes without outbound relay"
        )
        proxy_nodes = {}
        if args.proxy:
            for name in ("proxy", "service_proxy"):
                grant = root / f"{name}-grant.json"
                session.command(
                    "cluster", "token", "--role", "proxy", "--output", grant
                )
                proxy_nodes[name] = run(
                    "proxy",
                    "join",
                    "--state-dir",
                    roles[name],
                    "--enrollment-file",
                    grant,
                    "--peer-config",
                    profiles[name],
                )["node"]
            if args.tcp_proxy or args.tcp_data:
                raw_port = allocate_port()
                ingress = [
                    "--listen",
                    f"127.0.0.1:{raw_port}",
                    "--advertise",
                    f"127.0.0.1:{raw_port}",
                ]
            else:
                ingress = ["--libp2p-ingress"]
            child = start("proxy", ["proxy", "relay", "--state-dir", proxy, *ingress])
            role_sessions["proxy"] = SimpleNamespace(root=proxy, daemon=child)
            observers.append(NodeObserver(role_sessions["proxy"]))

            def proxy_ready():
                if role_sessions["proxy"].daemon.poll() is not None:
                    raise RuntimeError("peer attachment proxy exited")
                entries = json.loads(session.command("cluster", "relays"))
                return next(
                    (
                        entry
                        for entry in entries
                        if entry["node"] == proxy_nodes["proxy"]
                        and entry["online"]
                        and entry["acknowledged_workers"] == len(worker_roles)
                    ),
                    None,
                )

            report["proxy_registration"] = wait(
                proxy_ready, "peer attachment proxy registration"
            )
            if args.tcp_proxy or args.tcp_data:
                assert report["proxy_registration"]["destination"] == {
                    "kind": "tcp",
                    "endpoint": f"127.0.0.1:{raw_port}",
                }
            else:
                assert report["proxy_registration"]["destination"] == {
                    "kind": "libp2p",
                    "peer": identities["proxy"],
                }
            connection = UnixHTTP(session.socket_path)
            try:
                connection.request(
                    "GET",
                    f"/v1/peer-data/{node}/{identities['proxy']}",
                    headers={"connection": "upgrade", "upgrade": "cell-peer-data-v1"},
                )
                response = connection.getresponse()
                assert response.status == 403, response.read()
            finally:
                connection.close()
            checked(
                "peer proxy registration and rejection of a different destination NodeId"
            )
        job_definition = root / "job.toml"
        job_definition.write_text(
            'name = "peer-job"\nkind = "job"\nimage = "base"\n'
            'user = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\n'
            'command = ["-c", "echo peer-job-complete; exit 0"]\n'
            '[resources]\ncpu = 1\nmemory = "512MiB"\nwritable = "128MiB"\n'
            '[placement]\nmode = "cluster"\n[placement.labels]\npool = "peer"\n'
        )
        job_request = str(uuid.uuid4())
        job = json.loads(
            session.command(
                "deploy",
                job_definition,
                "--request-id",
                job_request,
                "--json",
                timeout=180,
            )
        )
        assert job["instance"]["worker"] == node
        assert job["job_submission"]["attempts"] == 1
        assert job["job_submission"]["state"]["result"]["outcome"]["value"] == 0
        assert "peer-job-complete" in session.command("logs", job["instance"]["id"])
        replayed = json.loads(
            session.command(
                "deploy", job_definition, "--request-id", job_request, "--json"
            )
        )
        assert replayed["job_submission"] == job["job_submission"]
        session.command("workload", "rm", "peer-job")
        wait(
            lambda: terminal(worker),
            "finite peer job termination and collection",
            timeout=60,
        )
        report["finite_job"] = job
        checked(
            "finite job preserves exit status, logs, and replay identity over the selected transport"
        )
        port = allocate_port()
        definition = root / "service.toml"
        definition.write_text(
            f'name = "peer-web"\nkind = "service"\nimage = "base"\nreplicas = 1\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps("echo peer-boot; " + PROGRAM)}]\npublish = ["127.0.0.1:{port}:8080"]\n[resources]\ncpu = 1\nmemory = "512MiB"\nwritable = "128MiB"\n[readiness]\nkind = "http"\nport = 8080\npath = "/data"\ninterval_ms = 200\ntimeout_ms = 100\nsuccess_threshold = 1\nfailure_threshold = 3\n[placement]\nmode = "cluster"\n[placement.labels]\npool = "peer"\n'
        )
        if args.private_services:
            with definition.open("a") as declaration:
                declaration.write(
                    f'\n[private_network]\nnetwork = "{private_network["id"]}"\nprovide = ["web:8080", "hidden:8080"]\n'
                )
        session.command("deploy", definition, "-d")
        instance = wait(
            running, "worker source download and service readiness", timeout=120
        )
        assert instance["worker"] == node
        wait(
            lambda: fetch_ready(port) == b"served\n",
            "forwarded peer service response",
            timeout=60,
        )
        checked(
            "source download, readiness, and guest service forwarding over the selected peer route"
        )
        workload = json.loads(session.command("workload", "inspect", "peer-web"))[
            "workload"
        ]["id"]
        route = json.loads(
            (
                controller
                / "publishers"
                / workload
                / "ingress"
                / f"{instance['attempt']}.json"
            ).read_bytes()
        )
        if args.tcp_data:
            assert route["ingress"]["kind"] == "direct"
            assert route["ingress"]["endpoint"] == f"127.0.0.1:{data_ports['worker']}"
        else:
            assert route["ingress"]["kind"] == "libp2p"
            assert route["ingress"]["peer"] == identities["worker"]
        report["captured_data_route"] = {
            key: route[key]
            for key in ("ingress", "node", "workload", "target", "expires")
        }
        assert "peer-exec" in session.command(
            "exec", instance["id"], "--", "/bin/echo", "peer-exec"
        )
        assert "peer-boot" in session.command("logs", instance["id"])
        checked("authorized exec and logs over the enrolled peer transport")
        if args.files:
            files = PeerCopy(session, root, instance)
            report["files"] = files.start()
            checked(
                "binary peer upload and download preserve receipts, guest edits, and attempt authorization"
            )
        if args.private_services:
            private = PrivateService(
                session, roles["client_worker"], client_node, private_network, instance
            )
            report["private_services"] = private.start()
            report["private_services"]["readiness"] = private.readiness()
            checked(
                "cross-worker private peers enforce service permissions and readiness withdrawal"
            )
        if args.proxy:

            def proxy_transferred():
                value = run("proxy", "relay-status", "--state-dir", proxy)
                return (
                    value
                    if value["bytes_from_clients"] > 0
                    and value["bytes_from_workers"] > 0
                    else None
                )

            report["proxy_traffic"] = wait(
                proxy_transferred, "delegated peer proxy transfer"
            )
            public = allocate_port()
            child = start(
                "service-proxy",
                [
                    "proxy",
                    "serve",
                    "--state-dir",
                    service_proxy,
                    "--service",
                    "peer-web",
                    "--publish",
                    f"127.0.0.1:{public}:8080",
                ],
            )
            role_sessions["service_proxy"] = SimpleNamespace(
                root=service_proxy, daemon=child
            )
            observers.append(NodeObserver(role_sessions["service_proxy"]))
            wait(
                lambda: fetch_ready(public) == b"served\n",
                "public service proxy over peer backend",
                timeout=60,
            )
            checked(
                "delegated peer attachments and public proxy forwarding use enrolled worker peer routes"
            )
        if args.restart_controller:
            snapshot_path = worker / "attempts" / instance["attempt"] / "status.json"
            before = json.loads(snapshot_path.read_bytes())
            assert before["vmm"]["kind"] == "running"
            request = str(uuid.uuid4())
            execution = [
                "exec",
                instance["id"],
                "--request-id",
                request,
                "--",
                "/bin/sh",
                "-c",
                "echo once >> /tmp/peer-controller-restart; cat /tmp/peer-controller-restart",
            ]
            assert session.command(*execution).strip() == "once"
            previous_epoch = online(node)["controller_epoch"]
            session.stop_daemon()
            if args.replace_peer:
                run(
                    "node",
                    "configure-peer",
                    "--state-dir",
                    controller,
                    "--config",
                    profiles["controller"],
                )
            session.start()
            reconnected = wait(
                lambda: online(node), "worker reconnect after controller restart"
            )
            assert reconnected["controller_epoch"] > previous_epoch
            assert (
                run("peer", "inspect", "--state-dir", controller / "peer")["status"][
                    "peer"
                ]
                == identities["controller"]
            )
            assert (
                json.loads(session.command("node", "inspect"))["peer_network"]
                == controller_reservation
            )
            recovered = wait(
                running, "retained worker service after controller restart"
            )
            assert (
                recovered["id"] == instance["id"]
                and recovered["attempt"] == instance["attempt"]
            )
            after = json.loads(snapshot_path.read_bytes())
            assert (
                after["vmm"] == before["vmm"]
                and after["supervisor"] == before["supervisor"]
            )

            def replay_execution():
                try:
                    return session.command(*execution).strip() == "once"
                except AssertionError as error:
                    # Retry the same explicit operation identity while proxy
                    # routes reacquire their leases in the new controller epoch.
                    raise RuntimeError(str(error)) from error

            wait(
                replay_execution, "retained execution receipt after controller restart"
            )
            assert (
                session.command(
                    "exec", instance["id"], "--", "cat", "/tmp/peer-controller-restart"
                ).strip()
                == "once"
            )
            if args.proxy:
                wait(
                    lambda: fetch_ready(public) == b"served\n",
                    "proxy route recovery after controller restart",
                    timeout=60,
                )
            report["controller_restart"] = {
                "previous_epoch": previous_epoch,
                "current_epoch": reconnected["controller_epoch"],
                "peer": identities["controller"],
                "reservation": controller_reservation,
                "attempt": instance["attempt"],
                "vmm": after["vmm"],
                "deduplicated_exec_request": request,
            }
            checked(
                "controller restart preserves peer identity, networking reservation, VM ownership, and execution receipts"
            )
            if files:
                files.verify()
                checked(
                    "controller restart preserves the original guest upload receipt and edited bytes"
                )
            if private:
                private.verify()
                checked(
                    "controller restart restores cross-worker private routes without replacing either guest"
                )
        if args.restart_peers:
            snapshot_path = worker / "attempts" / instance["attempt"] / "status.json"
            before = json.loads(snapshot_path.read_bytes())
            request = str(uuid.uuid4())
            execution = [
                "exec",
                instance["id"],
                "--request-id",
                request,
                "--",
                "/bin/sh",
                "-c",
                "echo once >> /tmp/peer-role-restart; cat /tmp/peer-role-restart",
            ]
            assert session.command(*execution).strip() == "once"
            report["peer_restarts"] = {}
            names = ["worker"]
            if args.private_services:
                names.append("client_worker")
            if args.proxy:
                names.extend(["proxy", "service_proxy"])
            if args.relay:
                names.append("relay")
            for name in names:
                role = role_sessions[name]
                previous = run("peer", "inspect", "--state-dir", role.root / "peer")[
                    "status"
                ]
                prior_agent = (
                    online(role_nodes[name], name)["agent"]
                    if name in worker_roles
                    else None
                )
                child = role.daemon
                child.send_signal(signal.SIGTERM)
                assert child.wait(timeout=25) == 0, f"{name} failed graceful shutdown"
                assert not list((role.root / "peer").glob("*.sock"))
                if args.replace_peer and name != "relay":
                    run(
                        "node",
                        "configure-peer",
                        "--state-dir",
                        role.root,
                        "--config",
                        profiles[name],
                    )
                role.daemon = start(f"{name}-restart", child.args[1:])

                def new_runtime(role=role, previous=previous):
                    current = run("peer", "inspect", "--state-dir", role.root / "peer")[
                        "status"
                    ]
                    return (
                        current
                        if current["generation"] != previous["generation"]
                        else None
                    )

                current = wait(new_runtime, f"{name} peer runtime restart")
                assert current["peer"] == previous["peer"] == identities[name]
                assert current["memory_reservation"] == previous["memory_reservation"]
                if name in worker_roles:

                    def new_agent():
                        current = online(role_nodes[name], name)
                        return (
                            current
                            if current and current["agent"] != prior_agent
                            else None
                        )

                    wait(new_agent, "new worker agent observation after restart")
                if name == "proxy":
                    wait(proxy_ready, "attachment proxy registration after restart")

                def replay_execution():
                    try:
                        return session.command(*execution).strip() == "once"
                    except AssertionError as error:
                        # Only an explicit retry of the same operation identity
                        # is allowed while the new role reacquires route leases.
                        raise RuntimeError(str(error)) from error

                wait(
                    replay_execution,
                    f"execution receipt after {name} restart",
                    timeout=90,
                )
                wait(
                    lambda: fetch_ready(port) == b"served\n",
                    f"service route after {name} restart",
                    timeout=90,
                )
                if args.proxy:
                    wait(
                        lambda: fetch_ready(public) == b"served\n",
                        f"public proxy after {name} restart",
                        timeout=90,
                    )
                recovered = running()
                assert (
                    recovered
                    and recovered["id"] == instance["id"]
                    and recovered["attempt"] == instance["attempt"]
                )
                after = json.loads(snapshot_path.read_bytes())
                assert (
                    after["vmm"] == before["vmm"]
                    and after["supervisor"] == before["supervisor"]
                )
                if files:
                    files.verify()
                if private:
                    private.verify()
                report["peer_restarts"][name] = {
                    "previous_generation": previous["generation"],
                    "current_generation": current["generation"],
                    "peer": current["peer"],
                    "reservation": current["memory_reservation"],
                    "attempt": recovered["attempt"],
                    "vmm": after["vmm"],
                    "deduplicated_exec_request": request,
                }
                checked(
                    f"{name} restart preserves peer identity, VM ownership, routes, and execution receipt"
                )
            assert (
                session.command(
                    "exec", instance["id"], "--", "cat", "/tmp/peer-role-restart"
                ).strip()
                == "once"
            )
        if args.replace_peer:
            role = role_sessions["client_worker"]
            old_peer = identities["client_worker"]
            new_peer = identities["replacement"]
            membership_sha256 = sha256(role.root / "membership.json")
            prior_agent = online(client_node, "client_worker")["agent"]
            private.arm_stream()
            proof = root / "replacement-proof.json"
            proof.write_text(
                json.dumps(
                    run(
                        "node",
                        "peer-proof",
                        "--state-dir",
                        role.root,
                        "--peer-state-dir",
                        directories["replacement"] / "peer",
                    )
                )
            )
            proof.chmod(0o600)
            binding = json.loads(
                session.command(
                    "cluster", "replace-peer", "--expected", old_peer, "--proof", proof
                )
            )
            assert binding["peer"] == new_peer and binding["node"] == client_node
            changed = time.monotonic()
            wait(
                private.stream_fenced,
                "binding replacement closes the guest-owned private stream and denies another call",
                timeout=12,
            )
            assert private.snapshot()["vmm"] == private.original["vmm"]
            fenced_seconds = time.monotonic() - changed
            child = role.daemon
            if child.poll() is None:
                fencing_mode = "worker_alive_at_observation"
                child.send_signal(signal.SIGTERM)
                assert child.wait(timeout=25) == 0
            else:
                fencing_mode = "worker_exit_observed"
                assert child.wait(timeout=10) == 1
                rejection = (
                    "cell: peer has no current enrollment binding"
                    if args.tcp_control
                    else "cell: management peer binding is not authorized"
                )
                assert rejection in child.cell_log.read_text()
                expected_child_exits[child] = 1
            assert not list((role.root / "peer").glob("*.sock"))
            rejected = subprocess.run(
                [str(binary), "node", "probe", "--state-dir", str(role.root)],
                capture_output=True,
                text=True,
                timeout=20,
                env=environment,
            )
            probe_rejection = (
                "peer has no enrolled authority"
                if args.tcp_control
                else "management peer binding is not authorized"
            )
            assert (
                rejected.returncode == 1 and probe_rejection in rejected.stderr.lower()
            ), rejected.stderr
            assert not list((role.root / "peer").glob("*.sock"))
            checked(
                "binding replacement fences the guest-owned stream and a fresh connection using the retired peer is denied"
            )
            replacement_profile = json.loads(profiles["client_worker"].read_bytes())
            for name in ("proxy", "service_proxy") if args.proxy else ():
                for entry in replacement_profile["peers"]:
                    if entry["id"] == identities[name]:
                        entry["addresses"] = [
                            f"{addresses['relay']}/p2p-circuit/p2p/{identities[name]}"
                            if args.relay
                            else addresses[name]
                        ]
            profiles["client_worker"].write_text(json.dumps(replacement_profile))
            reservation = run(
                "node",
                "configure-peer",
                "--state-dir",
                role.root,
                "--config",
                profiles["client_worker"],
            )
            activation_args = [
                "node",
                "activate-peer",
                "--state-dir",
                role.root,
                "--peer-state-dir",
                directories["replacement"] / "peer",
                "--expected",
                old_peer,
            ]
            activation = run(*activation_args)
            assert run(*activation_args) == activation
            bound = run("node", "bind-peer", "--state-dir", role.root)
            assert (
                bound["peer"] == new_peer
                and bound["generation"] == binding["generation"]
            )
            assert sha256(role.root / "membership.json") == membership_sha256
            renewed = run("node", "renew", "--state-dir", role.root)
            assert (
                renewed["node"] == client_node
                and renewed["certificate_sha256"] != bound["certificate_sha256"]
            )
            renewal_binding = run("node", "bind-peer", "--state-dir", role.root)
            assert (
                renewal_binding["peer"] == new_peer
                and renewal_binding["generation"] > bound["generation"]
            )
            recovery_request = root / "replacement-recovery-request.json"
            recovery_certificate = root / "replacement-recovery-certificate.json"
            local(
                "node",
                "recovery-request",
                "--state-dir",
                role.root,
                "--output",
                recovery_request,
            )
            session.command(
                "cluster",
                "recover",
                client_node,
                "--request",
                recovery_request,
                "--output",
                recovery_certificate,
            )
            recovery_args = [
                "node",
                "recover",
                "--state-dir",
                role.root,
                "--certificate",
                recovery_certificate,
            ]
            recovered = run(*recovery_args)
            assert run(*recovery_args) == recovered
            assert (
                recovered["node"] == client_node
                and recovered["certificate_sha256"] != renewed["certificate_sha256"]
            )
            recovered_binding = run("node", "bind-peer", "--state-dir", role.root)
            assert (
                recovered_binding["peer"] == new_peer
                and recovered_binding["generation"] > renewal_binding["generation"]
            )
            checked(
                "ordinary renewal and repeatable operator credential recovery preserve the activated PeerId and node"
            )
            identities["client_worker"] = new_peer
            role.daemon = start("client-worker-replacement", child.args[1:])

            def replacement_online():
                value = online(client_node, "client_worker")
                return (
                    value
                    if value
                    and value["agent"] != prior_agent
                    and value["report"]["ingress"]["peer"] == new_peer
                    else None
                )

            current = wait(
                replacement_online,
                "replacement worker reconnects with the retained node and new peer",
            )
            assert current["report"]["peer_network"] == reservation
            private.verify()
            if files:
                files.verify()
            report["peer_replacement"] = {
                "node": client_node,
                "old_peer": old_peer,
                "new_peer": new_peer,
                "activation": activation,
                "binding": bound,
                "renewal_binding": renewal_binding,
                "recovered_binding": recovered_binding,
                "fenced_before_activation": True,
                "fencing_mode": fencing_mode,
                "retired_identity_probe": rejected.stderr.strip()[:512],
                "fenced_seconds": fenced_seconds,
                "guest_log": private.stream_log().decode(errors="replace")[-512:],
                "attempt": private.instance["attempt"],
                "vmm": private.snapshot()["vmm"],
                "membership_sha256": membership_sha256,
                "reservation": reservation,
            }
            checked(
                "peer activation, renewal, and credential recovery restore private calls on the same node and VM"
            )
        for name, directory in roles.items():
            status = run("peer", "inspect", "--state-dir", directory / "peer")
            report[f"{name}_peer"] = status
            if name == "controller":
                networking = json.loads(session.command("cluster", "networking"))
            else:
                networking = run(
                    "node",
                    "networking",
                    "--state-dir",
                    directory,
                    "--role",
                    "worker" if name in worker_roles else "proxy",
                )
            assert networking["local_peer"] == status["status"]["peer"]
            assert networking["runtime"]["status"]["peer"] == status["status"]["peer"]
            report[f"{name}_networking"] = networking
            target = (
                "worker"
                if name == "controller"
                or name in ("proxy", "service_proxy")
                and not args.tcp_data
                else "controller"
            )
            paths = [
                item
                for item in status["status"]["connections"]
                if item["peer"] == identities[target]
            ]
            if not (args.tcp_control and args.tcp_data):
                assert paths, f"missing selected peer path for {name}"
            assert all(item["relayed"] == args.relay for item in paths)
        if private:
            status = report["client_worker_peer"]["status"]
            paths = [
                item
                for item in status["connections"]
                if item["peer"] == identities["worker"]
            ]
            if not args.tcp_data:
                assert paths and all(item["relayed"] == args.relay for item in paths)
                report["private_services"]["connections"] = paths
            report["private_services"]["data_transport"] = report["data_transport"]
        if args.relay:
            relay_status = run("peer", "inspect", "--state-dir", relay / "peer")
            server = relay_status["status"]["relay_server"]
            assert server is not None
            assert server["limits"]["bytes_per_second"] == 64 * 1024 * 1024
            assert server["limits"]["idle_seconds"] == 60
            assert set(server["reservations"]) == {identities[name] for name in roles}
            assert server["active_circuits"] > 0 and server["accepted_circuits"] > 0
            assert (
                server["traffic"]["bytes_read"] > 0
                and server["traffic"]["bytes_written"] > 0
            )
            report["relay_server_peer"] = relay_status
            checked(
                "relay transit budgets and current reservations are inspectable after role recovery"
            )
            report["firewall"] = json.loads(
                command("nft", "-j", "list", "table", "inet", "cell_peer_native")
            )
        report["worker_resources"] = resources(worker_session.daemon.pid)
        if private:
            private.stop()
            wait(
                lambda: terminal(roles["client_worker"]),
                "private caller VM termination and collection",
                timeout=60,
            )
            checked(
                "private caller and cross-worker routes terminate without guest replacement"
            )
            if files:
                report["stopped_files"] = stopped_copy(session, root, private.instance)
                wait(
                    lambda: terminal(roles["client_worker"]),
                    "stopped-copy helper termination",
                    timeout=60,
                )
                checked(
                    "stopped peer upload and download use a collected helper and preserve stopped intent"
                )
            private.remove()
        session.command("workload", "rm", "peer-web")
        wait(
            lambda: terminal(worker), "worker VM termination and collection", timeout=60
        )
        checked("service withdrawal and actual worker termination")
        if args.relay and args.proxy and args.replace_peer:
            relay_child = role_sessions["relay"].daemon
            relay_child.send_signal(signal.SIGTERM)
            assert relay_child.wait(timeout=10) == 0

            def pending_proxy_control():
                value = run("peer", "inspect", "--state-dir", proxy / "peer")
                return value if value["active_streams"] > 0 else None

            control_probe = {}
            if args.tcp_control:
                probing = time.monotonic()
                member = run("proxy", "probe", "--state-dir", proxy)
                control_probe = {
                    "node": member["node"],
                    "seconds": time.monotonic() - probing,
                }
                assert control_probe["node"] == proxy_nodes["proxy"]
                assert control_probe["seconds"] < 4
                pending_control = run("peer", "inspect", "--state-dir", proxy / "peer")
            else:
                pending_control = wait(
                    pending_proxy_control,
                    "proxy control request pending after relay loss",
                    timeout=12,
                )
            proxy_child = role_sessions["proxy"].daemon
            stopping = time.monotonic()
            proxy_child.send_signal(signal.SIGTERM)
            assert proxy_child.wait(timeout=4) == 0
            assert not list((proxy / "peer").glob("*.sock"))
            report["proxy_shutdown_after_relay_loss"] = {
                "seconds": time.monotonic() - stopping,
                "pending": pending_control["active_streams"],
                "peer_sockets_removed": True,
                "control_transport": report["control_transport"],
                "control_probe": control_probe,
            }
            checked(
                "TCP control remains usable after relay loss and proxy shutdown collects private sockets"
                if args.tcp_control
                else "attachment proxy cancellation collects a pending control request and private sockets after relay loss"
            )
        assert all(
            sha256(REPO / name) == digest for name, digest in report["source"].items()
        ), "source changed during the workflow"
        report["status"] = "passed"
    except Exception:  # noqa: BLE001 - preserve all native failure evidence
        report["error"] = traceback.format_exc()
        report["failure_peers"] = {}
        for name, directory in directories.items():
            if (directory / "peer/peer.sock").exists():
                try:
                    report["failure_peers"][name] = run(
                        "peer", "inspect", "--state-dir", directory / "peer", timeout=3
                    )
                except Exception as error:  # noqa: BLE001 - diagnostics cannot skip cleanup
                    report["failure_peers"][name] = {"error": str(error)}
    finally:
        for child in reversed(children):
            if child.poll() is None:
                child.send_signal(signal.SIGTERM)
                try:
                    child.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=10)
                    report["status"] = "failed"
        try:
            session.stop_daemon()
        except Exception:  # noqa: BLE001 - still collect and terminate recorded owners
            report["daemon_cleanup_error"] = traceback.format_exc()
            report["status"] = "failed"
        try:
            identities = []
            for observer in observers:
                try:
                    identities.extend(observer.stop())
                except Exception:  # noqa: BLE001 - retain partial ownership evidence
                    identities.extend(list(observer.identities.values()))
                    report["observer_error"] = traceback.format_exc()
                    report["status"] = "failed"
            forced, live = terminate_owned(identities)
            sockets = [
                str(path)
                for directory in directories.values()
                for path in (directory / "peer").glob("*.sock")
            ]
            report["cleanup"] = {
                "forced": forced,
                "live": live,
                "peer_sockets": sockets,
                "observed_processes": len(identities),
                "children": [
                    {
                        "pid": child.pid,
                        "exit_code": child.poll(),
                        "expected_exit_code": expected_child_exits.get(child, 0),
                    }
                    for child in children
                ],
            }
            assert (
                not forced
                and not live
                and not sockets
                and all(not process(record) for record in identities)
                and all(
                    child.poll() == expected_child_exits.get(child, 0)
                    for child in children
                )
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - report cleanup separately from application failure
            report["cleanup_error"] = traceback.format_exc()
            report["status"] = "failed"
        try:
            limits.stop()
        except Exception:  # noqa: BLE001 - preserve accounting failures in the report
            report["resource_error"] = traceback.format_exc()
            report["status"] = "failed"
        report["resources"] = {
            "peak_vmm_count": limits.peak_vmm_count,
            "minimum_disk_free_bytes": limits.minimum_disk_free_bytes,
        }
        if not limits.valid():
            report["status"] = "failed"
        report["seconds"] = time.monotonic() - started
        (output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["status"] != "passed":
        print(
            report.get("error", report.get("cleanup_error", "native workflow failed"))
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
