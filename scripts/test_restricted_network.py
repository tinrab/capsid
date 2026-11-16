#!/usr/bin/env python3
"""Exercise restricted networking through a TAP or local/enrolled microVM."""

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
import secrets
import select
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import restricted_agents
import restricted_workloads
import test_egress_proxy as fixture
from acceptance_process import process as process_alive
from cli_session import CliSession
from registry_fixture import RegistryFixture
from restricted_peer_path import PeerPath

REPO = Path(__file__).resolve().parent.parent


@contextlib.contextmanager
def state_directory(directory="/tmp"):
    root = Path(tempfile.mkdtemp(prefix="cell-rn-", dir=directory))
    try:
        yield root
    except BaseException:
        # A failed stop/removal is not permission to delete a live VM's files.
        print(f"Retained diagnostic state: {root}", file=sys.stderr)
        raise
    else:
        shutil.rmtree(root)


def emit(value):
    print(json.dumps(value), flush=True)


def complete_checksum(packet):
    # AF_PACKET does not carry veth CHECKSUM_PARTIAL metadata into a TAP write.
    # Complete checksums in this fixture bridge, as a guest virtio driver would.
    if packet[12:14] != b"\x08\x00" or len(packet) < 34:
        return packet
    header = (packet[14] & 15) * 4
    length = int.from_bytes(packet[16:18], "big")
    protocol = packet[23]
    fragment = int.from_bytes(packet[20:22], "big")
    if (
        protocol not in (6, 17)
        or fragment & 0x3FFF
        or length < header + 20
        or len(packet) < 14 + length
    ):
        return packet
    result = bytearray(packet)
    offset = 14 + header + (16 if protocol == 6 else 6)
    result[offset : offset + 2] = b"\x00\x00"
    pseudo = packet[26:34] + bytes([0, protocol]) + (length - header).to_bytes(2, "big")
    data = pseudo + result[14 + header : 14 + length]
    if len(data) % 2:
        data += b"\x00"
    total = sum(word[0] for word in struct.iter_unpack("!H", data))
    while total >> 16:
        total = (total & 0xFFFF) + (total >> 16)
    value = (~total & 0xFFFF) or 0xFFFF
    result[offset : offset + 2] = value.to_bytes(2, "big")
    return result


def bridge():
    # Pass Ethernet frames between Linux's guest TCP stack and the real TAP.
    # All production guest0 ingress/input/forward rules remain installed.
    with open("/dev/net/tun", "r+b", buffering=0) as tap:
        fcntl.ioctl(tap, 0x400454CA, struct.pack("16sH", b"guest0", 0x1002))
        with socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3)) as link:
            link.bind(("relay0", 0))
            emit({"event": "bridge_ready"})
            while True:
                ready, _, _ = select.select([tap, link, sys.stdin.buffer], [], [])
                if sys.stdin.buffer in ready:
                    return
                if tap in ready:
                    link.send(complete_checksum(tap.read(65536)))
                if link in ready:
                    packet, address = link.recvfrom(65536)
                    if address[2] != socket.PACKET_OUTGOING:
                        tap.write(complete_checksum(packet))


def guest():
    emit({"event": "guest_ready"})
    for line in sys.stdin:
        request = json.loads(line)
        arguments = [
            "curl",
            "--silent",
            "--show-error",
            "--noproxy",
            "",
            "--max-time",
            "2",
        ]
        if request.get("proxy", True):
            arguments += ["--proxy", "http://172.30.0.1:3128"]
        arguments += request.get("extra", []) + [request["url"]]
        result = subprocess.run(arguments, capture_output=True, timeout=4)
        emit(
            {
                "code": result.returncode,
                "body": result.stdout.decode(errors="replace"),
                "error": result.stderr.decode(errors="replace"),
            }
        )


def send(process, request):
    process.stdin.write((json.dumps(request) + "\n").encode())
    process.stdin.flush()
    return fixture.line(process)


def enter(pid, arguments):
    return fixture.command(["nsenter", f"--net=/proc/{pid}/ns/net", "--", *arguments])


def peer_profiles(session, root, directories, peer_path):
    identities = {}
    addresses = {}
    for role, directory in directories.items():
        initialized = subprocess.run(
            [session.cell, "peer", "init", "--state-dir", directory / "peer"],
            capture_output=True,
            check=True,
            timeout=10,
            env=session.environment,
        )
        identities[role] = json.loads(initialized.stdout)["peer"]
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        addresses[role] = f"/ip4/127.0.0.1/tcp/{port}"
    peer_path.configure(identities, addresses)
    profiles = {}
    for role in directories:
        other = "worker" if role == "controller" else "controller"
        path = root / f"{role}-peer.json"
        path.write_text(
            json.dumps(
                {
                    "network": "cell-restricted",
                    "listen": [addresses[role]],
                    "advertise": [],
                    "relays": peer_path.relays,
                    "limits": {},
                    "peers": [
                        {
                            "id": identities[other],
                            "addresses": [peer_path.addresses[other]]
                            if role == "worker"
                            else [],
                            "protocols": [
                                "cell-control-v1",
                                "cell-bulk-v1",
                                "cell-data-v1",
                            ],
                            "gossip": False,
                        }
                    ]
                    + peer_path.extra_peers,
                    "protocols": [],
                    "topics": [],
                }
            )
        )
        profiles[role] = path
    return profiles


def native_guest(root, report, options):
    """Run one VM scenario selected by the parsed command-line `options`."""
    broker = options.broker
    enrolled = options.enrolled
    libp2p = options.libp2p
    prepared = options.prepared
    python_agent = options.python_agent
    lifecycle = options.lifecycle
    workloads = options.workloads
    recovery = options.recovery
    preparation_loss = options.preparation_loss
    admission_busy = options.admission_busy
    preparation_rejected = options.preparation_rejected
    preparation_cancel = options.preparation_cancel
    capacity_wait = options.capacity_wait
    relayed = options.relay
    accounting_loss = options.accounting_loss
    owner_failure = options.owner_failure
    cleanup_outage = options.cleanup_outage
    pressure = options.pressure
    brokered = options.brokered
    prepared = prepared or REPO / "fixtures/hello/prepared.json"
    docker = options.runtime == "docker"
    mode = "jailed" if options.jailed else "diagnostic"
    # The proxy address an application uses, by runtime.
    proxy = "127.0.0.1:3128" if docker else "172.30.0.1:3128"
    state = root / "cell"
    state.mkdir(mode=0o700)
    key_path = root / "authority.key"
    daemon_args = ["--dns-upstream", "1.2.3.53"]
    if docker:
        daemon_args += ["--docker-socket", "/var/run/docker.sock"]
    if options.isolation == "gvisor":
        daemon_args += ["--gvisor-runtime", options.gvisor_runtime]
    if broker:
        daemon_args += ["--secret-key-file", str(key_path)]
    session = CliSession(
        REPO / "target/debug/cell",
        state,
        report,
        not options.jailed,
        daemon_args=daemon_args,
        default_egress=None,
        environment={"SSL_CERT_FILE": str(root / "ca.pem")} if broker else None,
    )
    created = None
    worker = None
    stalled = None
    registry = None
    execution_state = state
    peer_path = PeerPath(session, root, report, relayed) if libp2p else None
    try:
        if workloads:
            registry = RegistryFixture(REPO / "fixtures/oci/hello")
            session.guest_assets = REPO / "fixtures/builder/builder.json"
            session.daemon_args += ("--registry-http-loopback", registry.authority)
        if broker:
            subprocess.run(
                [session.cell, "secret", "keygen", "--output", key_path],
                capture_output=True,
                check=True,
                timeout=10,
            )
        if docker:
            session.guest_assets = REPO / "fixtures/builder/builder.json"
        session.start()
        if docker:
            session.command(
                "image",
                "import",
                "--runtime",
                "docker",
                "--name",
                "hello",
                REPO / "fixtures/oci/hello.oci.tar",
                timeout=300,
            )
        placement = []
        if enrolled:
            execution_state = root / "worker"
            execution_state.mkdir(mode=0o700)
            profiles = (
                peer_profiles(
                    session,
                    root,
                    {
                        "controller": state,
                        "worker": execution_state,
                    },
                    peer_path,
                )
                if libp2p
                else {}
            )
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                endpoint = f"127.0.0.1:{listener.getsockname()[1]}"
            session.command(
                "cluster",
                "init",
                "--endpoint",
                endpoint,
                *(
                    [
                        "--peer-config",
                        profiles["controller"],
                        "--control-transport",
                        "libp2p",
                    ]
                    if libp2p
                    else []
                ),
            )
            if libp2p:
                with socket.socket() as probe:
                    probe.settimeout(1)
                    assert (
                        probe.connect_ex(("127.0.0.1", int(endpoint.rsplit(":", 1)[1])))
                        != 0
                    )
            enrollment = root / "enrollment.json"
            session.command("cluster", "token", "--output", enrollment)
            joined = subprocess.run(
                [
                    session.cell,
                    "node",
                    "join",
                    "--state-dir",
                    execution_state,
                    "--enrollment-file",
                    enrollment,
                    *(["--peer-config", profiles["worker"]] if libp2p else []),
                ],
                capture_output=True,
                check=True,
                timeout=15,
                env=session.environment,
            )
            node = json.loads(joined.stdout)["node"]
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                ingress = f"127.0.0.1:{listener.getsockname()[1]}"
            with (report / "worker.log").open("wb") as output:
                worker = subprocess.Popen(
                    [
                        session.cell,
                        "worker",
                        "--state-dir",
                        execution_state,
                        *([] if options.jailed else ["--diagnostic-unjailed"]),
                        *(
                            ["--libp2p-ingress"]
                            if libp2p
                            else ["--ingress-endpoint", ingress]
                        ),
                        "--dns-upstream",
                        "1.2.3.53",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=output,
                    env=session.environment,
                )

            def capable():
                if worker.poll() is not None:
                    raise RuntimeError("enrolled worker exited; inspect worker.log")
                nodes = json.loads(session.command("cluster", "nodes", "--json"))
                return any(
                    entry["id"] == node
                    and entry["availability"] == "online"
                    and "restricted_egress"
                    in (entry.get("report") or {}).get("capabilities", [])
                    and ((entry.get("report") or {}).get("ingress") or {}).get("kind")
                    == ("libp2p" if libp2p else "direct")
                    for entry in nodes
                )

            session.wait(capable, timeout=20)
            placement = ["--node", node]
        routes = {}
        if broker:
            token = (root / "broker.token").read_bytes()
            secret = subprocess.run(
                [
                    session.cell,
                    "--socket",
                    session.socket_path,
                    "secret",
                    "put",
                    "mock-api",
                    "--json",
                ],
                input=token,
                capture_output=True,
                check=True,
                timeout=10,
                env=session.environment,
            )
            reference = json.loads(secret.stdout)["reference"]
            route_path = root / "broker-route.json"
            route_path.write_text(
                json.dumps(
                    {
                        "kind": "broker",
                        "spec": {
                            "upstream": {"host": "page.fixture.test", "port": 443},
                            "methods": ["POST"],
                            "paths": ["/v1/stream", "/v1/redirect"]
                            + (["/v1/stall"] if lifecycle else []),
                            "secret": reference,
                            "credential_header": "authorization",
                            "credential_prefix": "Bearer ",
                            "limits": {
                                "concurrent": 1,
                                "requests": 2,
                                "bytes": 131072,
                                "lifetime_seconds": 60,
                                "idle_seconds": 20 if lifecycle else 10,
                            },
                        },
                    }
                )
            )
            route = json.loads(
                session.command("egress", "put", "mock-api", "--file", route_path)
            )
            routes["api"] = route["reference"]
            if lifecycle:
                original = route_path.read_text()
                live_route = json.loads(original)
                live_route["spec"]["paths"] = ["/v1/stall"]
                route_path.write_text(json.dumps(live_route))
                routes["live"] = json.loads(
                    session.command(
                        "egress",
                        "put",
                        "live-api",
                        "--file",
                        route_path,
                    )
                )["reference"]
                route_path.write_text(original)
            bad = json.loads(route_path.read_text())
            bad["spec"]["upstream"]["host"] = "wrong.fixture.test"
            route_path.write_text(json.dumps(bad))
            invalid_tls = json.loads(
                session.command("egress", "put", "invalid-tls", "--file", route_path)
            )
            routes["invalid-tls"] = invalid_tls["reference"]
        policy = root / "policy.json"
        policy.write_text(
            json.dumps(
                {
                    "kind": "policy",
                    "spec": {
                        "brokers": routes,
                        "permissions": [
                            {
                                "destination": {
                                    "host": "page.fixture.test",
                                    "port": 80,
                                },
                                "operation": "http",
                            }
                        ],
                        "limits": {
                            "concurrent": 2,
                            "requests": 64,
                            "bytes": 262144,
                            "lifetime_seconds": 60,
                            "idle_seconds": 20 if lifecycle else 10,
                        },
                    },
                }
            )
        )
        session.command("egress", "put", "native", "--file", policy)
        if workloads:

            def restart_worker(while_down):
                nonlocal worker
                arguments = worker.args
                worker.kill()
                worker.wait(timeout=5)
                while_down()
                with (report / "worker.log").open("ab") as output:
                    worker = subprocess.Popen(
                        arguments,
                        stdin=subprocess.DEVNULL,
                        stdout=output,
                        stderr=output,
                        env=session.environment,
                    )
                return worker

            checks, identities, tokens = restricted_workloads.run(
                session,
                root,
                report,
                registry,
                worker,
                execution_state,
                recovery,
                restart_worker,
                preparation_loss,
                admission_busy,
                preparation_rejected,
                preparation_cancel,
                capacity_wait,
                peer_path,
                accounting_loss,
                owner_failure,
                cleanup_outage,
                pressure,
            )
            path_record = peer_path.observe() if peer_path is not None else None
            if worker is not None:
                worker.terminate()
                worker.wait(timeout=15)
                assert not (execution_state / "egress.sock").exists()
            session.stop_daemon()
            if peer_path is not None:
                peer_path.close()
            fixture.wait_for(
                lambda: all(not process_alive(record) for record in identities)
            )
            for path in [
                *state.rglob("*.json"),
                *state.rglob("*.db"),
                *execution_state.rglob("*.json"),
                *execution_state.rglob("*.db"),
                *report.rglob("*.json"),
                *report.glob("daemon-*.log"),
                *report.glob("worker.log"),
            ]:
                assert all(token not in path.read_bytes() for token in tokens), path
            return {
                "scope": f"{mode}_firecracker_restricted_workload_lifecycle",
                "application_vms_started": 5
                + (not enrolled)
                + bool(owner_failure)
                + bool(cleanup_outage)
                + pressure
                + (
                    3
                    if capacity_wait
                    else 1
                    if preparation_loss or admission_busy
                    else 0
                ),
                "peer_path": path_record,
                "capacity_wait": capacity_wait,
                "host_cpu_affinity": sorted(os.sched_getaffinity(0)),
                "preparation_reply_loss": preparation_loss,
                "admission_busy": admission_busy,
                "preparation_rejection": preparation_rejected,
                "preparation_cancellation": preparation_cancel,
                "recovery": recovery,
                "accounting_reply_loss": accounting_loss,
                "owner_failure": owner_failure,
                "cleanup_outage": cleanup_outage,
                "management_pressure": pressure,
                "jailed_qualified": options.jailed,
                "execution": "enrolled_libp2p"
                if libp2p
                else "enrolled_tcp"
                if enrolled
                else "local",
                "checks": (["tcp_control_listener_disabled"] if libp2p else [])
                + checks
                + [
                    "all_observed_owned_processes_ended",
                    "credentials_absent_from_retained_metadata_and_results",
                ],
                "all_processes_ended": True,
                "binary_sha256": hashlib.sha256(session.cell.read_bytes()).hexdigest(),
                "builder_assets_sha256": hashlib.sha256(
                    session.guest_assets.read_bytes()
                ).hexdigest(),
                "driver_sha256": hashlib.sha256(
                    Path(__file__).read_bytes()
                ).hexdigest(),
                "workload_driver_sha256": hashlib.sha256(
                    Path(restricted_workloads.__file__).read_bytes()
                ).hexdigest(),
            }
        if brokered:
            # Public egress sets no proxy; the broker URL is the only gateway hint.
            application = 'set -e; mkdir -p /state; test -z "$HTTP_PROXY$http_proxy$HTTPS_PROXY"; test -n "$CELL_BROKER_URL"; echo allowed-page > /state/result; echo FETCHED; '
        else:
            application = "set -e; mkdir -p /state; /bin/busybox wget -Y on -O /state/result http://page.fixture.test/; echo FETCHED; "
        if broker:
            application += '/bin/busybox wget -Y off -S -O /state/stream --post-data=fixture --header="Authorization: caller" --header="X-API-Key: caller" --header="Cookie: session=caller" --header="X-Original-URL: http://metadata.invalid/" "$CELL_BROKER_URL/api/v1/stream"; echo STREAMED; '
        application += "sleep 120"
        argv = (
            ["/bin/python3", "-B", "-u", "/app/restricted_agent.py"]
            if python_agent
            else ["/bin/sh", "-c", application]
        )
        created = True
        request_id = str(uuid.uuid4())
        launch = subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "run",
                "--request-id",
                request_id,
                "--name",
                "agent",
                *(
                    [
                        "--runtime",
                        "docker",
                        "--isolation",
                        options.isolation,
                        "--entrypoint",
                        "",
                    ]
                    if docker
                    else ["--prepared", prepared]
                ),
                "--egress-policy",
                "brokered:native" if brokered else "native",
                "--detach",
                *placement,
                "--memory-mib",
                "512",
                "--writable-mib",
                "128",
                *(["hello"] if docker else []),
                "--",
                *argv,
            ],
            capture_output=True,
            text=True,
            timeout=240,
            env=session.environment,
        )
        continued_pending = (
            launch.returncode != 0
            and "remains pending; inspect the instance" in launch.stderr
        )
        if launch.returncode != 0 and not continued_pending:
            raise AssertionError(f"run failed: {launch.stdout}\n{launch.stderr}")
        (report / "launch-status.json").write_text(
            json.dumps(
                {
                    "request_id": request_id,
                    "initial_cli_exit": launch.returncode,
                    "continued_pending_operation": continued_pending,
                    "submissions": 1,
                },
                indent=2,
            )
            + "\n"
        )

        def running():
            instance = session.inspect("agent")
            if instance["observed"]["kind"] == "failed":
                raise AssertionError(instance)
            return instance if instance["observed"]["kind"] == "running" else None

        def retain_attempt():
            stuck = session.inspect("agent")
            (report / "stuck-instance.json").write_text(json.dumps(stuck, indent=2))
            attempt = execution_state / "attempts" / stuck["attempt"]
            if attempt.exists():
                shutil.copytree(
                    attempt,
                    report / "stuck-attempt",
                    ignore=shutil.ignore_patterns("*.sock", "*.ext4"),
                )

        try:
            instance = session.wait(running, timeout=120)
        except (TimeoutError, AssertionError):
            retain_attempt()
            raise
        result = root / "result"

        def fetched():
            output = session.execute(
                "exec",
                "agent",
                "--",
                "/bin/sh",
                "-c",
                "/bin/busybox cat /state/result 2>/dev/null || true",
            )
            return output.stdout == "allowed-page\n"

        try:
            session.wait(fetched, timeout=10)
            session.command("cp", "agent:/state/result", result)
        except (TimeoutError, AssertionError):
            retain_attempt()
            raise
        assert result.read_text() == "allowed-page\n"
        broker_checks = []
        if broker:

            def stream_contents():
                return session.command(
                    "exec",
                    "agent",
                    "--",
                    "/bin/sh",
                    "-c",
                    "/bin/busybox cat /state/stream 2>/dev/null || true",
                )

            session.wait(lambda: stream_contents() == "data: first\n\n", timeout=8)
            (root / "broker-continue").touch()
            session.wait(
                lambda: stream_contents() == "data: first\n\ndata: second\n\n",
                timeout=8,
            )
            saved = root / "streamed-result"
            session.command("cp", "agent:/state/stream", saved)
            assert token not in saved.read_bytes()
            if python_agent:
                session.wait(
                    lambda: (
                        session.command(
                            "exec",
                            "agent",
                            "--",
                            "/bin/sh",
                            "-c",
                            "test -f /state/report.json && echo READY || true",
                        ).strip()
                        == "READY"
                    ),
                    timeout=5,
                )
                saved_report = report / "python-result.json"
                session.command("cp", "agent:/state/report.json", saved_report)
                result = json.loads(saved_report.read_text())
                assert result["proxy_configured"]
                assert result["page"] == "allowed-page\n"
                assert result["stream"] == "data: first\n\ndata: second\n\n"
                assert token not in saved_report.read_bytes()
            observed = json.loads((root / "broker-observed.json").read_text())
            assert (
                observed["credential_matches"]
                and observed["caller_overrides_removed"]
                and observed["requests"] == 1
            ), observed
            environment = session.command(
                "exec",
                "agent",
                "--",
                "/bin/sh",
                "-c",
                'for env in /proc/[0-9]*/environ; do /bin/busybox cat "$env" 2>/dev/null || true; done',
            )
            assert token not in environment.encode()
            application_logs = session.command("logs", "agent")
            assert token not in application_logs.encode()
            assert (
                "set-cookie:" not in application_logs.lower()
                and "authorization:" not in application_logs.lower()
            )
            for path, post, status in [
                ("api/v1/stream", False, "403"),
                ("api/v1/not-granted", True, "403"),
                ("invalid-tls/v1/stream", True, "502"),
                ("api/v1/redirect", True, "302"),
                ("api/v1/stream", True, "429"),
            ]:
                arguments = [
                    session.cell,
                    "--socket",
                    session.socket_path,
                    "exec",
                    "agent",
                    "--",
                    "/bin/busybox",
                    "timeout",
                    "3",
                    "/bin/busybox",
                    "wget",
                    "-S",
                    "-Y",
                    "off",
                    "-O",
                    "/dev/null",
                ]
                if post:
                    arguments += ["--post-data=fixture"]
                arguments += [f"http://{proxy}/broker/" + path]
                rejected = subprocess.run(arguments, capture_output=True, timeout=6)
                if status != "302":
                    assert rejected.returncode != 0, (
                        path,
                        rejected.stdout,
                        rejected.stderr,
                    )
                assert status in rejected.stderr.decode(), (path, rejected.stderr)
                if status == "429":
                    # BusyBox stops printing after an error status line. Use the
                    # Python client's HTTPError response to inspect actual headers.
                    if python_agent:
                        quota = json.loads(
                            session.command(
                                "exec",
                                "agent",
                                "--",
                                "/bin/python3",
                                "-B",
                                "-c",
                                "import json, urllib.request, urllib.error\n"
                                "try:\n"
                                f"    response = urllib.request.urlopen(urllib.request.Request('http://{proxy}/broker/api/v1/stream', data=b'fixture'), timeout=3)\n"
                                "    print(json.dumps({'status': response.status, 'error': response.headers.get('x-cell-egress-error')}))\n"
                                "except urllib.error.HTTPError as response:\n"
                                "    print(json.dumps({'status': response.code, 'error': response.headers.get('x-cell-egress-error')}))\n",
                            )
                        )
                        (report / "quota-response.json").write_text(
                            json.dumps(quota, indent=2) + "\n"
                        )
                        assert quota == {"status": 429, "error": "quota_exceeded"}, (
                            quota
                        )
            observed = json.loads((root / "broker-observed.json").read_text())
            assert observed["requests"] == 2 and observed["path"] == "/v1/redirect", (
                observed
            )
            broker_checks = [
                "verified_tls_credential_injection",
                "caller_authority_removed",
                "incremental_broker_response_before_upstream_completion",
                "credential_absent_from_guest_environment_and_result",
                "credential_response_headers_not_forwarded",
                "tls_identity_method_and_path_denied",
                "upstream_redirect_not_followed",
                "exhausted_route_returns_429_without_another_upstream_dispatch",
            ]
        denied = subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "exec",
                "agent",
                "--",
                "/bin/busybox",
                "timeout",
                "3",
                "/bin/busybox",
                "wget",
                "-Y",
                "off",
                "-T",
                "2",
                "-O",
                "/dev/null",
                "http://1.2.3.4/",
            ],
            capture_output=True,
            timeout=6,
        )
        # Brokered egress keeps public access, so only restricted egress denies.
        assert brokered or denied.returncode != 0
        attempt = instance["attempt"]
        context = json.loads(
            (execution_state / "attempts" / attempt / "supervisor.json").read_text()
        )["restricted_context"]
        network = json.loads(
            (execution_state / "attempts" / attempt / "network.json").read_text()
        )
        helpers = [
            network[key]
            for key in ["dns", "proxy", "gateway", "supervisor"]
            if network.get(key)
        ]
        snapshot = json.loads(
            (execution_state / "attempts" / attempt / "status.json").read_text()
        )
        assert snapshot["runtime"]["kind"] == "running"
        helpers.append(snapshot["runtime"]["process"])
        grant = json.loads(
            session.command("egress", "grant", context["handle"]["grant"])
        )
        assert grant["usage"]["requests"] >= 1 and grant["usage"]["bytes"] > 0
        details = json.loads(session.command("egress", "status", "agent"))
        assert details["grant"]["id"] == context["handle"]["grant"]
        assert details["authorization"] == "active"
        assert details["grant"]["policy"] == grant["policy"]
        assert details["remaining"]["bytes"] == 262144 - grant["usage"]["bytes"]
        (report / "grant-details.json").write_text(json.dumps(details, indent=2) + "\n")
        if broker:
            assert details["brokers"]["api"]["remaining"]["requests"] == 0
            assert token not in json.dumps(details).encode()
            assert (
                grant["brokers"]["api"]["requests"] == 2
                and grant["brokers"]["api"]["bytes"] > 0
            )
            assert (
                grant["brokers"]["invalid-tls"]["requests"] == 1
                and grant["brokers"]["invalid-tls"]["bytes"] > 0
            )
        if lifecycle:
            stalled = subprocess.Popen(
                [
                    session.cell,
                    "--socket",
                    session.socket_path,
                    "exec",
                    "agent",
                    "--",
                    "/bin/busybox",
                    "wget",
                    "-Y",
                    "off",
                    "-O",
                    "/state/stalled",
                    "--post-data=fixture",
                    f"http://{proxy}/broker/live/v1/stall",
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=session.environment,
            )
            session.wait(lambda: (root / "broker-stall-open").exists(), timeout=8)
            session.wait(
                lambda: (
                    session.command(
                        "exec",
                        "agent",
                        "--",
                        "/bin/sh",
                        "-c",
                        "cat /state/stalled 2>/dev/null || true",
                    )
                    == "data: first\n\n"
                ),
                timeout=5,
            )
            active = json.loads(
                session.command("egress", "grant", context["handle"]["grant"])
            )
            assert active["brokers"]["live"]["active"] == 1
            open_page = json.loads(
                session.command(
                    "egress",
                    "operations",
                    context["handle"]["grant"],
                    "--state",
                    "open",
                )
            )
            live_open = [
                operation
                for operation in open_page["operations"]
                if operation["target"].get("route") == "live"
            ]
            assert len(live_open) == 1 and live_open[0]["state"]["kind"] == "dispatched"
        revocation = json.loads(
            session.command("egress", "revoke", context["handle"]["grant"])
        )
        if lifecycle:
            output, error = stalled.communicate(timeout=6)
            assert stalled.returncode != 0, (output, error)
            session.wait(lambda: (root / "broker-stall-closed").exists(), timeout=2)
            session.wait(
                lambda: (
                    json.loads(
                        session.command("egress", "grant", context["handle"]["grant"])
                    )["usage"]["active"]
                    == 0
                ),
                timeout=5,
            )
            retained = json.loads(
                session.command("egress", "grant", context["handle"]["grant"])
            )
            assert retained["usage"]["requests"] == revocation["usage"]["requests"]
            assert retained["usage"]["bytes"] == revocation["usage"]["bytes"]
            page = json.loads(
                session.command(
                    "egress",
                    "operations",
                    context["handle"]["grant"],
                    "--state",
                    "uncertain",
                )
            )
            operations = page["operations"]
            assert "next" not in page
            details = json.loads(
                session.command(
                    "egress", "grant", context["handle"]["grant"], "--details"
                )
            )
            assert (
                details["authorization"] == "revoked"
                and details["open_operations"] == []
            )
            assert token not in json.dumps([details, page]).encode()
            live = [
                operation
                for operation in operations
                if operation["target"].get("route") == "live"
            ]
            assert len(live) == 1 and live[0]["state"] == {
                "kind": "closed",
                "outcome": "uncertain",
            }, live
            (report / "revoked-operation.json").write_text(
                json.dumps(
                    {
                        "state": live[0]["state"],
                        "bytes": live[0]["bytes"],
                        "upstream_closed": True,
                    },
                    indent=2,
                )
                + "\n"
            )
        revoked = subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "exec",
                "agent",
                "--",
                "/bin/busybox",
                "timeout",
                "3",
                "/bin/busybox",
                "env",
                f"http_proxy=http://{proxy}",
                "/bin/busybox",
                "wget",
                "-Y",
                "on",
                "-O",
                "/dev/null",
                "http://page.fixture.test/",
            ],
            capture_output=True,
            timeout=6,
        )
        assert revoked.returncode != 0
        assert session.inspect("agent")["observed"]["kind"] == "running"
        if lifecycle:
            assert (
                session.command(
                    "exec",
                    "agent",
                    "--",
                    "/bin/sh",
                    "-c",
                    "sleep 12; cat /state/result; echo STILL-MANAGEABLE",
                )
                == "allowed-page\nSTILL-MANAGEABLE\n"
            )
            current = session.inspect("agent")
            assert (
                current["attempt"] == attempt
                and current["observed"]["kind"] == "running"
            )
            repeated = subprocess.run(
                revoked.args, capture_output=True, timeout=6, env=session.environment
            )
            assert repeated.returncode != 0
            assert (
                json.loads((root / "broker-observed.json").read_text())["requests"] == 3
            )
            for process in helpers:
                fields = (
                    Path(f"/proc/{process['pid']}/stat")
                    .read_text()
                    .rsplit(")", 1)[1]
                    .split()
                )
                assert fields[0] != "Z" and int(fields[19]) == process["start_ticks"]
            broker_checks += [
                "revocation_aborts_dispatched_stream_without_replay",
                "revoked_cleanup_releases_slots_and_retains_charges",
                "same_vm_and_helpers_remain_manageable_after_12_seconds",
            ]
        session.command("stop", "agent")
        session.command("rm", "agent")
        session.wait(
            lambda: json.loads(session.command("ps", "--json")) == [], timeout=15
        )
        created = None
        grant = json.loads(
            session.command("egress", "grant", context["handle"]["grant"])
        )
        session.wait(
            lambda: (
                json.loads(
                    session.command("egress", "grant", context["handle"]["grant"])
                )["usage"]["active"]
                == 0
            ),
            timeout=10,
        )
        grant = json.loads(
            session.command("egress", "grant", context["handle"]["grant"])
        )
        assert grant["state"]["kind"] == "revoked"
        for process in helpers:
            try:
                fields = (
                    Path(f"/proc/{process['pid']}/stat")
                    .read_text()
                    .rsplit(")", 1)[1]
                    .split()
                )
            except FileNotFoundError:
                continue
            assert fields[0] == "Z" or int(fields[19]) != process["start_ticks"], (
                process
            )
        table = "cell_" + attempt.replace("-", "")
        assert (
            table
            not in fixture.command(["nft", "-j", "list", "tables"]).stdout.decode()
        )
        interface = "ce" + attempt.replace("-", "")[:12]
        assert (
            interface
            not in fixture.command(["ip", "-j", "link", "show"]).stdout.decode()
        )
        if worker is not None:
            worker.terminate()
            worker.wait(timeout=15)
            assert not (execution_state / "egress.sock").exists()
        session.stop_daemon()
        if broker:
            for path in [
                *state.rglob("*.json"),
                *state.rglob("*.db"),
                *execution_state.rglob("*.json"),
                *execution_state.rglob("*.db"),
                *report.glob("daemon-*.log"),
                *report.glob("worker.log"),
            ]:
                assert token not in path.read_bytes(), path
        return {
            "scope": f"{mode}_{options.runtime}_credential_broker"
            if broker
            else f"{mode}_{options.runtime}_restricted_http",
            "runtime": options.runtime,
            "isolation": options.isolation,
            "vms_started": 1,
            "jailed_qualified": options.jailed,
            "execution": "enrolled_libp2p"
            if libp2p
            else "enrolled_tcp"
            if enrolled
            else "local",
            "application": "python" if python_agent else "busybox",
            "checks": (["tcp_control_listener_disabled"] if libp2p else [])
            + (
                ["python_standard_library_proxy_streaming_and_saved_report"]
                if python_agent
                else []
            )
            + broker_checks
            + [
                *(
                    ["public_egress_without_proxy_settings"]
                    if brokered
                    else [
                        "guest_uses_injected_proxy",
                        "ordinary_file_retrieval",
                        "direct_ipv4_denied",
                    ]
                ),
                "grant_accounting",
                "revocation_denies_new_requests_while_vm_remains_manageable",
                "confirmed_stop_and_removal",
                "helper_identities_interfaces_and_rules_collected",
            ],
            "all_processes_ended": session.daemon.poll() is not None
            and (worker is None or worker.poll() is not None),
            "binary_sha256": hashlib.sha256(session.cell.read_bytes()).hexdigest(),
            "guest_manifest_sha256": hashlib.sha256(prepared.read_bytes()).hexdigest(),
            "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        }
    finally:
        if stalled is not None and stalled.poll() is None:
            stalled.terminate()
            stalled.communicate(timeout=5)
        try:
            if (
                session.daemon is not None
                and session.daemon.poll() is None
                and created is not None
            ):
                instances = json.loads(session.command("ps", "--json"))
                if any(instance["spec"]["name"] == "agent" for instance in instances):
                    session.command("stop", "agent")
                    session.command("rm", "agent")
        finally:
            try:
                session.stop_daemon()
            finally:
                try:
                    if worker is not None and worker.poll() is None:
                        worker.terminate()
                        worker.wait(timeout=15)
                finally:
                    try:
                        if peer_path is not None:
                            peer_path.close()
                    finally:
                        if registry is not None:
                            registry.close()


def inside(report, options):
    """Set up the namespace fixture and run the scenario `options` selects."""
    vm = options.vm
    broker = options.broker
    enrolled = options.enrolled
    agents = options.agents
    report.mkdir(parents=True, exist_ok=False)
    processes = []
    owner = client = None
    checks = []
    # Docker bind-mounts state paths, so its daemon must see the state directory.
    with state_directory(
        "/var/tmp" if options.runtime == "docker" or options.jailed else "/tmp"
    ) as temporary:
        root = Path(temporary)
        root.chmod(0o700)
        certificate, key = root / "fixture.pem", root / "fixture.key"
        fixture.command(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=page.fixture.test",
                "-addext",
                "subjectAltName=DNS:page.fixture.test",
                "-keyout",
                str(key),
                "-out",
                str(certificate),
            ]
        )
        fixture_options = {}
        if broker:
            certificate.rename(root / "ca.pem")
            key.rename(root / "ca.key")
            signing = root / "server.ext"
            signing.write_text(
                "basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:page.fixture.test\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n"
            )
            fixture.command(
                [
                    "openssl",
                    "req",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-keyout",
                    str(key),
                    "-out",
                    str(root / "server.csr"),
                    "-subj",
                    "/CN=page.fixture.test",
                ]
            )
            fixture.command(
                [
                    "openssl",
                    "x509",
                    "-req",
                    "-in",
                    str(root / "server.csr"),
                    "-CA",
                    str(root / "ca.pem"),
                    "-CAkey",
                    str(root / "ca.key"),
                    "-CAcreateserial",
                    "-days",
                    "1",
                    "-extfile",
                    str(signing),
                    "-out",
                    str(certificate),
                ]
            )
            (root / "broker.token").write_text(secrets.token_hex(24))
            (root / "broker.token").chmod(0o600)
            fixture_options["broker_token_file"] = str(root / "broker.token")
        config = root / "fixture.json"
        config.write_text(
            json.dumps(
                {
                    "root": str(root),
                    "certificate": str(certificate),
                    "key": str(key),
                    **fixture_options,
                }
            )
        )
        binary = REPO / "target/debug/examples/egress_proxy"
        with (
            (report / "processes.log").open("wb") as log,
            contextlib.ExitStack() as cleanup,
        ):

            def start(arguments):
                process = subprocess.Popen(
                    arguments, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log
                )
                cleanup.callback(fixture.end, process)
                processes.append(process)
                return process

            try:
                fixture.command(["ip", "link", "set", "lo", "up"])
                fixture.command(["sysctl", "-qw", "net.ipv4.ip_forward=1"])
                upstream = start(
                    [
                        "unshare",
                        "--net",
                        sys.executable,
                        __file__,
                        "--fixture",
                        str(config),
                    ]
                )
                fixture.wait_for(lambda: (root / "namespace-ready").exists())
                fixture.command(
                    [
                        "ip",
                        "link",
                        "add",
                        "fixture0",
                        "type",
                        "veth",
                        "peer",
                        "name",
                        "fixture1",
                    ]
                )
                fixture.command(
                    ["ip", "link", "set", "fixture1", "netns", str(upstream.pid)]
                )
                fixture.command(
                    ["ip", "addr", "add", "10.44.0.1/30", "dev", "fixture0"]
                )
                fixture.command(["ip", "link", "set", "fixture0", "up"])
                enter(
                    upstream.pid,
                    ["ip", "addr", "add", "10.44.0.2/30", "dev", "fixture1"],
                )
                enter(upstream.pid, ["ip", "link", "set", "fixture1", "up"])
                enter(upstream.pid, ["ip", "link", "set", "lo", "up"])
                for address in ["1.2.3.4/32", "1.2.3.53/32"]:
                    enter(upstream.pid, ["ip", "addr", "add", address, "dev", "lo"])
                fixture.command(
                    ["ip", "route", "add", "1.2.3.0/24", "via", "10.44.0.2"]
                )
                (root / "configured").touch()
                fixture.wait_for(lambda: (root / "serving").exists())
                if agents:
                    summary = restricted_agents.run(
                        root,
                        report,
                        agents,
                        REPO / "fixtures/builder/builder.json",
                        enrolled,
                    )
                    fixture.end(upstream)
                    assert upstream.returncode == 0
                    (report / "summary.json").write_text(
                        json.dumps(summary, indent=2) + "\n"
                    )
                    emit(summary)
                    return
                if vm:
                    summary = native_guest(root, report, options)
                    fixture.end(upstream)
                    assert upstream.returncode == 0
                    (report / "summary.json").write_text(
                        json.dumps(summary, indent=2) + "\n"
                    )
                    emit(summary)
                    return
                api_socket = root / "authority.sock"
                authority_config = root / "authority.json"
                authority_config.write_text(
                    json.dumps(
                        {
                            "root": str(root / "authority"),
                            "listen": "127.0.0.1:3128",
                            "dns_upstream": "1.2.3.53",
                            "protected": [],
                            "authority_socket": str(api_socket),
                            "limits": {
                                "concurrent": 2,
                                "requests": 64,
                                "bytes": 262144,
                                "lifetime_seconds": 60,
                                "idle_seconds": 3,
                            },
                        }
                    )
                )
                authority = start([binary, authority_config])
                grant = fixture.line(authority)["grant"]
                network_config = root / "network.json"
                state = root / "network"
                network_config.write_text(
                    json.dumps(
                        {
                            "root": str(state),
                            "network": {
                                "dns_upstream": "1.2.3.53",
                                "protected_addresses": [],
                            },
                            "context": {
                                "api_socket": str(api_socket),
                                "handle": {
                                    "grant": grant["id"],
                                    "scope": grant["scope"],
                                    "generation": grant["generation"],
                                },
                            },
                        }
                    )
                )
                owner = start([binary, "--network", network_config])
                ready = fixture.line(owner, timeout=15)
                assert ready["event"] == "network_ready"
                lease_path = (
                    state / "attempts" / grant["scope"]["attempt"] / "network.json"
                )
                lease = json.loads(lease_path.read_text())
                assert lease["schema_version"] == 4 and lease["public_egress"] is False
                client = start(
                    ["unshare", "--net", sys.executable, __file__, "--guest"]
                )
                assert fixture.line(client)["event"] == "guest_ready"
                enter(
                    owner.pid,
                    [
                        "ip",
                        "link",
                        "add",
                        "relay0",
                        "type",
                        "veth",
                        "peer",
                        "name",
                        "eth0",
                    ],
                )
                enter(
                    owner.pid, ["ip", "link", "set", "eth0", "netns", str(client.pid)]
                )
                enter(owner.pid, ["ip", "link", "set", "relay0", "up"])
                for arguments in [
                    ["ip", "link", "set", "lo", "up"],
                    ["ip", "link", "set", "eth0", "address", "02:fc:00:00:00:02"],
                    ["ip", "addr", "add", "172.30.0.2/30", "dev", "eth0"],
                    ["ip", "link", "set", "eth0", "up"],
                    ["ip", "route", "add", "default", "via", "172.30.0.1"],
                ]:
                    enter(client.pid, arguments)
                wire = start(
                    [
                        "nsenter",
                        f"--net=/proc/{owner.pid}/ns/net",
                        "--",
                        sys.executable,
                        __file__,
                        "--bridge",
                    ]
                )
                assert fixture.line(wire)["event"] == "bridge_ready"
                for url, extra in [
                    ("http://page.fixture.test/", []),
                    ("https://page.fixture.test/", ["--cacert", str(certificate)]),
                ]:
                    response = send(client, {"url": url, "extra": extra})
                    assert (
                        response["code"] == 0 and response["body"] == "allowed-page\n"
                    ), response
                checks.append("http_and_verified_https_through_real_tap")
                response = send(
                    client, {"url": "http://denied.fixture.test/", "extra": ["--fail"]}
                )
                assert response["code"] == 22, response
                for url in [
                    "http://1.2.3.4/",
                    "http://10.44.0.2/",
                    "http://172.30.0.1:3129/",
                ]:
                    response = send(client, {"url": url, "proxy": False})
                    assert response["code"] != 0, response
                checks.append("denied_authority_and_direct_forwarding")
                # Rewrite an allowed public upstream after userspace validation.
                # The owned node forward chain must reject its private target.
                subprocess.run(
                    ["nft", "-f", "-"],
                    input=(
                        "table ip fixture_dnat {\n chain prerouting {\n type nat hook prerouting priority -110;\n"
                        "ip daddr 1.2.3.4 tcp dport 80 dnat to 10.44.0.2:80;\n }\n}\n"
                    ).encode(),
                    check=True,
                    stdout=subprocess.PIPE,
                    timeout=5,
                )
                response = send(
                    client, {"url": "http://page.fixture.test/", "extra": ["--fail"]}
                )
                assert response["code"] != 0, response
                fixture.command(["nft", "delete", "table", "ip", "fixture_dnat"])
                checks.append("post_dnat_private_destination_denied")
                fixture.end(client)
                fixture.end(wire)
                owner.stdin.write(b"stop\n")
                owner.stdin.flush()
                assert fixture.line(owner)["event"] == "network_stopped"
                assert owner.wait(timeout=5) == 0
                assert (
                    fixture.control(authority, "inspect")["grant"]["usage"]["active"]
                    == 0
                )
                fixture.control(authority, "stop")
                assert authority.wait(timeout=5) == 0
                fixture.end(upstream)
                assert upstream.returncode == 0
                table = "cell_" + grant["scope"]["attempt"].replace("-", "")
                tables = fixture.command(
                    ["nft", "-j", "list", "tables"]
                ).stdout.decode()
                assert table not in tables
                links = fixture.command(["ip", "-j", "link", "show"]).stdout.decode()
                assert (
                    "ce" + grant["scope"]["attempt"].replace("-", "")[:12] not in links
                )
                checks.append("owned_helpers_interfaces_and_rules_collected")
                summary = {
                    "scope": "real_network_lease_with_tap_guest_stack",
                    "vms_started": 0,
                    "firecracker_guest_qualified": False,
                    "checks": checks,
                    "all_processes_ended": all(
                        process.poll() is not None for process in processes
                    ),
                    "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                }
                (report / "summary.json").write_text(
                    json.dumps(summary, indent=2) + "\n"
                )
                emit(summary)
            finally:
                diagnostics = {}
                for label, process in [("owner", owner), ("guest", client)]:
                    if process is not None and process.poll() is None:
                        for name, arguments in [
                            ("rules", ["nft", "list", "ruleset"]),
                            ("links", ["ip", "-s", "link", "show"]),
                            ("neighbors", ["ip", "neigh", "show"]),
                        ]:
                            result = subprocess.run(
                                [
                                    "nsenter",
                                    f"--net=/proc/{process.pid}/ns/net",
                                    "--",
                                    *arguments,
                                ],
                                capture_output=True,
                                timeout=5,
                            )
                            diagnostics[f"{label}_{name}"] = result.stdout.decode(
                                errors="replace"
                            )
                (report / "diagnostic.json").write_text(
                    json.dumps(diagnostics, indent=2) + "\n"
                )
                for process in reversed(processes):
                    fixture.end(process)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--inside", action="store_true")
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--bridge", action="store_true")
    parser.add_argument("--guest", action="store_true")
    parser.add_argument("--vm", action="store_true")
    parser.add_argument("--broker", action="store_true")
    parser.add_argument(
        "--runtime", choices=["firecracker", "docker"], default="firecracker"
    )
    parser.add_argument(
        "--isolation", choices=["standard", "gvisor"], default="standard"
    )
    parser.add_argument("--gvisor-runtime", default="runsc")
    parser.add_argument(
        "--jailed",
        action="store_true",
        help="run as real root with the jailer; only the network is private",
    )
    parser.add_argument(
        "--agents",
        type=Path,
        help="run the brokered agent tree from this ledger-examples OCI archive",
    )
    parser.add_argument(
        "--brokered",
        action="store_true",
        help="keep public egress and add the policy's broker routes",
    )
    parser.add_argument("--enrolled", action="store_true")
    parser.add_argument("--libp2p", action="store_true")
    parser.add_argument(
        "--relay",
        action="store_true",
        help="force peer traffic through an explicit relay",
    )
    parser.add_argument("--prepared", type=Path)
    parser.add_argument("--python-agent", action="store_true")
    parser.add_argument("--lifecycle", action="store_true")
    parser.add_argument("--workloads", action="store_true")
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--owner-failure", choices=["proxy", "supervisor"])
    parser.add_argument("--cleanup-outage", choices=["stop", "remove"])
    parser.add_argument(
        "--pressure",
        action="store_true",
        help="stall data streams and require control to stop the service",
    )
    parser.add_argument(
        "--accounting-loss",
        action="store_true",
        help="lose committed accounting replies; requires --workloads --enrolled and a fault-injection build",
    )
    parser.add_argument(
        "--preparation-loss",
        action="store_true",
        help="requires an enrolled worker and a fault-injection build",
    )
    parser.add_argument(
        "--admission-busy",
        action="store_true",
        help="requires --workloads and a fault-injection build",
    )
    parser.add_argument(
        "--preparation-rejected",
        choices=["permission_denied", "quota_exceeded"],
        help="requires --workloads --enrolled and a fault-injection build",
    )
    parser.add_argument(
        "--preparation-cancel",
        choices=["stop", "remove"],
        help="cancel with held grant/cleanup replies; requires --workloads --enrolled and a fault-injection build",
    )
    parser.add_argument(
        "--capacity-wait",
        action="store_true",
        help="exercise CPU placement pressure with roles constrained to four CPUs",
    )
    args = parser.parse_args()
    if args.cleanup_outage and not (args.workloads and args.enrolled and args.libp2p):
        parser.error("--cleanup-outage requires --workloads --enrolled --libp2p")
    if args.pressure and not (args.workloads and args.enrolled and args.libp2p):
        parser.error("--pressure requires --workloads --enrolled --libp2p")
    if args.owner_failure and not (args.workloads and args.enrolled):
        parser.error("--owner-failure requires --workloads --enrolled")
    if args.accounting_loss and not (args.workloads and args.enrolled):
        parser.error("--accounting-loss requires --workloads --enrolled")
    if args.capacity_wait:
        if not args.workloads:
            parser.error("--capacity-wait requires --workloads")
        cpus = sorted(os.sched_getaffinity(0))
        if len(cpus) < 4:
            parser.error("--capacity-wait requires at least four available CPUs")
        os.sched_setaffinity(0, cpus[:4])
    if args.enrolled and not args.vm:
        parser.error("--enrolled requires --vm")
    if args.relay and not (args.libp2p and args.workloads):
        parser.error("--relay requires --libp2p --workloads")
    if args.libp2p and not args.enrolled:
        parser.error("--libp2p requires --enrolled")
    if args.python_agent and not (args.vm and args.broker and args.prepared):
        parser.error("--python-agent requires --vm --broker --prepared")
    if (
        args.brokered
        and not (args.vm and args.broker)
        or args.brokered
        and (args.workloads or args.lifecycle or args.python_agent)
    ):
        parser.error("--brokered requires --vm --broker and no workload options")
    if (
        args.agents
        and not (args.vm and args.broker)
        or args.agents
        and (args.workloads or args.lifecycle or args.python_agent or args.libp2p)
    ):
        parser.error("--agents requires --vm --broker and no workload options")
    if args.agents:
        args.agents = args.agents.resolve(strict=True)
    if args.lifecycle and not (args.vm and args.broker):
        parser.error("--lifecycle requires --vm --broker")
    if args.workloads and not (args.vm and args.broker):
        parser.error("--workloads requires --vm --broker")
    if args.recovery and not args.workloads:
        parser.error("--recovery requires --workloads")
    if args.preparation_loss and not (args.workloads and args.enrolled):
        parser.error(
            "--preparation-loss requires --workloads --enrolled and a fault-injection build"
        )
    if args.admission_busy and not args.workloads:
        parser.error(
            "--admission-busy requires --workloads and a fault-injection build"
        )
    if args.preparation_rejected and not (args.workloads and args.enrolled):
        parser.error(
            "--preparation-rejected requires --workloads --enrolled and a fault-injection build"
        )
    if args.preparation_cancel and not (args.workloads and args.enrolled):
        parser.error(
            "--preparation-cancel requires --workloads --enrolled and a fault-injection build"
        )
    if (
        sum(
            [
                args.admission_busy,
                args.preparation_loss,
                args.preparation_rejected is not None,
                args.preparation_cancel is not None,
                args.capacity_wait,
            ]
        )
        > 1
    ):
        parser.error("select one preparation fault")
    if args.workloads and (args.lifecycle or args.python_agent):
        parser.error("--workloads runs its own job/service lifecycle and application")
    if args.prepared:
        args.prepared = args.prepared.resolve(strict=True)
    if args.fixture:
        fixture.fixture(args.fixture)
    elif args.bridge:
        bridge()
    elif args.guest:
        guest()
    elif args.inside:
        inside(args.report_dir.resolve(), args)
    else:
        if args.report_dir is None:
            parser.error("--report-dir is required")
        if args.jailed and os.geteuid() != 0:
            parser.error("--jailed needs real root, as in the test VM")
        # Jailed supervisors are systemd units: they share the host's PID and
        # mount namespaces, so a jailed run keeps only the network private.
        private = [] if args.jailed else ["--user", "--map-root-user", "--mount"]
        separate_pids = not args.jailed and args.runtime != "docker"
        subprocess.run(
            [
                "unshare",
                *private,
                "--net",
                # A container's init lives in the host PID namespace, where
                # the supervisor must see it.
                *(["--pid"] if separate_pids else []),
                "--fork",
                *(["--mount-proc"] if separate_pids else []),
                "--kill-child=SIGKILL",
                sys.executable,
                __file__,
                "--inside",
                "--report-dir",
                str(args.report_dir.resolve()),
                *(["--vm"] if args.vm else []),
                *(["--broker"] if args.broker else []),
                "--runtime",
                args.runtime,
                "--isolation",
                args.isolation,
                "--gvisor-runtime",
                args.gvisor_runtime,
                *(["--jailed"] if args.jailed else []),
                *(["--brokered"] if args.brokered else []),
                *(["--agents", str(args.agents)] if args.agents else []),
                *(["--enrolled"] if args.enrolled else []),
                *(["--libp2p"] if args.libp2p else []),
                *(["--relay"] if args.relay else []),
                *(["--prepared", str(args.prepared)] if args.prepared else []),
                *(["--python-agent"] if args.python_agent else []),
                *(["--lifecycle"] if args.lifecycle else []),
                *(["--workloads"] if args.workloads else []),
                *(["--recovery"] if args.recovery else []),
                *(["--accounting-loss"] if args.accounting_loss else []),
                *(
                    ["--owner-failure", args.owner_failure]
                    if args.owner_failure
                    else []
                ),
                *(
                    ["--cleanup-outage", args.cleanup_outage]
                    if args.cleanup_outage
                    else []
                ),
                *(["--pressure"] if args.pressure else []),
                *(["--preparation-loss"] if args.preparation_loss else []),
                *(["--admission-busy"] if args.admission_busy else []),
                *(["--capacity-wait"] if args.capacity_wait else []),
                *(
                    ["--preparation-rejected", args.preparation_rejected]
                    if args.preparation_rejected
                    else []
                ),
                *(
                    ["--preparation-cancel", args.preparation_cancel]
                    if args.preparation_cancel
                    else []
                ),
            ],
            check=True,
            timeout=900 if args.workloads else 420,
        )


if __name__ == "__main__":
    main()
