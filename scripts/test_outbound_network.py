#!/usr/bin/env python3
"""Prove outbound-only worker topology and existing control through real network filters."""

import argparse
import json
import os
import shutil
import signal
import socket
import socketserver
import struct
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_network import command, ready, stop
from acceptance_process import identity, process, resources, terminate_owned
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from outbound_network import OutboundNetwork
from test_workspace_workflow import Budget

REPO = Path(__file__).resolve().parent.parent
PROBE = b"cell-outbound-return-traffic"


def serve(address, port):
    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            self.request.settimeout(3)
            data = self.request.recv(4096)
            self.request.sendall(data)

    with socketserver.ThreadingTCPServer((address, port), Handler) as server:
        print("READY", flush=True)
        server.serve_forever()


def probe(address, port):
    try:
        with socket.create_connection((address, port), timeout=1) as stream:
            stream.sendall(PROBE)
            stream.shutdown(socket.SHUT_WR)
            response = bytearray()
            while chunk := stream.recv(4096):
                response.extend(chunk)
            if response != PROBE:
                raise RuntimeError("probe response did not match request")
        return "connected"
    except TimeoutError:
        return "timeout"


def guest_request(root, attempt, action):
    """Inspect a fixture guest locally without relying on any cluster data path."""

    def exact(stream, size):
        data = bytearray()
        while len(data) < size:
            chunk = stream.recv(size - len(data))
            if not chunk:
                raise ConnectionError("guest closed a response frame")
            data.extend(chunk)
        return data

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(5)
        stream.connect(str(root / "attempts" / attempt / "vm/vsock.sock"))
        stream.sendall(b"CONNECT 1024\n")
        reply = bytearray()
        while not reply.endswith(b"\n"):
            reply.extend(exact(stream, 1))
            if len(reply) > 64:
                raise ConnectionError("invalid Firecracker acknowledgement")
        assert reply.startswith(b"OK "), reply
        request = json.dumps(
            {
                "version": 2,
                "attempt_id": attempt,
                "request_id": str(uuid.uuid4()),
                "action": action,
            }
        ).encode()
        stream.sendall(struct.pack("!I", len(request)) + request)
        length = struct.unpack("!I", exact(stream, 4))[0]
        assert 0 < length <= 65536, length
        response = json.loads(exact(stream, length))
        assert response["version"] == 2 and response["attempt_id"] == attempt
        return response["result"]


def cleanup_fixture(session, instances, processes, observers):
    """Finish owned work before its network disappears, including assertion failures."""
    errors = []
    if session and session.daemon and session.daemon.poll() is None:
        for name in instances:
            try:
                session.command("stop", name)
                session.command("rm", name)
            except Exception as error:
                errors.append(f"stopping {name}: {error}")
    for child in reversed(processes):
        try:
            stop(child)
        except Exception as error:
            errors.append(f"stopping fixture process {child.pid}: {error}")
        finally:
            for pipe in (child.stdout, child.stderr):
                if pipe:
                    pipe.close()
    if session:
        try:
            session.stop_daemon()
        except Exception as error:
            errors.append(f"stopping controller: {error}")
    identities = []
    for observer in observers:
        try:
            identities.extend(observer.stop())
        except Exception as error:
            errors.append(f"joining process observer: {error}")
    # A failing candidate must not leave its fixture VMs running. A pidfd pins
    # the process after a start-time check, so PID reuse cannot target another job.
    forced, live = terminate_owned(identities)
    if live:
        errors.append("owned processes survived fixture cleanup")
    return {"errors": errors, "forced_processes": forced, "processes": identities}


def lab(args):
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {
        "result": "failed",
        "checks": [],
        "driver_sha256": digest(Path(__file__)),
        "topology_sha256": digest(REPO / "scripts/outbound_network.py"),
        "scope": "two outbound-only worker namespaces on one Linux kernel",
    }
    if args.workspace_control:
        report["workspace_control_sha256"] = digest(
            REPO / "scripts/workspace_control_cases.py"
        )
    processes, observers, owners = [], [], []
    root = Path(scratch.mkdtemp(prefix="cell-oc-", default_dir="/var/tmp"))
    extra_identities = []
    budget = Budget(observers, root, args.report_dir, extra_identities=extra_identities)
    session = None
    network = None
    instances = []
    clean = False

    def checked(label):
        report["checks"].append(label)
        print("PASS:", label, flush=True)

    def run_probe(namespace, address, port, expected):
        argv = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--probe",
            address,
            str(port),
        ]
        actual = namespace.run(*argv).strip() if namespace else command(*argv).strip()
        assert actual == expected, (address, port, expected, actual)

    def echo(namespace, address, port):
        argv = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--serve",
            address,
            str(port),
        ]
        options = {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
        child = (
            namespace.start(*argv, **options)
            if namespace
            else subprocess.Popen(argv, **options)
        )
        processes.append(child)
        extra_identities.append(identity(child.pid))
        ready(child)
        return child

    try:
        network = OutboundNetwork(19443, 19444)
        extra_identities.extend(
            identity(worker.process.pid) for worker in network.workers
        )
        control = echo(None, network.controller, network.control_port)
        relay_echo = echo(None, network.relay, network.relay_port)
        worker_echoes = []
        for index, worker in enumerate(network.workers):
            worker_echoes.append(echo(worker, "0.0.0.0", 19445))
            run_probe(worker, "127.0.0.1", 19445, "connected")
            run_probe(worker, network.controller, network.control_port, "connected")
            run_probe(worker, network.relay, network.relay_port, "connected")
            run_probe(None, network.worker_address(index), 19445, "timeout")
            run_probe(worker, network.worker_address(1 - index), 19445, "timeout")
            run_probe(worker, network.relay, network.control_port, "timeout")
        checked("outbound_controller_and_relay_connections_receive_application_bytes")
        checked("listening_worker_ports_are_unreachable_from_relay_and_other_worker")
        checked("only_explicit_controller_and_relay_endpoints_are_reachable")

        # Prove the router also blocks a worker that removes its own output filter.
        first = network.workers[0]
        first.run("nft", "delete", "table", "inet", "cell_outbound")
        try:
            run_probe(first, network.worker_address(1), 19445, "timeout")
        finally:
            first.run("nft", "-f", "-", input=network.worker_policy())
        counters = network.evidence()["router_rules"]["nftables"]
        assert any(
            entry.get("counter", {}).get("name") == "direct_denied"
            and entry["counter"]["packets"] > 0
            for entry in counters
        ), counters
        checked("router_denies_direct_worker_traffic_even_without_source_filter")

        stop(control)
        for child in worker_echoes:
            stop(child)
        if not args.topology_only:
            state = root / "controller"
            state.mkdir(mode=0o700)
            session = CliSession(
                args.cell,
                state,
                args.report_dir,
                True,
                guest_assets=args.prepared.parent / "workspace-builder.json"
                if args.workspace_workflow
                else None,
            )
            if args.workspace_workflow:
                report["guest_assets_sha256"] = digest(session.guest_assets)
                report["job_layout_sha256"] = digest(
                    args.prepared.parent / "application.oci.tar"
                )
            owners.append(session)
            observers.append(NodeObserver(session))
            report["cell_sha256"] = digest(session.cell)
            session.start()
            session.initialize_cluster(f"{network.controller}:{network.control_port}")
            relay_target = None
            if args.relay:
                stop(relay_echo)
                grant = root / "proxy-grant.json"
                proxy_root = root / "proxy"
                session.command(
                    "cluster", "token", "--role", "proxy", "--output", grant
                )
                joined = json.loads(
                    command(
                        session.cell,
                        "proxy",
                        "join",
                        "--state-dir",
                        proxy_root,
                        "--enrollment-file",
                        grant,
                    )
                )
                relay_target = f"{joined['node']}@{network.relay}:{network.relay_port}"
                with (args.report_dir / "relay.log").open("wb") as log:
                    relay_process = subprocess.Popen(
                        [
                            str(session.cell),
                            "proxy",
                            "relay",
                            "--state-dir",
                            str(proxy_root),
                            "--listen",
                            f"{network.relay}:{network.relay_port}",
                            "--advertise",
                            f"{network.relay}:{network.relay_port}",
                        ],
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        env=session.environment,
                    )
                processes.append(relay_process)
                observers.append(
                    NodeObserver(SimpleNamespace(root=proxy_root, daemon=relay_process))
                )

                def relay_status():
                    assert relay_process.poll() is None, (
                        "relay exited; inspect relay.log"
                    )
                    return json.loads(
                        command(
                            session.cell,
                            "proxy",
                            "relay-status",
                            "--state-dir",
                            proxy_root,
                        )
                    )

                session.wait(
                    lambda: (
                        (proxy_root / "relay-status.json").exists()
                        and relay_status()["connected"]
                    ),
                    timeout=15,
                )
                report["relay"] = {
                    "node": joined["node"],
                    "endpoint": f"{network.relay}:{network.relay_port}",
                }
            worker_ids = []
            for index, namespace in enumerate(network.workers):
                worker_root = root / f"w{index}"
                grant = root / f"grant{index}.json"
                session.command("cluster", "token", "--output", grant)
                joined = json.loads(
                    namespace.run(
                        session.cell,
                        "node",
                        "join",
                        "--state-dir",
                        worker_root,
                        "--enrollment-file",
                        grant,
                    )
                )
                worker_ids.append(joined["node"])
                with (args.report_dir / f"worker{index}.log").open("wb") as log:
                    agent = namespace.start(
                        "taskset",
                        "-c",
                        str(min(os.sched_getaffinity(0))),
                        session.cell,
                        "worker",
                        "--state-dir",
                        worker_root,
                        "--diagnostic-unjailed",
                        *(["--relay", relay_target] if relay_target else []),
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        env=session.environment,
                    )
                processes.append(agent)
                owner = SimpleNamespace(root=worker_root, daemon=agent)
                owners.append(owner)
                observers.append(NodeObserver(owner))

            def online():
                nodes = json.loads(session.command("cluster", "nodes", "--json"))
                available = [
                    n
                    for n in nodes
                    if n["id"] in worker_ids
                    and n["availability"] == "online"
                    and (
                        not args.relay
                        or n["report"].get("ingress", {}).get("connected")
                    )
                ]
                return available if len(available) == 2 else None

            report["nodes"] = session.wait(online, timeout=30)
            checked("enrolled_workers_report_over_authenticated_outbound_control")
            if args.relay:
                session.wait(lambda: relay_status()["workers"] == 2, timeout=15)
                import outbound_registration

                outbound_registration.qualify(
                    root,
                    [owner.root for owner in owners[1:]],
                    proxy_root,
                    report["relay"]["node"],
                    network.relay,
                    network.relay_port,
                )
                checked(
                    "real_tls_registrations_reject_duplicate_wrong_role_forged_stale_and_wrong_relay_identities"
                )
                for namespace in network.workers:
                    assert namespace.run("ss", "-H", "-ltn").strip() == ""
                for owner in owners[1:]:
                    status = json.loads(
                        command(
                            session.cell, "node", "status", "--state-dir", owner.root
                        )
                    )
                    assert status["connectivity"]["kind"] == "outbound"
                    assert status["process_live"] and status["outbound"]["connected"]
                checked(
                    "enrolled_workers_register_outbound_sessions_without_tcp_listeners"
                )
            if not args.sessions_only:
                report["prepared_manifest_sha256"] = digest(args.prepared)
            for index, node in enumerate([] if args.sessions_only else worker_ids):
                name = f"outbound-{index}"
                # Track intent before admission: a timed-out launch can still own
                # a supervisor that must be stopped during fixture cleanup.
                instances.append(name)
                session.command(
                    "run",
                    "-d",
                    "--name",
                    name,
                    "--node",
                    node,
                    "--prepared",
                    args.prepared,
                    "--egress",
                    "none",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    32,
                    "--",
                    "/bin/busybox",
                    "sleep",
                    "3600",
                    timeout=300 if args.workspace_control else 60,
                )

                def running():
                    instance = session.inspect(name)
                    assert instance["observed"]["kind"] != "failed", instance
                    return (
                        instance if instance["observed"]["kind"] == "running" else None
                    )

                instance = session.wait(running, timeout=60)
                worker_root = owners[index + 1].root
                response = guest_request(
                    worker_root, instance["attempt"], {"kind": "status"}
                )
                assert (
                    response["kind"] == "state"
                    and response["state"]["kind"] == "running"
                ), response
                config = json.loads(
                    (
                        worker_root
                        / "attempts"
                        / instance["attempt"]
                        / "vm/config.json"
                    ).read_bytes()
                )
                assert not config.get("network-interfaces"), config
                if args.relay:
                    output = session.command(
                        "exec", name, "--", "/bin/busybox", "echo", name
                    )
                    assert output.strip() == name, output
                    samples = []
                    for _ in range(4):
                        started = time.monotonic()
                        before = resources(owners[index + 1].daemon.pid)
                        for _ in range(10):
                            session.command("logs", name)
                        samples.append(
                            {
                                "log_reads": 10,
                                "elapsed_seconds": time.monotonic() - started,
                                "worker_before": before,
                                "worker_after": resources(owners[index + 1].daemon.pid),
                                "relay": resources(relay_process.pid),
                            }
                        )
                    report.setdefault("stream_batches", {})[node] = samples
            if not args.sessions_only:
                checked("real_guests_boot_without_network_devices_on_both_workers")
            if args.relay and not args.sessions_only:
                session.wait(
                    lambda: (
                        relay_status()["bytes_from_clients"] > 0
                        and relay_status()["bytes_from_workers"] > 0
                    )
                )
                checked("real_exec_attachments_use_encrypted_outbound_worker_sessions")
                checked("repeated_client_disconnects_release_attachment_capacity")
            if args.relay:
                affected = owners[2].root
                before = json.loads((affected / "agent-status.json").read_bytes())
                attempt = (
                    None
                    if args.sessions_only
                    else session.inspect("outbound-1")["attempt"]
                )
                started = time.monotonic()
                with network.relay_partition(1):
                    session.wait(
                        lambda: (
                            not json.loads(
                                (affected / "outbound-status.json").read_bytes()
                            )["connected"]
                        ),
                        timeout=15,
                    )
                    after = json.loads((affected / "agent-status.json").read_bytes())
                    assert (
                        after["state"]["kind"] == "connected"
                        and after["agent"] == before["agent"]
                    )
                    assert after["state"]["sequence"] > before["state"]["sequence"]
                    report["relay_partition_detection_seconds"] = (
                        time.monotonic() - started
                    )
                    session.wait(
                        lambda: any(
                            node["id"] == worker_ids[1]
                            and not node["report"]["ingress"]["connected"]
                            for node in json.loads(
                                session.command("cluster", "nodes", "--json")
                            )
                        ),
                        timeout=10,
                    )
                    session.wait(lambda: relay_status()["workers"] == 1, timeout=10)
                    if not args.sessions_only:
                        assert (
                            session.command(
                                "exec",
                                "outbound-0",
                                "--",
                                "/bin/busybox",
                                "echo",
                                "unaffected",
                            ).strip()
                            == "unaffected"
                        )
                        state = guest_request(affected, attempt, {"kind": "status"})
                        assert state["state"]["kind"] == "running"
                session.wait(online, timeout=30)
                session.wait(
                    lambda: any(
                        row["node"] == report["relay"]["node"]
                        and row["online"]
                        and row["acknowledged_workers"] == 2
                        for row in json.loads(session.command("cluster", "relays"))
                    ),
                    timeout=15,
                )
                if not args.sessions_only:
                    assert session.inspect("outbound-1")["attempt"] == attempt
                    assert (
                        session.command(
                            "exec",
                            "outbound-1",
                            "--",
                            "/bin/busybox",
                            "echo",
                            "reconnected",
                        ).strip()
                        == "reconnected"
                    )
                checked(
                    "silent_relay_partition_is_detected_while_controller_and_local_execution_remain_healthy"
                )
            if args.fail_after_guests:
                raise RuntimeError("injected fixture failure after both guests booted")
            if args.interrupt_after_guests:
                inspected = [session.inspect(name) for name in instances]
                assert len(inspected) == 2 and all(
                    value["observed"]["kind"] == "running" for value in inspected
                )
                report["interruption"] = {
                    "signal": "SIGINT",
                    "instances": [
                        {
                            "id": value["id"],
                            "attempt": value["attempt"],
                            "observed": value["observed"],
                        }
                        for value in inspected
                    ],
                }
                os.kill(os.getpid(), signal.SIGINT)
                raise AssertionError("fixture driver ignored its injected SIGINT")
            for name in instances:
                session.command("stop", name)
                session.command("rm", name)
            instances.clear()
            if not args.sessions_only:
                checked("outbound_control_stops_and_removes_both_guest_attempts")
            if args.workspace_control:
                from workspace_control_cases import outbound_storage

                def restart_workspace_worker():
                    owner = owners[2]
                    path = owner.root / "agent-status.json"
                    previous_agent = json.loads(path.read_bytes())["agent"]
                    previous = owner.daemon
                    previous.kill()
                    previous.wait(timeout=10)
                    with (args.report_dir / "worker1-restart.log").open("wb") as log:
                        owner.daemon = subprocess.Popen(
                            previous.args,
                            stdout=log,
                            stderr=subprocess.STDOUT,
                            env=session.environment,
                        )
                    processes.append(owner.daemon)
                    session.wait(
                        lambda: (
                            (status := json.loads(path.read_bytes()))["agent"]
                            != previous_agent
                            and status["state"]["kind"] == "connected"
                        ),
                        timeout=30,
                    )
                    session.wait(online, timeout=30)

                def partition_workspace_writer(workspace, binding, client):
                    from workspace_partition_case import writer_control_partition

                    report["workspace_partition_sha256"] = digest(
                        REPO / "scripts/workspace_partition_case.py"
                    )
                    return writer_control_partition(
                        session,
                        network,
                        worker_ids[1],
                        owners[2].root,
                        owners[1].root,
                        args.prepared,
                        workspace,
                        binding,
                        client,
                        instances,
                        report,
                        checked,
                    )

                def run_workspace_jobs(storage):
                    from workspace_job_cases import outbound_jobs

                    report["workspace_jobs_sha256"] = digest(
                        REPO / "scripts/workspace_job_cases.py"
                    )
                    outbound_jobs(
                        session,
                        storage,
                        worker_ids[1],
                        args.prepared,
                        owners[2].root,
                        instances,
                        report,
                        checked,
                    )

                outbound_storage(
                    session,
                    worker_ids[0],
                    args.prepared,
                    owners[1].root,
                    instances,
                    checked,
                    worker_ids[1],
                    owners[2].root,
                    mounts=args.workspace_workflow,
                    restart_client_worker=restart_workspace_worker,
                    partition_writer=partition_workspace_writer,
                    run_jobs=run_workspace_jobs,
                )
            if args.relay:
                for owner in owners[1:]:
                    path = owner.root / "outbound-status.json"
                    saved = path.read_bytes()
                    stop(owner.daemon)
                    path.write_bytes(saved)
                    status = json.loads(
                        command(
                            session.cell, "node", "status", "--state-dir", owner.root
                        )
                    )
                    assert (
                        not status["process_live"]
                        and not status["outbound"]["connected"]
                    )
                checked(
                    "local_status_rejects_stale_connection_metadata_after_worker_exit"
                )
        report["topology"] = network.evidence()
        clean = True
    except BaseException:
        report["error"] = traceback.format_exc()
        raise
    finally:
        cleanup = {"errors": [], "forced_processes": [], "processes": []}
        try:
            cleanup = cleanup_fixture(session, instances, processes, observers)
            if not cleanup["errors"] and not cleanup["forced_processes"]:
                checked("owned_processes_end_before_namespace_teardown")
        except Exception as error:
            cleanup["errors"].append(f"fixture teardown: {error}")
        finally:
            try:
                if network:
                    network.close()
                assert OutboundNetwork.links() == {"lo"}
                checked("namespace_teardown_removes_owned_worker_links")
            except Exception as error:
                cleanup["errors"].append(f"network teardown: {error}")
            finally:
                report["resources"] = budget.close()
        report["cleanup"] = cleanup
        cleanup["fixture_processes"] = extra_identities
        if any(process(value) for value in extra_identities):
            cleanup["errors"].append(
                "fixture server or namespace owner survived teardown"
            )
        report["resource_scope"] = (
            "driver, controller, worker, relay, supervisor, VMM, echo and namespace-owner processes; configured VMM memory observed separately"
        )
        success = (
            clean
            and not cleanup["errors"]
            and not cleanup["forced_processes"]
            and not report["resources"]["errors"]
        )
        report["result"] = "pass" if success else "failed"
        report["state_root"] = None if success else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if success:
            shutil.rmtree(root)
        elif clean:
            raise RuntimeError(f"fixture cleanup failed: {cleanup}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", nargs=2, metavar=("ADDRESS", "PORT"))
    parser.add_argument("--probe", nargs=2, metavar=("ADDRESS", "PORT"))
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared",
        type=Path,
        default=REPO / ".artifacts/outbound/hello/prepared.json",
    )
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--topology-only", action="store_true")
    parser.add_argument(
        "--workspace-workflow",
        action="store_true",
        help="also qualify CLI mounts and data routes with the workspace runtime",
    )
    parser.add_argument(
        "--workspace-control",
        action="store_true",
        help="also qualify storage service RPCs using the supplied workspace fixture",
    )
    parser.add_argument(
        "--sessions-only",
        action="store_true",
        help="verify enrolled relay sessions without starting guests",
    )
    parser.add_argument(
        "--relay",
        action="store_true",
        help="exercise production relay registration and guest exec",
    )
    parser.add_argument(
        "--fail-after-guests", action="store_true", help=argparse.SUPPRESS
    )
    parser.add_argument(
        "--interrupt-after-guests", action="store_true", help=argparse.SUPPRESS
    )
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.workspace_workflow:
        args.workspace_control = True
        for filename in ("workspace-builder.json", "application.oci.tar"):
            if not (args.prepared.parent / filename).is_file():
                parser.error(
                    f"--workspace-workflow requires {filename} beside the prepared manifest"
                )
    if args.serve:
        serve(args.serve[0], int(args.serve[1]))
        return 0
    if args.probe:
        print(probe(args.probe[0], int(args.probe[1])))
        return 0
    if not args.report_dir:
        parser.error("--report-dir is required")
    if args.sessions_only and (not args.relay or args.topology_only):
        parser.error("--sessions-only requires --relay and a real worker session")
    if args.workspace_control and (
        not args.relay or args.sessions_only or args.topology_only
    ):
        parser.error("--workspace-control requires --relay with real guests")
    if args.interrupt_after_guests and (
        args.sessions_only or args.topology_only or args.fail_after_guests
    ):
        parser.error(
            "--interrupt-after-guests requires real guests and no other injected failure"
        )
    args.report_dir = args.report_dir.resolve()
    if args.inside:
        lab(args)
        return 0
    original = os.readlink("/proc/self/ns/net")
    result = subprocess.run(
        [
            "unshare",
            "--user",
            "--map-root-user",
            "--net",
            sys.executable,
            str(Path(__file__).resolve()),
            "--inside",
            "--cell",
            str(args.cell.resolve()),
            "--prepared",
            str(args.prepared.resolve()),
            "--report-dir",
            str(args.report_dir),
            *(["--topology-only"] if args.topology_only else []),
            *(["--relay"] if args.relay else []),
            *(["--sessions-only"] if args.sessions_only else []),
            *(["--fail-after-guests"] if args.fail_after_guests else []),
            *(["--interrupt-after-guests"] if args.interrupt_after_guests else []),
            *(["--workspace-control"] if args.workspace_control else []),
            *(["--workspace-workflow"] if args.workspace_workflow else []),
        ],
        env=dict(os.environ, CELL_OUTBOUND_HOST_NETNS=original),
        check=False,
    )
    assert os.readlink("/proc/self/ns/net") == original
    return result.returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
