#!/usr/bin/env python3
"""Compare authenticated relay transports with all direct worker paths blocked."""

import argparse
import concurrent.futures
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from acceptance_network import ready, stop
from acceptance_process import identity, process
from guest_images import digest
from outbound_network import OutboundNetwork

REPO = Path(__file__).resolve().parent.parent


def resources(child):
    root = Path(f"/proc/{child.pid}")
    fields = (root / "stat").read_text().rsplit(")", 1)[1].split()
    status = dict(
        line.split(":", 1) for line in (root / "status").read_text().splitlines()
    )
    return {
        "cpu_seconds": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
        "rss_kib": int(status["VmRSS"].split()[0]),
        "peak_rss_kib": int(status["VmHWM"].split()[0]),
        "threads": int(status["Threads"]),
        "descriptors": len(list((root / "fd").iterdir())),
    }


def exchange(path, payload):
    started = time.monotonic()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(15)
        stream.connect(str(path))
        # Send and read concurrently so a bounded transport need not buffer the
        # entire payload to handle the sender's write-half closure correctly.
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as sender:

            def send():
                stream.sendall(payload)
                stream.shutdown(socket.SHUT_WR)

            sent = sender.submit(send)
            response = bytearray()
            while chunk := stream.recv(65536):
                response.extend(chunk)
                if len(response) > len(payload):
                    raise AssertionError("transport duplicated application bytes")
            sent.result(timeout=15)
    assert response == payload, (len(payload), len(response))
    return (time.monotonic() - started) * 1000


def lab(args):
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-ot-", default_dir="/var/tmp"))
    binary = root / "cell-outbound-probe"
    shutil.copyfile(args.probe_binary, binary)
    binary.chmod(0o700)
    children, identities = [], []
    report = {
        "result": "failed",
        "transport": args.transport,
        "checks": [],
        "probe_sha256": digest(binary),
        "driver_sha256": digest(Path(__file__)),
        "topology_sha256": digest(REPO / "scripts/outbound_network.py"),
        "kernel": os.uname().release,
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "scope": "two statefully filtered worker namespaces; no inbound worker listeners",
    }
    network = None
    complete = False

    def checked(name):
        report["checks"].append(name)
        print("PASS:", args.transport, name, flush=True)

    def start(name, argv, namespace=None):
        with (args.report_dir / f"{name}-{len(children)}.log").open("wb") as log:
            options = {"stdout": subprocess.PIPE, "stderr": log}
            child = (
                namespace.start(*argv, **options)
                if namespace
                else subprocess.Popen(list(map(str, argv)), **options)
            )
        children.append(child)
        identities.append(identity(child.pid))
        ready(child)
        return child

    def wait_exchange(path):
        deadline = time.monotonic() + 30
        last = None
        while time.monotonic() < deadline:
            try:
                return exchange(path, b"fresh-connection-after-restart")
            except (OSError, AssertionError) as error:
                last = error
                time.sleep(0.1)
        raise TimeoutError(f"transport did not recover: {last}")

    try:
        credentials = root / "identities"
        peers = json.loads(
            subprocess.check_output(
                [str(binary), "init", str(credentials)],
                text=True,
                timeout=15,
            )
        )
        report["peers"] = [
            {key: peer[key] for key in ("node", "role", "peer_id")} for peer in peers
        ]
        network = OutboundNetwork(19443, 19444)
        relay_address = (
            f"/ip4/{network.relay}/tcp/{network.relay_port}/p2p/{peers[0]['peer_id']}"
            if args.transport == "p2p"
            else f"{network.relay}:{network.relay_port}"
        )

        def relay():
            return start(
                "relay",
                [
                    binary,
                    f"{args.transport}-relay",
                    credentials / "relay.json",
                    f"/ip4/{network.relay}/tcp/{network.relay_port}"
                    if args.transport == "p2p"
                    else relay_address,
                ],
            )

        def worker(index):
            path = root / f"worker{index}.sock"
            path.unlink(missing_ok=True)
            return start(
                f"worker{index}",
                [
                    binary,
                    f"{args.transport}-worker",
                    credentials / f"worker{index}.json",
                    relay_address,
                    path,
                ],
                network.workers[index],
            )

        relay_process = relay()
        workers = [worker(index) for index in range(2)]
        paths = [root / f"worker{index}.sock" for index in range(2)]
        for path in paths:
            exchange(path, b"authenticated-end-to-end-echo")
        checked("both_workers_exchange_bytes_through_outbound_relay_reservations")
        for namespace in network.workers:
            assert namespace.run("ss", "-H", "-ltn").strip() == ""
        checked("neither_worker_exposes_a_tcp_listener")

        original = [resources(child) for child in [relay_process, *workers]]

        timings = [exchange(paths[0], b"latency") for _ in range(20)]
        report["small_stream_latency_ms"] = {
            "first": timings[0],
            "median": sorted(timings)[len(timings) // 2],
            "p95": sorted(timings)[18],
            "samples": len(timings),
        }
        payload = bytes(range(256)) * 16384
        duration = exchange(paths[0], payload)
        report["echo_mib_per_second"] = len(payload) / (1024 * 1024) / (duration / 1000)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            jobs = [
                pool.submit(exchange, paths[index % 2], bytes([index]) * 65536)
                for index in range(8)
            ]
            for job in jobs:
                job.result(timeout=30)
        checked("concurrent_bidirectional_streams_preserve_bytes_and_half_close")

        for _ in range(20):
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as cancelled:
                cancelled.settimeout(5)
                cancelled.connect(str(paths[0]))
                cancelled.sendall(b"cancelled")
        exchange(paths[0], b"capacity-after-cancellation")
        checked("cancelled_streams_do_not_exhaust_following_connections")

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as sender:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as slow:
                slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                slow.settimeout(5)
                slow.connect(str(paths[0]))
                slow.sendall(b"s")
                assert slow.recv(1) == b"s"
                sending = sender.submit(slow.sendall, b"b" * (32 * 1024 * 1024))
                try:
                    sending.result(timeout=0.25)
                    raise AssertionError("slow reader did not apply backpressure")
                except concurrent.futures.TimeoutError:
                    exchange(paths[0], b"another-stream-remains-responsive")
            try:
                sending.result(timeout=5)
            except OSError:
                pass
        checked("slow_reader_applies_backpressure_without_stalling_another_stream")

        saturated = []
        try:
            for _ in range(32):
                stream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                saturated.append(stream)
                stream.settimeout(5)
                stream.connect(str(paths[0]))
                stream.sendall(b"hold")
                assert stream.recv(4) == b"hold"
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as excess:
                excess.settimeout(0.25)
                excess.connect(str(paths[0]))
                excess.sendall(b"excess")
                try:
                    excess.recv(1)
                    raise AssertionError("stream limit admitted an excess stream")
                except TimeoutError:
                    pass
        finally:
            for stream in saturated:
                stream.close()
        wait_exchange(paths[0])
        checked("stream_capacity_is_bounded_and_recovers_after_saturation")
        final = [resources(child) for child in [relay_process, *workers]]
        report["resources"] = {
            role: {
                "before": before,
                "after": after,
                "cpu_seconds": after["cpu_seconds"] - before["cpu_seconds"],
            }
            for role, before, after in zip(
                ("relay", "worker0", "worker1"), original, final, strict=True
            )
        }

        stop(relay_process)
        relay_process = relay()
        for path in paths:
            wait_exchange(path)
        checked("relay_restart_allows_fresh_connections_without_restarting_workers")

        stop(workers[1])
        workers[1] = worker(1)
        wait_exchange(paths[0])
        wait_exchange(paths[1])
        checked("worker_reconnect_restores_both_stream_directions")
        report["topology"] = network.evidence()
        complete = True
    finally:
        for child in reversed(children):
            stop(child)
            if child.stdout:
                child.stdout.close()
        report["processes"] = identities
        assert not any(map(process, identities)), identities
        if network:
            network.close()
        assert OutboundNetwork.links() == {"lo"}
        checked("all_processes_and_worker_links_are_reclaimed")
        report["result"] = "pass" if complete else "failed"
        report["state_root"] = None if complete else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if complete:
            shutil.rmtree(root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--probe-binary",
        type=Path,
        required=True,
    )
    parser.add_argument("--transport", choices=["p2p", "tls"], required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    args.probe_binary = args.probe_binary.resolve(strict=True)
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
            "--probe-binary",
            str(args.probe_binary),
            "--report-dir",
            str(args.report_dir),
            "--transport",
            args.transport,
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
