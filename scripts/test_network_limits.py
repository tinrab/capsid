#!/usr/bin/env python3
"""Exercise real guest traffic limits and shared host admission in a private node."""

import argparse
import contextlib
import json
import os
import selectors
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

import scratch
from acceptance_network import Namespace, command, ready, stop
from cli_session import CliSession
from guest_images import digest
from network_limits import budget

REPO = Path(__file__).resolve().parent.parent


def serve(path):
    active = threading.Semaphore(1)

    def flood(sock, peer, request):
        try:
            if len(request) != 8:
                return
            paced, size, count = (
                request[1],
                int.from_bytes(request[2:4]),
                int.from_bytes(request[4:8]),
            )
            if paced > 1 or size > 1400 or count > 200000:
                return
            started = time.monotonic()
            for index in range(count):
                sock.sendto(b"D" * size, peer)
                if paced and index % 16 == 15:
                    time.sleep(0.001)
            with (path / "sent.jsonl").open("a") as log:
                log.write(
                    json.dumps(
                        {
                            "packets": count,
                            "bytes": count * size,
                            "seconds": time.monotonic() - started,
                        }
                    )
                    + "\n"
                )
        finally:
            active.release()

    with contextlib.ExitStack() as resources:
        poll = resources.enter_context(selectors.DefaultSelector())
        tcp = resources.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
        udp = resources.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        tcp.bind(("93.184.216.34", 18080))
        tcp.listen(2048)
        udp.bind(("93.184.216.34", 18081))
        for sock in (tcp, udp):
            sock.setblocking(False)
        poll.register(tcp, selectors.EVENT_READ, "tcp")
        poll.register(udp, selectors.EVENT_READ, "udp")
        held = set()
        received = {"packets": 0, "bytes": 0}
        last_statistics = 0
        print("READY", flush=True)
        while True:
            for key, _ in poll.select(0.05):
                sock = key.fileobj
                if key.data == "tcp":
                    conn, _ = sock.accept()
                    conn.setblocking(False)
                    if len(held) >= 2048:
                        conn.close()
                        continue
                    held.add(conn)
                    poll.register(conn, selectors.EVENT_READ, "connection")
                elif key.data == "udp":
                    data, peer = sock.recvfrom(2048)
                    if data.startswith(b"S"):
                        received["packets"] += 1
                        received["bytes"] += len(data)
                    if data.startswith(b"R") and active.acquire(blocking=False):
                        threading.Thread(
                            target=flood, args=(sock, peer, data), daemon=True
                        ).start()
                else:
                    try:
                        data = sock.recv(1024)
                    except ConnectionResetError:
                        data = b""
                    if data == b"P":
                        sock.send(b"OK")
                    if not data or data == b"P":
                        poll.unregister(sock)
                        held.remove(sock)
                        sock.close()
            if time.monotonic() - last_statistics > 0.05:
                temporary = path / "received.json.tmp"
                temporary.write_text(json.dumps(received))
                os.replace(temporary, path / "received.json")
                last_statistics = time.monotonic()


def lab(args):
    original = os.environ.get("CELL_LIMITS_PARENT_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("traffic tests require a disposable node namespace")
    assert {
        v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-el-", default_dir="/var/tmp"))
    meminfo = root / "meminfo"
    meminfo.write_text("MemTotal: 2097152 kB\nMemAvailable: 2097152 kB\n")
    command("mount", "--bind", meminfo, "/proc/meminfo")
    session = CliSession(
        args.cell, root, args.report_dir, True, args.assets, default_egress=None
    )
    limits = budget()
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_source_sha256": digest(REPO / "guest/netlimits.rs"),
        "limits": limits,
        "limits_sha256": digest(REPO / "network/limits.json"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "host_admission_mib": 2048,
    }
    world, service, clean = None, None, False
    clients = []
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks = report["checks"]
    try:
        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        world = Namespace()
        command(
            "ip", "link", "add", "world0", "type", "veth", "peer", "name", "internet0"
        )
        command("ip", "link", "set", "internet0", "netns", world.process.pid)
        command("ip", "addr", "add", "192.0.2.254/30", "dev", "world0")
        command("ip", "link", "set", "world0", "up")
        command("ip", "route", "add", "default", "via", "192.0.2.253")
        for argv in (
            ("link", "set", "lo", "up"),
            ("addr", "add", "192.0.2.253/30", "dev", "internet0"),
            ("link", "set", "internet0", "up"),
            ("route", "add", "default", "via", "192.0.2.254"),
            ("addr", "add", "93.184.216.34/32", "dev", "lo"),
        ):
            world.run("ip", *argv)
        with (args.report_dir / "service.log").open("wb") as log:
            service = world.start(
                sys.executable,
                Path(__file__),
                "--serve",
                args.report_dir,
                stdout=subprocess.PIPE,
                stderr=log,
            )
        ready(service)
        command(
            "conntrack",
            "-I",
            "--proto",
            "udp",
            "--orig-src",
            "198.18.0.77",
            "--orig-dst",
            "93.184.216.34",
            "--sport",
            "54321",
            "--dport",
            "18081",
            "--timeout",
            "300",
        )
        session.start()
        session.command("image", "import", args.layout, "--name", "network")

        def launch(name, egress, memory=256, expected=0):
            return session.execute(
                "run",
                "-d",
                "--name",
                name,
                "--egress",
                egress,
                "--memory-mib",
                str(memory),
                "--writable-mib",
                "64",
                "--entrypoint",
                "/bin/busybox",
                "network",
                "--",
                "sleep",
                "3600",
                expected=expected,
            )

        launch("limited", "public")
        instance = session.inspect("limited")
        directory = root / "attempts" / instance["attempt"]
        snapshot = json.loads((directory / "status.json").read_bytes())

        def counters():
            data = json.loads(
                command(
                    "nsenter",
                    f"--net=/proc/{snapshot['supervisor']['pid']}/ns/net",
                    "--",
                    "nft",
                    "-json",
                    "list",
                    "ruleset",
                )
            )
            return {
                row["counter"]["name"]: row["counter"]
                for row in data["nftables"]
                if "counter" in row
            }

        def probe(mode):
            return json.loads(
                session.command("exec", "limited", "--", "/app/netlimits", mode)
            )

        assert probe("probe")["ok"]
        checks.append("ordinary_guest_tcp_reaches_live_fixture")
        launch("isolated", "none", 128)
        rejected = launch("over-budget", "public", expected=1)
        assert "insufficient unreserved host memory" in rejected.stderr, rejected.stderr
        rejected_instance = session.inspect("over-budget")
        assert not (
            root / "attempts" / rejected_instance["attempt"] / "launch.intent"
        ).exists()
        report["admission_rejection"] = rejected.stderr
        checks.append(
            "public_network_overhead_changes_admission_without_charging_isolated_instances"
        )
        with (args.report_dir / "connections.log").open("wb") as log:
            holder = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "exec",
                    "limited",
                    "--",
                    "/bin/busybox",
                    "sh",
                    "-c",
                    f"ulimit -n 4096; exec /app/netlimits connections {limits['max_connections'] + 64}",
                ],
                stdout=log,
                stderr=log,
                env=session.environment,
            )
        clients.append(holder)
        session.wait(
            lambda: (
                session.command(
                    "exec",
                    "limited",
                    "--",
                    "/bin/busybox",
                    "sh",
                    "-c",
                    "test ! -f /tmp/net-open || echo ready",
                ).strip()
                == "ready"
            )
        )
        report["connections"] = json.loads(
            session.command(
                "exec", "limited", "--", "/bin/busybox", "cat", "/tmp/net-open"
            )
        )
        assert (
            limits["max_connections"] - 8
            <= report["connections"]["connected"]
            <= limits["max_connections"]
        ), report["connections"]
        assert counters()["connection_limit"]["packets"] > 0
        session.command("ps", "--json")
        checks.append(
            "connection_saturation_rejects_excess_flows_and_leaves_management_responsive"
        )
        session.command(
            "exec", "limited", "--", "/bin/busybox", "touch", "/tmp/net-release"
        )
        holder.wait(timeout=5)
        assert holder.returncode == 0
        assert probe("probe")["ok"]
        checks.append("closing_connections_restores_capacity")
        report["traffic"] = []

        def received():
            return json.loads((args.report_dir / "received.json").read_text())

        for mode, direction, kind in (
            ("send-packets", "guest", "packets"),
            ("send-bytes", "guest", "bytes"),
            ("receive-packets", "uplink", "packets"),
            ("receive-bytes", "uplink", "bytes"),
        ):
            before = counters()
            received_before = received()
            started = time.monotonic()
            outcome = probe(mode)
            after = counters()
            elapsed = time.monotonic() - started
            dropped = (
                after[f"{direction}_{kind}_limited"]["packets"]
                - before[f"{direction}_{kind}_limited"]["packets"]
            )
            accepted = (
                after[f"{direction}_admitted"][kind]
                - before[f"{direction}_admitted"][kind]
            )
            maximum = (
                limits["packets_per_second"] * elapsed + limits["packet_burst"]
                if kind == "packets"
                else limits["bytes_per_second"] * (elapsed + 1)
                + limits["byte_burst_extra"]
            )
            case = {
                "mode": mode,
                "outcome": outcome,
                "elapsed": elapsed,
                "dropped": dropped,
                "accepted": accepted,
                "maximum": maximum,
            }
            report["traffic"].append(case)
            assert dropped > 0, case
            assert accepted <= maximum + (1 if kind == "packets" else 65536), case
            assert probe("probe")["ok"]
            if direction == "guest":
                threshold = 2048 if kind == "packets" else 8 * 1024 * 1024
                session.wait(
                    lambda: received()[kind] - received_before[kind] >= threshold
                )
                case["observed_at_upstream"] = received()[kind] - received_before[kind]
            checks.append(mode + "_is_limited_and_recovers")

        def tracked():
            return {
                "node": int(
                    command("sysctl", "-n", "net.netfilter.nf_conntrack_count")
                ),
                "instance": int(
                    command(
                        "nsenter",
                        f"--net=/proc/{snapshot['supervisor']['pid']}/ns/net",
                        "--",
                        "sysctl",
                        "-n",
                        "net.netfilter.nf_conntrack_count",
                    )
                ),
            }

        before = counters()
        tracked_before = tracked()
        started = time.monotonic()
        churn = probe("churn")
        after = counters()
        elapsed = time.monotonic() - started
        admitted = (
            after["new_connections"]["packets"] - before["new_connections"]["packets"]
        )
        refused = (
            after["connection_rate_limit"]["packets"]
            - before["connection_rate_limit"]["packets"]
        )
        tracked_after = tracked()
        report["churn"] = {
            "outcome": churn,
            "elapsed": elapsed,
            "admitted": admitted,
            "refused": refused,
            "tracked_before": tracked_before,
            "tracked_after": tracked_after,
        }
        assert refused > 0, report["churn"]
        assert (
            admitted
            <= limits["new_connection_burst"]
            + limits["new_connections_per_second"] * elapsed
            + 1
        ), report["churn"]
        for boundary in tracked_after:
            assert tracked_after[boundary] - tracked_before[boundary] <= admitted + 4, (
                report["churn"]
            )
        checks.append(
            "new_flow_churn_is_rate_limited_without_retaining_refused_connections"
        )
        report["installed_counters"] = after
        flag = faults / "network_dns_stopped"
        flag.touch()
        with (args.report_dir / "queued-import.log").open("wb") as log:
            importer = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(args.other_layout),
                    "--name",
                    "queued",
                ],
                stdout=log,
                stderr=log,
                env=session.environment,
            )
        clients.append(importer)

        def queued():
            value = session.execute("image", "inspect", "queued", expected=0)
            return json.loads(value.stdout)["preparation"]["state"]["kind"] == "queued"

        # The alias becomes visible once the import's bounded transfer completes.
        def has_alias():
            return any(
                row["name"] == "queued"
                for row in json.loads(session.command("image", "ls", "--json"))
            )

        session.wait(has_alias)
        assert queued()
        session.command("stop", "limited")
        session.wait(lambda: flag.with_suffix(".reached").exists())
        session.command("ps", "--json")
        session.command("ps", "--json")
        assert queued(), "builder admission released a live supervisor's network budget"
        with sqlite3.connect(root / "worker.db") as journal:
            record = json.loads(
                journal.execute(
                    "SELECT record FROM attempts WHERE id=?", (instance["attempt"],)
                ).fetchone()[0]
            )
        assert record["cleanup"] == "pending", record
        report["held_reservation"] = record
        checks.append(
            "builder_and_application_admission_share_reservations_until_termination_proof"
        )
        flag.unlink()
        importer.wait(timeout=40)
        assert importer.returncode == 0
        session.command("rm", "limited")
        session.crash_daemon()
        session.start()
        launch("after-release", "public", 128)
        assert session.inspect("after-release")["observed"]["kind"] == "running"
        checks.append(
            "termination_releases_memory_for_builders_and_later_runs_across_restart"
        )
        for name in ("after-release", "isolated", "over-budget"):
            session.command("stop", name)
            session.command("rm", name)
        remaining = command("conntrack", "--dump")
        assert (
            len(remaining.strip().splitlines()) == 1 and "src=198.18.0.77" in remaining
        ), remaining
        report["remaining_unrelated_connection"] = remaining
        checks.append(
            "stop_collects_owned_nat_state_and_preserves_unrelated_tracking_entries"
        )
        assert not any(
            v["ifname"].startswith("ce")
            for v in json.loads(command("ip", "-json", "link", "show"))
        )
        checks.append("all_instances_release_owned_network_resources")
        clean = True
    finally:
        for flag in faults.iterdir():
            if not flag.name.endswith(".reached"):
                flag.unlink()
        if session.daemon is not None and session.daemon.poll() is None:
            for instance in json.loads(session.command("ps", "--json")):
                if instance["observed"]["kind"] != "removed":
                    session.command("stop", instance["id"])
        for client in clients:
            stop(client)
        session.stop_daemon()
        if service is not None:
            stop(service)
        if world is not None:
            world.close()
        report["result"] = "diagnostic_pass" if clean else "failed"
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm termination before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} network limit and admission checks")
    return 0


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--serve":
        serve(Path(sys.argv[2]))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/network")
    parser.add_argument(
        "--other-layout", type=Path, default=REPO / "fixtures/oci/hello"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.cell, args.assets, args.layout, args.other_layout, args.report_dir = (
        p.resolve()
        for p in (
            args.cell,
            args.assets,
            args.layout,
            args.other_layout,
            args.report_dir,
        )
    )
    if args.inside:
        return lab(args)

    def total():
        return next(
            line
            for line in Path("/proc/meminfo").read_text().splitlines()
            if line.startswith("MemTotal:")
        )

    before = total()
    mount_namespace = os.readlink("/proc/self/ns/mnt")
    result = subprocess.run(
        [
            "unshare",
            "--user",
            "--map-root-user",
            "--net",
            "--mount",
            sys.executable,
            str(Path(__file__).resolve()),
            "--inside",
            "--cell",
            str(args.cell),
            "--assets",
            str(args.assets),
            "--layout",
            str(args.layout),
            "--other-layout",
            str(args.other_layout),
            "--report-dir",
            str(args.report_dir),
        ],
        env=dict(os.environ, CELL_LIMITS_PARENT_NETNS=os.readlink("/proc/self/ns/net")),
    )
    assert total() == before and os.readlink("/proc/self/ns/mnt") == mount_namespace
    return result.returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
