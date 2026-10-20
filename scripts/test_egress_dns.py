#!/usr/bin/env python3
"""Exercise guest DNS fallback, saturation, recovery, and process ownership."""

import argparse
import contextlib
import json
import os
import selectors
import shutil
import socket
import struct
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from acceptance_network import Namespace, command, ready, stop
from cli_session import CliSession
from guest_images import digest
from test_egress_faults import alive, kill

REPO = Path(__file__).resolve().parent.parent


def serve(path):
    """A bounded upstream which truncates UDP and can hold a query batch."""
    log, release = path / "dns.jsonl", path / "release"
    with contextlib.ExitStack() as resources:
        poll = resources.enter_context(selectors.DefaultSelector())
        udp = resources.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        tcp = resources.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
        udp.bind(("93.184.216.53", 53))
        tcp.bind(("93.184.216.53", 53))
        tcp.listen(64)
        for sock in (udp, tcp):
            sock.setblocking(False)
        poll.register(udp, selectors.EVENT_READ, "udp")
        poll.register(tcp, selectors.EVENT_READ, "tcp")
        connections, pending = {}, {}

        def answer(data, protocol):
            if len(data) < 17 or data[4:6] != b"\0\1":
                return None
            cursor, labels = 12, []
            while cursor < len(data) and data[cursor]:
                size = data[cursor]
                if size > 63 or cursor + size + 1 >= len(data):
                    return None
                labels.append(data[cursor + 1 : cursor + size + 1])
                cursor += size + 1
            if cursor + 5 > len(data):
                return None
            name = b".".join(labels).decode("ascii").lower()
            truncated = protocol == "udp" and name.startswith("fallback.")
            count = 80 if name.startswith("fallback.") else 1
            if data[cursor + 1 : cursor + 5] != b"\0\1\0\1":
                count = 0
            if truncated:
                count = 0
            header = data[:2] + struct.pack(
                "!5H", 0x8380 if truncated else 0x8180, 1, count, 0, 0
            )
            record = (
                b"\xc0\x0c"
                + struct.pack("!HHIH", 1, 1, 60, 4)
                + socket.inet_aton("93.184.216.34")
            )
            with log.open("a") as target:
                target.write(
                    json.dumps(
                        {"name": name, "protocol": protocol, "truncated": truncated}
                    )
                    + "\n"
                )
            return name, header + data[12 : cursor + 5] + record * count

        def close(sock):
            poll.unregister(sock)
            connections.pop(sock)
            sock.close()

        print("READY", flush=True)
        while True:
            for key, _ in poll.select(0.05):
                sock = key.fileobj
                if key.data == "udp":
                    data, peer = sock.recvfrom(4096)
                    result = answer(data, "udp")
                    if result:
                        name, reply = result
                        if name.startswith("pressure-") and not release.exists():
                            if len(pending) < 64:
                                pending[(name, peer)] = reply
                        else:
                            udp.sendto(reply, peer)
                elif key.data == "tcp":
                    conn, _ = sock.accept()
                    conn.setblocking(False)
                    if len(connections) >= 64:
                        conn.close()
                        continue
                    connections[conn] = (bytearray(), time.monotonic())
                    poll.register(conn, selectors.EVENT_READ, "connection")
                else:
                    try:
                        data = sock.recv(4096)
                    except ConnectionResetError:
                        data = b""
                    if not data:
                        close(sock)
                        continue
                    buffer, _ = connections[sock]
                    buffer.extend(data)
                    if len(buffer) >= 2:
                        length = int.from_bytes(buffer[:2])
                        if length > 4096:
                            close(sock)
                            continue
                        if len(buffer) >= length + 2:
                            result = answer(buffer[2 : length + 2], "tcp")
                            if result:
                                reply = result[1]
                                sock.setblocking(True)
                                sock.settimeout(1)
                                sock.sendall(struct.pack("!H", len(reply)) + reply)
                            close(sock)
            if release.exists():
                for (_, peer), reply in pending.items():
                    udp.sendto(reply, peer)
                pending.clear()
            for sock, (_, started) in list(connections.items()):
                if time.monotonic() - started > 15:
                    close(sock)


def process_tree(identity):
    found = {identity["pid"]: identity}
    rows = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            if fields[0] in ("Z", "X"):
                continue
            rows[int(entry.name)] = (int(fields[1]), int(fields[19]))
        except (FileNotFoundError, ProcessLookupError):
            continue
    for _ in range(3):
        for pid, (parent, ticks) in rows.items():
            if parent in found:
                found[pid] = {"pid": pid, "start_ticks": ticks}
    result = []
    for record in found.values():
        entry = Path("/proc") / str(record["pid"])
        try:
            status = dict(
                line.split(":", 1)
                for line in (entry / "status").read_text().splitlines()
            )
            result.append(
                dict(
                    record,
                    command=(entry / "cmdline")
                    .read_bytes()
                    .replace(b"\0", b" ")
                    .decode(),
                    descriptors=len(list((entry / "fd").iterdir())),
                    rss_kib=int(status["VmRSS"].split()[0]),
                    limits=(entry / "limits").read_text(),
                    pid_namespace=os.readlink(entry / "ns/pid"),
                )
            )
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


def lab(args):
    original = os.environ.get("CELL_EGRESS_HOST_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("DNS tests require a disposable node namespace")
    assert {
        row["ifname"] for row in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-ed-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        True,
        args.assets,
        daemon_args=("--dns-upstream", "93.184.216.53"),
        default_egress=None,
    )
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_source_sha256": digest(REPO / "guest/dnsprobe.rs"),
        "layout_index_sha256": digest(args.layout / "index.json"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "real_internet_tested": False,
    }
    world, upstream, clean = None, None, False
    holders = []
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
            ("addr", "add", "93.184.216.53/32", "dev", "lo"),
        ):
            world.run("ip", *argv)
        with (args.report_dir / "upstream.log").open("wb") as log:
            upstream = world.start(
                sys.executable,
                Path(__file__),
                "--serve",
                args.report_dir,
                stdout=subprocess.PIPE,
                stderr=log,
            )
        ready(upstream)
        session.start()
        session.command("image", "import", args.layout, "--name", "dns")
        session.command(
            "run",
            "-d",
            "--name",
            "dns",
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            "--entrypoint",
            "/bin/busybox",
            "dns",
            "--",
            "sleep",
            "3600",
        )
        instance = session.inspect("dns")
        directory = root / "attempts" / instance["attempt"]
        lease = json.loads((directory / "network.json").read_bytes())
        report["lease"] = lease

        def hold_clients(name, label, lease):
            with (args.report_dir / f"holding-{label}.log").open("wb") as log:
                client = subprocess.Popen(
                    [
                        str(session.cell),
                        "--socket",
                        str(session.socket_path),
                        "exec",
                        name,
                        "--",
                        "/app/dnsprobe",
                        "hold",
                    ],
                    stdout=log,
                    stderr=log,
                    env=session.environment,
                )
            holders.append(client)
            session.wait(
                lambda: (
                    session.command(
                        "exec",
                        name,
                        "--",
                        "/bin/busybox",
                        "sh",
                        "-c",
                        "test ! -f /tmp/dns-held || echo ready",
                    ).strip()
                    == "ready"
                )
            )
            connected = int(
                session.command(
                    "exec", name, "--", "/bin/busybox", "cat", "/tmp/dns-held"
                )
            )
            assert connected > 8, connected
            report.setdefault("held_tcp_connections", {})[label] = connected

            def saturated():
                rows = process_tree(lease["dns"])
                return rows if len(rows) >= 10 else None

            rows = session.wait(saturated)
            assert len(rows) == 10
            return client, rows

        def probe(*argv):
            return json.loads(
                session.command("exec", "dns", "--", "/app/dnsprobe", *argv)
            )

        def queries():
            return [
                json.loads(line)
                for line in (args.report_dir / "dns.jsonl").read_text().splitlines()
            ]

        report["fallback"] = probe("lookup", "fallback.cell.test")
        events = [row for row in queries() if row["name"] == "fallback.cell.test"]
        assert any(row["protocol"] == "udp" and row["truncated"] for row in events), (
            events
        )
        assert any(row["protocol"] == "tcp" for row in events), events
        checks.append(
            "guest_receives_complete_answer_after_upstream_udp_truncation_and_tcp_retry"
        )
        probe("lookup", "cached.cell.test")
        probe("lookup", "cached.cell.test")
        assert len([row for row in queries() if row["name"] == "cached.cell.test"]) == 1
        checks.append("repeated_guest_query_uses_resolver_cache")
        report["pressure"] = probe("pressure")
        assert report["pressure"] == {"sent": 64, "replies": 48, "rejected": 48}, (
            report["pressure"]
        )
        events = [row for row in queries() if row["name"].startswith("pressure-")]
        report["forwarded_pressure_names"] = sorted({row["name"] for row in events})
        assert len(report["forwarded_pressure_names"]) == 16, events
        report["udp_processes"] = process_tree(lease["dns"])
        checks.append(
            "64_distinct_guest_queries_admit_only_16_outstanding_upstream_names"
        )
        (args.report_dir / "release").touch()
        recovery_failures = []
        started = time.monotonic()

        def recovered():
            try:
                return probe("lookup", "recovered.cell.test")
            except AssertionError as error:
                recovery_failures.append(str(error))
                return False

        report["after_udp_pressure"] = session.wait(recovered, timeout=2)
        report["udp_pressure_recovery_seconds"] = time.monotonic() - started
        report["udp_pressure_recovery_retries"] = len(recovery_failures)
        checks.append("resolver_recovers_after_outstanding_query_batch_is_released")
        holder, report["tcp_processes"] = hold_clients("dns", "pressure", lease)
        child_namespaces = {
            row["pid_namespace"]
            for row in report["tcp_processes"]
            if row["pid"] != lease["dns"]["pid"]
        }
        assert (
            len(child_namespaces) == 1
            and os.readlink("/proc/self/ns/pid") not in child_namespaces
        )
        for row in report["tcp_processes"]:
            assert row["descriptors"] <= 128
            for line in row["limits"].splitlines():
                if line.startswith("Max open files"):
                    assert line.split()[3:5] == ["128", "128"]
                if line.startswith("Max address space"):
                    assert line.split()[3:5] == ["67108864", "67108864"]
                if line.startswith("Max core file size"):
                    assert line.split()[4:6] == ["0", "0"]
        checks.append(
            "resolver_limits_tcp_workers_descriptors_address_space_and_core_files"
        )
        started = time.monotonic()
        report["during_tcp_pressure"] = [
            probe("lookup", f"while-held-{index}.cell.test") for index in range(16)
        ]
        report["dns_under_tcp_pressure_seconds"] = time.monotonic() - started
        assert report["dns_under_tcp_pressure_seconds"] < 5
        assert session.health()
        session.command("ps", "--json")
        checks.append("stalled_tcp_clients_leave_udp_dns_and_management_responsive")
        session.command(
            "exec", "dns", "--", "/bin/busybox", "touch", "/tmp/dns-release"
        )
        holder.wait(timeout=5)
        assert holder.returncode == 0
        report["after_tcp_pressure"] = probe("lookup", "fallback.recovered.cell.test")
        checks.append("dns_recovers_after_tcp_clients_disconnect")
        session.command(
            "exec",
            "dns",
            "--",
            "/bin/busybox",
            "rm",
            "/tmp/dns-held",
            "/tmp/dns-release",
        )
        holder, descendants = hold_clients("dns", "stop", lease)
        started = time.monotonic()
        session.command("stop", "dns")
        report["stop_under_tcp_pressure_seconds"] = time.monotonic() - started
        assert report["stop_under_tcp_pressure_seconds"] < 5
        session.command("rm", "dns")
        assert all(not alive(row) for row in descendants)
        holder.wait(timeout=5)
        checks.append("stop_under_tcp_saturation_terminates_every_resolver_process")
        report["loss_cases"] = []
        for loss in ("supervisor", "resolver"):
            session.command(
                "run",
                "-d",
                "--name",
                loss,
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
                "--entrypoint",
                "/bin/busybox",
                "dns",
                "--",
                "sleep",
                "3600",
            )
            instance = session.inspect(loss)
            directory = root / "attempts" / instance["attempt"]
            snapshot = json.loads((directory / "status.json").read_bytes())
            lease = json.loads((directory / "network.json").read_bytes())
            holder, descendants = hold_clients(loss, loss, lease)
            case = {
                "loss": loss,
                "snapshot": snapshot,
                "lease": lease,
                "processes": descendants,
            }
            report["loss_cases"].append(case)
            kill(snapshot["supervisor"] if loss == "supervisor" else lease["dns"])
            session.wait(lambda: all(not alive(row) for row in descendants), timeout=3)
            session.wait(lambda: session.inspect(loss)["observed"]["kind"] == "unknown")
            if loss == "supervisor":
                assert alive(snapshot["vmm"]["process"])
            else:
                session.wait(lambda: not alive(snapshot["vmm"]["process"]))
            assert session.inspect(loss)["attempt"] == instance["attempt"]
            session.command("stop", loss)
            session.command("rm", loss)
            holder.wait(timeout=5)
            checks.append(loss + "_loss_kills_all_tcp_workers_without_replaying_the_vm")
        assert not any(
            row["ifname"].startswith("ce")
            for row in json.loads(command("ip", "-json", "link", "show"))
        )
        assert not any(
            row.get("table", {}).get("name", "").startswith("cell_")
            for row in json.loads(command("nft", "-json", "list", "tables"))["nftables"]
        )
        checks.append("all_resolver_instances_release_owned_node_network_resources")
        clean = True
    finally:
        if session.daemon is not None and session.daemon.poll() is None:
            for instance in json.loads(session.command("ps", "--json")):
                if instance["observed"]["kind"] != "removed":
                    session.command("stop", instance["id"])
        for holder in holders:
            stop(holder)
        session.stop_daemon()
        if upstream is not None:
            stop(upstream)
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
                f"state retained at {root}; confirm process termination before removal",
                file=sys.stderr,
            )
    print(f"PASS: {len(checks)} guest DNS pressure and fallback checks")
    return 0


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--serve":
        serve(Path(sys.argv[2]))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/dns")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.cell, args.assets, args.layout, args.report_dir = (
        p.resolve() for p in (args.cell, args.assets, args.layout, args.report_dir)
    )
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
                "--report-dir",
                str(args.report_dir),
            ],
            env=dict(
                os.environ, CELL_EGRESS_HOST_NETNS=os.readlink("/proc/self/ns/net")
            ),
        ).returncode
    return lab(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
