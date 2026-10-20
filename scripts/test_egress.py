#!/usr/bin/env python3
"""Exercise real CLI egress, publications, DNS, and recovery in a disposable network."""

import argparse
import base64
import contextlib
import http.client
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import available, fetch, unused_port
from acceptance_network import Namespace, command, ready, serve_dns, serve_http, stop
from cli_session import CliSession
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def lab(args):
    original = os.environ.get("CELL_EGRESS_HOST_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError(
            "egress acceptance requires its disposable network namespace"
        )
    assert {
        v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-er-", default_dir="/var/tmp"))
    session = CliSession(
        args.older or args.cell,
        root,
        args.report_dir,
        True,
        args.assets,
        daemon_args=(
            "--dns-upstream",
            "93.184.216.53",
            "--egress-deny",
            "93.184.216.37",
        ),
        default_egress=None,
    )
    current = session.cell
    if args.older:
        current = root / "current-bin/cell"
        current.parent.mkdir(mode=0o700)
        shutil.copyfile(args.cell, current)
        current.chmod(0o700)
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(current),
        "older_cell_sha256": digest(session.cell) if args.older else None,
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "real_internet_tested": False,
    }
    checks, processes = report["checks"], []
    world, clean = None, False
    try:
        command("ip", "link", "set", "lo", "up")
        command("ip", "addr", "add", "93.184.216.35/32", "dev", "lo")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        world = Namespace()
        command(
            "ip", "link", "add", "world0", "type", "veth", "peer", "name", "internet0"
        )
        command("ip", "link", "set", "internet0", "netns", world.process.pid)
        command("ip", "addr", "add", "192.0.2.254/30", "dev", "world0")
        command("ip", "link", "set", "world0", "up")
        command("ip", "route", "add", "default", "via", "192.0.2.253")
        world.run("ip", "link", "set", "lo", "up")
        world.run("ip", "addr", "add", "192.0.2.253/30", "dev", "internet0")
        world.run("ip", "link", "set", "internet0", "up")
        world.run("ip", "route", "add", "default", "via", "192.0.2.254")
        for address in (
            "93.184.216.34",
            "93.184.216.36",
            "93.184.216.37",
            "93.184.216.53",
            "10.0.0.1",
            "169.254.169.254",
        ):
            world.run("ip", "addr", "add", address + "/32", "dev", "lo")
        with contextlib.ExitStack() as files:
            for kind in ("--serve-http", "--serve-dns"):
                log = files.enter_context(
                    (args.report_dir / f"{kind[2:]}.log").open("wb")
                )
                process = world.start(
                    sys.executable,
                    Path(__file__),
                    kind,
                    args.report_dir / "http.jsonl",
                    stdout=subprocess.PIPE,
                    stderr=log,
                )
                processes.append(process)
                ready(process)
            node_http = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__)),
                    "--serve-http",
                    str(args.report_dir / "node-http.jsonl"),
                ],
                stdout=subprocess.PIPE,
            )
            processes.append(node_http)
            ready(node_http)
            command(
                "nft",
                "-f",
                "-",
                input='table ip fixture_dnat { chain prerouting { type nat hook prerouting priority dstnat; policy accept; iifname "ce*" ip daddr 93.184.216.36 tcp dport 18080 dnat to 10.0.0.1; }\n}\n',
            )
            for address in (
                "93.184.216.34",
                "93.184.216.36",
                "93.184.216.37",
                "10.0.0.1",
                "169.254.169.254",
                "93.184.216.35",
            ):
                response = http.client.HTTPConnection(address, 18080, timeout=2)
                response.request("GET", "/positive_control")
                assert response.getresponse().read() == b"CELL_PUBLIC\n"
                response.close()
            for name in ("http.jsonl", "node-http.jsonl"):
                (args.report_dir / name).unlink()
            checks.append("denied_destinations_have_live_positive_controls")
            session.start()
            session.command("image", "import", args.layout, "--name", "hello")
            port = unused_port()
            request = str(uuid.uuid4())
            launch = (
                "run",
                "-d",
                "--name",
                "net",
                "--request-id",
                request,
                "--memory-mib",
                "256",
                "--writable-mib",
                "64",
                "-p",
                f"{port}:8080",
                "--entrypoint",
                "/bin/busybox",
                "hello",
                "--",
                "httpd",
                "-f",
                "-p",
                "8080",
                "-h",
                "/tmp",
            )
            session.command(*launch)
            instance = session.inspect("net")
            assert instance["spec"]["egress"] == "public"
            status_path = root / "attempts" / instance["attempt"] / "status.json"
            lease_path = status_path.with_name("network.json")
            lease = json.loads(lease_path.read_bytes())
            report["lease"] = lease
            checks.append(
                "default_public_policy_is_persisted_with_attempt_owned_network_lease"
            )

            def execute(*argv, expected=0):
                return session.command("exec", "net", "--", *argv, expected=expected)

            assert "nameserver 172.30.0.1" in execute(
                "/bin/busybox", "cat", "/etc/resolv.conf"
            )
            for address in ("93.184.216.34", "public.cell.test"):
                assert "CELL_PUBLIC" in execute(
                    "/bin/busybox",
                    "wget",
                    "-T",
                    "2",
                    "-q",
                    "-O",
                    "-",
                    f"http://{address}:18080/allowed",
                )
            checks.append("guest_http_works_by_public_address_and_managed_dns")
            query = b"\x12\x34\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x06public\x04cell\x04test\x00\x00\x01\x00\x01"
            data = base64.b64encode(struct.pack("!H", len(query)) + query).decode()
            output = execute(
                "/bin/busybox",
                "sh",
                "-c",
                f"printf %s {data} | /bin/busybox base64 -d | /bin/busybox nc -w 2 172.30.0.1 53 | /bin/busybox base64",
            )
            answer = base64.b64decode(output)
            assert (
                len(answer) > 14
                and answer[2:4] == b"\x12\x34"
                and socket.inet_aton("93.184.216.34") in answer
            ), answer
            checks.append("guest_dns_tcp_frontend_returns_verified_public_answer")
            report["private_dns_answer"] = execute(
                "/bin/busybox", "nslookup", "private.cell.test", "172.30.0.1"
            )
            assert "10.0.0.1" in report["private_dns_answer"]
            for address in (
                "private.cell.test",
                "10.0.0.1",
                "169.254.169.254",
                "93.184.216.35",
                "93.184.216.37",
                "93.184.216.36",
            ):
                assert "CELL_PUBLIC" not in execute(
                    "/bin/busybox",
                    "wget",
                    "-T",
                    "1",
                    "-q",
                    "-O",
                    "-",
                    f"http://{address}:18080/denied",
                    expected=1,
                )
            checks.append(
                "private_dns_metadata_node_and_protected_destinations_and_host_dnat_are_denied"
            )
            execute("/bin/busybox", "sh", "-c", "echo published > /tmp/index.html")
            assert fetch(port) == b"published\n"
            checks.append("publication_and_exec_work_alongside_egress")
            before = json.loads(status_path.read_bytes())
            session.crash_daemon()
            assert fetch(port) == b"published\n"
            session.cell = current
            session.start()
            assert "CELL_PUBLIC" in execute(
                "/bin/busybox",
                "wget",
                "-T",
                "2",
                "-q",
                "-O",
                "-",
                "http://public.cell.test:18080/recovered",
            )
            after = json.loads(status_path.read_bytes())
            assert (
                before["vmm"] == after["vmm"]
                and before["supervisor"] == after["supervisor"]
            )
            assert json.loads(lease_path.read_bytes()) == lease
            session.command(*launch)
            assert session.inspect("net")["attempt"] == instance["attempt"]
            changed = list(launch)
            changed[1:1] = ["--egress", "none"]
            assert "different" in session.execute(*changed, expected=1).stderr
            checks.append(
                "daemon_restart_and_retry_preserve_original_network_and_policy"
            )
            session.command(
                "run",
                "-d",
                "--name",
                "second",
                "--egress",
                "public",
                "--memory-mib",
                "256",
                "--writable-mib",
                "64",
                "--entrypoint",
                "/bin/busybox",
                "hello",
                "--",
                "sleep",
                "3600",
            )
            second = session.inspect("second")
            second_lease = json.loads(
                (root / "attempts" / second["attempt"] / "network.json").read_bytes()
            )
            assert second_lease["slot"] != lease["slot"]
            assert "CELL_PUBLIC" in session.command(
                "exec",
                "second",
                "--",
                "/bin/busybox",
                "wget",
                "-T",
                "2",
                "-q",
                "-O",
                "-",
                "http://public.cell.test:18080/second",
            )
            checks.append("concurrent_public_instances_reserve_distinct_uplinks")
            session.command(
                "run",
                "-d",
                "--name",
                "isolated",
                "--egress",
                "none",
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
                "--entrypoint",
                "/bin/busybox",
                "hello",
                "--",
                "sleep",
                "3600",
            )
            isolated = session.inspect("isolated")
            config = json.loads(
                (
                    root / "attempts" / isolated["attempt"] / "vm/config.json"
                ).read_bytes()
            )
            assert "network-interfaces" not in config
            assert not (
                root / "attempts" / isolated["attempt"] / "network.json"
            ).exists()
            session.command(
                "exec",
                "isolated",
                "--",
                "/bin/busybox",
                "wget",
                "-T",
                "1",
                "-q",
                "-O",
                "-",
                "http://93.184.216.34:18080/isolated",
                expected=1,
            )
            checks.append("none_policy_omits_nic_and_has_no_public_egress")
            session.command(
                "run",
                "-d",
                "--name",
                "orphan",
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
                "--entrypoint",
                "/bin/busybox",
                "hello",
                "--",
                "sleep",
                "3600",
            )
            orphan = session.inspect("orphan")
            directory = root / "attempts" / orphan["attempt"]
            snapshot = json.loads((directory / "status.json").read_bytes())
            orphan_lease = json.loads((directory / "network.json").read_bytes())
            os.kill(snapshot["supervisor"]["pid"], signal.SIGKILL)
            session.wait(
                lambda: session.inspect("orphan")["observed"]["kind"] == "unknown"
            )

            def alive(identity):
                try:
                    fields = (
                        Path(f"/proc/{identity['pid']}/stat")
                        .read_text()
                        .rsplit(")", 1)[1]
                        .split()
                    )
                    return (
                        fields[0] not in ("Z", "X")
                        and int(fields[19]) == identity["start_ticks"]
                    )
                except FileNotFoundError:
                    return False

            session.wait(lambda: not alive(orphan_lease["dns"]))
            assert alive(snapshot["vmm"]["process"])
            checks.append(
                "supervisor_loss_kills_dns_preserves_unknown_outcome_and_does_not_replay_vm"
            )
            session.command("stop", "orphan")
            session.command("rm", "orphan")
            assert not alive(snapshot["vmm"]["process"])
            checks.append("worker_collects_orphan_network_only_after_vmm_termination")
            for name in ("isolated", "second", "net"):
                session.command("stop", name)
                session.command("rm", name)
            available(port)
            tables = json.loads(command("nft", "-json", "list", "tables"))
            assert not any(
                row.get("table", {}).get("name", "").startswith("cell_")
                for row in tables["nftables"]
            )
            assert not any(
                row["ifname"].startswith("ce")
                for row in json.loads(command("ip", "-json", "link", "show"))
            )
            assert not (args.report_dir / "node-http.jsonl").exists()
            entries = [
                json.loads(line)
                for line in (args.report_dir / "http.jsonl").read_text().splitlines()
            ]
            assert not any(e["path"] in ("/denied", "/isolated") for e in entries), (
                entries
            )
            checks.append(
                "stop_and_removal_release_owned_interfaces_tables_resolvers_and_listener"
            )
            clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            for process in reversed(processes):
                stop(process)
                if process.stdout:
                    process.stdout.close()
            if world:
                world.close()
            report["result"] = "diagnostic_pass" if clean else "failed"
            report["state_root"] = None if clean else str(root)
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
    print(f"PASS: {len(checks)} CLI egress and recovery checks")
    return 0


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--serve-http":
        serve_http(sys.argv[2])
        return 0
    if len(sys.argv) > 1 and sys.argv[1] == "--serve-dns":
        serve_dns("93.184.216.53")
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--older",
        type=Path,
        help="start with this real older worker, then adopt its running VM using --cell",
    )
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    if not args.inside:
        env = dict(os.environ, CELL_EGRESS_HOST_NETNS=os.readlink("/proc/self/ns/net"))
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
                str(args.cell.resolve()),
                *(["--older", str(args.older.resolve())] if args.older else []),
                "--assets",
                str(args.assets.resolve()),
                "--layout",
                str(args.layout.resolve()),
                "--report-dir",
                str(args.report_dir),
            ],
            env=env,
        ).returncode
    return lab(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
