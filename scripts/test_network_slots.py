#!/usr/bin/env python3
"""Prove source-address pinning and scoped NAT collection after owner loss."""

import argparse
import ipaddress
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
from acceptance_network import command, ready
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def lab(args):
    original = os.environ.get("CELL_SLOTS_PARENT_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("slot tests require a disposable node namespace")
    assert {
        row["ifname"] for row in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-es-", default_dir="/var/tmp"))
    binary = root / "network-lease"
    shutil.copyfile(args.fixture, binary)
    binary.chmod(0o700)
    report = {
        "result": "failed",
        "checks": [],
        "fixture_sha256": digest(binary),
        "driver_sha256": digest(Path(__file__)),
    }
    holders, leases, clean = [], [], False
    try:
        command("ip", "link", "set", "lo", "up")
        command("ip", "link", "add", "wan0", "type", "dummy")
        command("ip", "addr", "add", "192.0.2.1/24", "dev", "wan0")
        command("ip", "link", "set", "wan0", "up")
        command("ip", "route", "add", "default", "dev", "wan0")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        initial_slot = int.from_bytes(b"00", "big") % 16384
        foreign_address = str(
            ipaddress.IPv4Address("100.127.0.0") + initial_slot * 4 + 1
        )
        command("ip", "addr", "add", foreign_address + "/32", "dev", "lo")

        def hold(index):
            attempt = f"00{index:06x}-0000-4000-8000-000000000001"
            with (args.report_dir / f"holder-{index}.log").open("wb") as log:
                process = subprocess.Popen(
                    [str(binary), "hold", str(root), attempt],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=log,
                )
            holders.append(process)
            ready(process)
            lease = json.loads(
                (root / "attempts" / attempt / "network.json").read_bytes()
            )
            leases.append(lease)
            return process, lease

        def flow(source):
            return command("conntrack", "--dump", "--orig-src", source)

        def insert(source):
            command(
                "conntrack",
                "-I",
                "--proto",
                "udp",
                "--orig-src",
                source,
                "--orig-dst",
                "93.184.216.34",
                "--sport",
                "54321",
                "--dport",
                "18081",
                "--timeout",
                "300",
            )

        first, old = hold(1)
        assert old["slot"] == initial_slot + 1, old
        report["checks"].append("allocation_excludes_foreign_host_routes")
        second, live = hold(2)
        assert live["slot"] == old["slot"] + 1
        peer = str(ipaddress.IPv4Address("100.127.0.0") + old["slot"] * 4 + 2)
        insert(peer)
        insert("198.18.0.77")
        first.kill()
        first.wait(timeout=3)
        interface = "ce" + old["attempt"].replace("-", "")[:12]
        deadline = time.monotonic() + 3
        while any(
            row["ifname"] == interface
            for row in json.loads(command("ip", "-json", "link", "show"))
        ):
            if time.monotonic() > deadline:
                raise TimeoutError("orphan interface did not disappear")
            time.sleep(0.01)
        with socket.socket(socket.AF_UNIX) as reserve:
            reserve.bind("\0" + f"cell-egress-slot-{old['slot']}")
        third, new = hold(3)
        assert new["slot"] == old["slot"] + 2, (old, new)
        assert flow(peer)
        report["checks"].append(
            "orphan_table_pins_subnet_after_interface_and_socket_owners_are_gone"
        )
        second_peer = str(ipaddress.IPv4Address("100.127.0.0") + live["slot"] * 4 + 2)
        insert(second_peer)
        metadata = root / "attempts" / old["attempt"] / "network.json"
        original_metadata = metadata.read_bytes()
        try:
            corrupted = dict(old, slot=live["slot"])
            metadata.write_text(json.dumps(corrupted))
            refused = subprocess.run(
                [str(binary), "cleanup", str(root), old["attempt"]],
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert (
                refused.returncode != 0 and "uplink does not match" in refused.stderr
            ), refused.stderr
            assert flow(peer) and flow(second_peer)
            report["corrupted_lease_refusal"] = refused.stderr
        finally:
            metadata.write_bytes(original_metadata)
        report["checks"].append(
            "corrupted_uplink_lease_cannot_delete_another_networks_tracking_entries"
        )
        command(binary, "cleanup", root, old["attempt"])
        assert not flow(peer)
        assert flow(second_peer)
        assert "src=198.18.0.77" in flow("198.18.0.77")
        command(binary, "cleanup", root, old["attempt"])
        report["checks"].append(
            "repeated_collection_deletes_only_owned_tracking_entries"
        )
        fourth, reused = hold(4)
        assert reused["slot"] == old["slot"], (old, reused)
        assert second.poll() is None and third.poll() is None
        report["checks"].append(
            "collected_subnet_is_reused_while_other_networks_remain_live"
        )
        for process in holders[1:]:
            process.stdin.close()
            process.wait(timeout=5)
            assert process.returncode == 0
        assert "src=198.18.0.77" in flow("198.18.0.77")
        report["checks"].append("normal_close_preserves_unrelated_connection_tracking")
        clean = True
    finally:
        for process in holders:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=3)
        for lease in leases:
            command(binary, "cleanup", root, lease["attempt"])
        report["leases"] = leases
        report["result"] = "pass" if clean else "failed"
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
    print(f"PASS: {len(report['checks'])} subnet and tracking ownership checks")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--fixture", type=Path, default=REPO / "target/debug/examples/network_lease"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.fixture = args.fixture.resolve()
    args.report_dir = args.report_dir.resolve()
    if args.inside:
        return lab(args)
    return subprocess.run(
        [
            "unshare",
            "--user",
            "--map-root-user",
            "--net",
            sys.executable,
            str(Path(__file__).resolve()),
            "--inside",
            "--fixture",
            str(args.fixture),
            "--report-dir",
            str(args.report_dir),
        ],
        env=dict(os.environ, CELL_SLOTS_PARENT_NETNS=os.readlink("/proc/self/ns/net")),
    ).returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
