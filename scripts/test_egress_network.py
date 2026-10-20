#!/usr/bin/env python3
"""Prove the egress policy with real KVM packets in disposable namespaces.

All public, private, DNS, and metadata endpoints belong to this fixture. This
does not test real internet access or expose a CLI egress feature yet.
"""

import argparse
import contextlib
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

import scratch
from acceptance_network import Namespace, command, ready, serve_dns, serve_http, stop
from guest_images import digest, make_disk
from network_limits import policy as budget_policy
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
POLICY = REPO / "network/egress.nft"
BLOCKED = REPO / "network/blocked4.nft"
MAC = "02:fc:00:00:00:02"


def root_policy():
    # Scope every host hook to fixture-owned veths. Never flush other rules.
    return (
        BLOCKED.read_text()
        + """table inet cell_node {
        set blocked4 { type ipv4_addr; flags interval; elements = $CELL_BLOCKED4; }
        set protected4 { type ipv4_addr; flags interval; elements = { 93.184.216.35, 93.184.216.37 }; }
        counter post_dnat_denied { }
        chain input {
            type filter hook input priority filter; policy accept;
            iifname { "cell0", "cell1" } counter drop
        }
        chain forward {
            type filter hook forward priority filter; policy accept;
            iifname { "cell0", "cell1" } meta nfproto != ipv4 drop
            iifname "cell0" ip saddr != 192.0.2.2 counter drop
            iifname "cell1" ip saddr != 192.0.2.6 counter drop
            # Recheck after this namespace's DNAT, before accepting conntrack.
            iifname { "cell0", "cell1" } ip daddr @blocked4 counter name post_dnat_denied drop
            iifname { "cell0", "cell1" } ip daddr @protected4 counter drop
            iifname { "cell0", "cell1" } oifname != "world0" counter drop
            oifname { "cell0", "cell1" } ct state != { established, related } counter drop
        }
        chain postrouting {
            type nat hook postrouting priority srcnat; policy accept;
            oifname "world0" ip saddr { 192.0.2.2, 192.0.2.6 } masquerade
        }
        chain prerouting {
            type nat hook prerouting priority dstnat; policy accept;
            iifname { "cell0", "cell1" } ip daddr 93.184.216.36 tcp dport 18080 dnat ip to 10.0.0.1
        }
    }
    """
    )


def lab(args):
    original = os.environ.get("CELL_EGRESS_HOST_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError(
            "refusing network setup outside the disposable network namespace"
        )
    links = json.loads(command("ip", "-json", "link", "show"))
    if {link["ifname"] for link in links} != {"lo"}:
        raise RuntimeError("fixture namespace must initially contain loopback only")
    if reason := prerequisites(True):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-en-", default_dir="/var/tmp"))
    started = time.monotonic()
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "host_kernel": os.uname().release,
        "policy_sha256": digest(POLICY),
        "blocked4_sha256": digest(BLOCKED),
        "driver_sha256": digest(Path(__file__)),
        "init_sha256": digest(REPO / "guest/egress-init"),
        "kernel_sha256": digest(Path(os.environ["CELL_GUEST_KERNEL"])),
        "busybox_sha256": digest(Path(os.environ["CELL_GUEST_BUSYBOX"])),
        "firecracker_version": command("firecracker", "--version").splitlines()[0],
        "firecracker_sha256": digest(Path(shutil.which("firecracker"))),
        "nft_version": command("nft", "--version").strip(),
        "ip_version": command("ip", "-Version").strip(),
        "real_internet_tested": False,
        "cli_egress_implemented": False,
    }
    checks = report["checks"]
    success = False
    processes, namespaces = [], []
    try:
        command("ip", "link", "set", "lo", "up")
        command("ip", "address", "add", "93.184.216.35/32", "dev", "lo")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        world = Namespace()
        namespaces.append(world)
        command(
            "ip", "link", "add", "world0", "type", "veth", "peer", "name", "internet0"
        )
        command("ip", "link", "set", "internet0", "netns", world.process.pid)
        command("ip", "addr", "add", "192.0.2.254/30", "dev", "world0")
        command("ip", "link", "set", "world0", "up")
        command(
            "ip", "-6", "addr", "add", "2001:db8:feed::1/64", "dev", "world0", "nodad"
        )
        command("ip", "-6", "route", "add", "default", "via", "2001:db8:feed::2")
        command("ip", "route", "add", "default", "via", "192.0.2.253")
        world.run("ip", "link", "set", "lo", "up")
        world.run("ip", "addr", "add", "192.0.2.253/30", "dev", "internet0")
        world.run("ip", "link", "set", "internet0", "up")
        world.run(
            "ip",
            "-6",
            "addr",
            "add",
            "2001:db8:feed::2/64",
            "dev",
            "internet0",
            "nodad",
        )
        world.run(
            "ip", "-6", "addr", "add", "2001:4860:4860::8888/128", "dev", "lo", "nodad"
        )
        world.run("ip", "-6", "route", "add", "default", "via", "2001:db8:feed::1")
        for address in (
            "93.184.216.34",
            "93.184.216.36",
            "93.184.216.37",
            "10.0.0.1",
            "169.254.169.254",
            "192.168.1.1",
            "198.18.0.1",
        ):
            world.run("ip", "addr", "add", f"{address}/32", "dev", "lo")
        world.run("ip", "route", "add", "default", "via", "192.0.2.254")
        with contextlib.ExitStack() as files:

            def service(ns, kind, name):
                stderr = files.enter_context(
                    (args.report_dir / f"{name}.log").open("wb")
                )
                process = ns.start(
                    sys.executable,
                    Path(__file__),
                    kind,
                    args.report_dir / "http.jsonl",
                    stdout=subprocess.PIPE,
                    stderr=stderr,
                )
                processes.append(process)
                ready(process)
                return process

            service(world, "--serve-http", "world-http")
            service(world, "--serve-http6", "world-http6")
            # An actual listener on the node's public address must remain unreachable.
            host_http = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__)),
                    "--serve-http",
                    str(args.report_dir / "host-http.jsonl"),
                ],
                stdout=subprocess.PIPE,
            )
            processes.append(host_http)
            ready(host_http)
            command("nft", "-f", "-", input=root_policy())
            guests, configs = [], []
            tree = root / "tree"
            for directory in ("bin", "dev", "proc", "sys", "etc"):
                (tree / directory).mkdir(parents=True)
            shutil.copyfile(os.environ["CELL_GUEST_BUSYBOX"], tree / "bin/busybox")
            (tree / "bin/busybox").chmod(0o755)
            (tree / "bin/sh").symlink_to("busybox")
            shutil.copyfile(REPO / "guest/egress-init", tree / "init")
            (tree / "init").chmod(0o755)
            (tree / "etc/resolv.conf").write_text(
                "nameserver 172.30.0.1\noptions timeout:1 attempts:1\n"
            )
            make_disk(root / "probe.ext4", tree)
            report["probe_sha256"] = digest(root / "probe.ext4")
            for index in range(2):
                ns = Namespace()
                namespaces.append(ns)
                command(
                    "ip",
                    "link",
                    "add",
                    f"cell{index}",
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "uplink0",
                )
                command("ip", "link", "set", "uplink0", "netns", ns.process.pid)
                command(
                    "ip",
                    "addr",
                    "add",
                    f"192.0.2.{1 + index * 4}/30",
                    "dev",
                    f"cell{index}",
                )
                command("ip", "link", "set", f"cell{index}", "up")
                ns.run(
                    "ip", "addr", "add", f"192.0.2.{2 + index * 4}/30", "dev", "uplink0"
                )
                ns.run("ip", "link", "set", "uplink0", "up")
                ns.run(
                    "ip", "route", "add", "default", "via", f"192.0.2.{1 + index * 4}"
                )
                ns.run("ip", "link", "set", "lo", "up")
                ns.run("ip", "tuntap", "add", "dev", "guest0", "mode", "tap")
                ns.run("ip", "link", "set", "guest0", "address", "02:fc:00:00:00:01")
                ns.run("ip", "addr", "add", "172.30.0.1/30", "dev", "guest0")
                ns.run(
                    "ip",
                    "neigh",
                    "replace",
                    "172.30.0.2",
                    "lladdr",
                    MAC,
                    "nud",
                    "permanent",
                    "dev",
                    "guest0",
                )
                ns.run("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
                policy = BLOCKED.read_text() + budget_policy(POLICY.read_text())
                ns.run("nft", "-c", "-f", "-", input=policy)
                ns.run("nft", "-f", "-", input=policy)
                ns.run(
                    "nft",
                    "add",
                    "element",
                    "inet",
                    "cell_egress",
                    "protected4",
                    "{ 93.184.216.35, 93.184.216.37 }",
                )
                service(ns, "--serve-dns", f"dns-{index}")
                service(ns, "--serve-http", f"gateway-http-{index}")
                ns.run("ip", "link", "set", "guest0", "up")
                config = {
                    "boot-source": {
                        "kernel_image_path": os.environ["CELL_GUEST_KERNEL"],
                        "boot_args": f"console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init cell.peer=192.0.2.{6 if index == 0 else 2}",
                    },
                    "machine-config": {"vcpu_count": 1, "mem_size_mib": 128},
                    "drives": [
                        {
                            "drive_id": "rootfs",
                            "path_on_host": str(root / "probe.ext4"),
                            "is_root_device": True,
                            "is_read_only": True,
                        }
                    ],
                    "network-interfaces": [
                        {
                            "iface_id": "eth0",
                            "host_dev_name": "guest0",
                            "guest_mac": MAC,
                        }
                    ],
                }
                config_path = args.report_dir / f"firecracker-{index}.json"
                config_path.write_text(json.dumps(config, indent=2) + "\n")
                configs.append((ns, index, config_path))

            # A timeout proves nothing unless the denied service really exists.
            # Probe every target through a trusted route before guest traffic.
            get = "import http.client,sys; c=http.client.HTTPConnection(sys.argv[1],18080,timeout=2); c.request('GET','/positive_control'); r=c.getresponse(); assert r.status==200 and r.read()==b'CELL_PUBLIC\\n'; c.close()"
            for address in (
                "93.184.216.34",
                "93.184.216.36",
                "93.184.216.37",
                "10.0.0.1",
                "169.254.169.254",
                "192.168.1.1",
                "198.18.0.1",
                "93.184.216.35",
                "2001:4860:4860::8888",
            ):
                command(sys.executable, "-c", get, address)
            for ns, index, _ in configs:
                ns.run(sys.executable, "-c", get, "172.30.0.1")
                ns.run(sys.executable, "-c", get, f"192.0.2.{2 + index * 4}")
            checks.append(
                "denied_services_have_live_positive_controls_before_guest_probes"
            )
            for filename in ("http.jsonl", "host-http.jsonl"):
                (args.report_dir / filename).unlink()

            for ns, index, config_path in configs:
                log = files.enter_context(
                    (args.report_dir / f"guest-{index}.log").open("wb")
                )
                process = ns.start(
                    "firecracker",
                    "--no-api",
                    "--config-file",
                    config_path,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
                processes.append(process)
                guests.append((process, ns, index))
            checks.append(
                "two_vms_use_separate_namespaces_and_identical_guest_addresses"
            )
            deadline = time.monotonic() + 90
            while any(process.poll() is None for process, _, _ in guests):
                if time.monotonic() >= deadline:
                    raise TimeoutError("egress probe VMs did not finish")
                time.sleep(0.05)
            counters = []
            for process, ns, index in guests:
                log = (args.report_dir / f"guest-{index}.log").read_text(
                    errors="replace"
                )
                assert process.returncode == 0 and "CELL_EGRESS_COMPLETE" in log, log[
                    -12000:
                ]
                assert "CELL_EGRESS_FAIL" not in log
                observed = {
                    line.split()[1]
                    for line in log.splitlines()
                    if line.startswith("CELL_EGRESS_PASS ")
                }
                expected = {
                    "public_ipv4",
                    "public_dns",
                    "private_dns_answer",
                    "private_ipv4",
                    "metadata",
                    "post_host_dnat",
                    "private_lan",
                    "host_public_address",
                    "protected_public_endpoint",
                    "gateway_management",
                    "peer_uplink",
                    "reserved_destination",
                    "spoofed_ipv4",
                    "spoofed_mac",
                    "ipv6",
                    "recovery_after_denials",
                }
                assert observed == expected, observed
                rules = json.loads(ns.run("nft", "-json", "list", "ruleset"))
                (args.report_dir / f"rules-{index}.json").write_text(
                    json.dumps(rules, indent=2) + "\n"
                )
                counts = {
                    obj["counter"]["name"]: obj["counter"]["packets"]
                    for obj in rules["nftables"]
                    if "counter" in obj
                }
                for key in (
                    "source_ip",
                    "source_mac",
                    "ipv6",
                    "denied_destination",
                    "forwarded",
                    "dns",
                ):
                    assert counts[key] > 0, (index, key, counts)
                counters.append(counts)
            report["counters"] = counters
            node_rules = json.loads(
                command("nft", "-json", "list", "table", "inet", "cell_node")
            )
            (args.report_dir / "node-rules.json").write_text(
                json.dumps(node_rules, indent=2) + "\n"
            )
            node_counts = {
                obj["counter"]["name"]: obj["counter"]["packets"]
                for obj in node_rules["nftables"]
                if "counter" in obj
            }
            assert node_counts["post_dnat_denied"] >= 2, node_counts
            report["node_counters"] = node_counts
            checks.extend(sorted(expected))
            entries = [
                json.loads(line)
                for line in (args.report_dir / "http.jsonl").read_text().splitlines()
            ]
            assert len(entries) == 6, entries
            assert {e["path"] for e in entries} == {
                "/public_ipv4",
                "/public_dns",
                "/recovery_after_denials",
            }, entries
            assert {e["peer"] for e in entries} == {"192.0.2.254"}, entries
            assert not (args.report_dir / "host-http.jsonl").exists()
            checks.append("server_observes_only_allowed_requests_and_node_nat_source")
            assert digest(root / "probe.ext4") == report["probe_sha256"]
            checks.append("shared_probe_disk_remains_immutable")
            assert digest(POLICY) == report["policy_sha256"]
            assert digest(BLOCKED) == report["blocked4_sha256"]
            assert digest(REPO / "guest/egress-init") == report["init_sha256"]
            assert digest(Path(__file__)) == report["driver_sha256"]
            success = True
    finally:
        for process in reversed(processes):
            stop(process)
            if process.stdout:
                process.stdout.close()
        for ns in reversed(namespaces):
            ns.close()
        if namespaces:
            # Namespace destruction releases virtual devices asynchronously.
            # Check the actual links until teardown completes, with a deadline.
            deadline = time.monotonic() + 5
            while True:
                remaining = json.loads(command("ip", "-json", "link", "show"))
                if (
                    all(link["ifname"] == "lo" for link in remaining)
                    or time.monotonic() >= deadline
                ):
                    break
                time.sleep(0.02)
            report["remaining_interfaces"] = [link["ifname"] for link in remaining]
            if any(link["ifname"] != "lo" for link in remaining):
                success = False
            else:
                checks.append("namespace_teardown_removes_both_ends_of_owned_veths")
        report["result"] = "diagnostic_pass" if success else "failed"
        report["elapsed_seconds"] = time.monotonic() - started
        report["state_root"] = None if success else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if success:
            shutil.rmtree(root)
    assert success, f"inspect {args.report_dir}"
    return 0


def main():
    if len(sys.argv) >= 2 and sys.argv[1] in ("--serve-http", "--serve-http6"):
        serve_http(sys.argv[2], sys.argv[1] == "--serve-http6")
        return 0
    if len(sys.argv) >= 2 and sys.argv[1] == "--serve-dns":
        serve_dns()
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    if not args.inside:
        original = os.readlink("/proc/self/ns/net")

        def links():
            return {
                (link["ifindex"], link["ifname"], link["address"])
                for link in json.loads(command("ip", "-json", "link", "show"))
            }

        before = links()
        env = dict(os.environ, CELL_EGRESS_HOST_NETNS=original)
        # Each command, service startup, VM run, and shutdown has its own bound.
        # An outer timeout would kill the driver before its finally can reap VMs.
        result = subprocess.run(
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--net",
                sys.executable,
                str(Path(__file__).resolve()),
                "--inside",
                "--report-dir",
                str(args.report_dir),
            ],
            env=env,
        )
        unchanged_namespace = os.readlink("/proc/self/ns/net") == original
        unchanged_links = links() == before
        path = args.report_dir / "report.json"
        if path.exists():
            report = json.loads(path.read_text())
            report["host_namespace_unchanged"] = unchanged_namespace
            report["host_interfaces_unchanged"] = unchanged_links
            if not unchanged_namespace or not unchanged_links:
                report["result"] = "failed"
            elif result.returncode == 0:
                report["checks"].extend(
                    (
                        "caller_network_namespace_unchanged",
                        "caller_network_interfaces_unchanged",
                    )
                )
            path.write_text(json.dumps(report, indent=2) + "\n")
        assert unchanged_namespace and unchanged_links
        if result.returncode == 0:
            print(f"PASS: {len(report['checks'])} real-KVM egress policy checks")
        return result.returncode
    return lab(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
