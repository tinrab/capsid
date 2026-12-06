#!/usr/bin/env python3
"""Exercise real CLI egress, publications, DNS, and recovery in a disposable network.

With `--runtime docker` the instances are containers, which needs real root and a
Docker daemon; that mode also checks the container's namespace holder and a
private service shared by a container and a VM.
"""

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
from acceptance_arguments import suite_parser
from acceptance_http import available, fetch, unused_port
from acceptance_network import (
    Namespace,
    command,
    host_namespace,
    namespaced,
    ready,
    serve_dns,
    serve_http,
    stop,
)
from acceptance_report import Report
from cli_session import CliSession

UDP_ECHO = ("93.184.216.34", 18081)


def serve_udp():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
        server.bind(UDP_ECHO)
        print("READY", flush=True)
        while True:
            data, peer = server.recvfrom(2048)
            server.sendto(data, peer)


def holders(root):
    """Names of the network holder containers that this state root created."""
    return subprocess.run(
        [
            "docker",
            "ps",
            "--all",
            "--format",
            "{{.Names}}",
            "--filter",
            "label=capsid.network",
            "--filter",
            f"label=capsid.root={root}",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()


def lab(args):
    original = host_namespace()
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError(
            "egress acceptance requires its disposable network namespace"
        )
    assert {
        v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
    } == {"lo"}
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="capsid-er-", default_dir="/var/tmp"))
    docker = args.runtime == "docker"
    runtime = ["--runtime", "docker", "--isolation", args.isolation] if docker else []
    session = CliSession(
        args.capsid,
        root,
        args.report_dir,
        True,
        args.assets,
        daemon_args=(
            "--dns-upstream",
            "93.184.216.53",
            "--egress-deny",
            "93.184.216.37",
            *(["--docker-socket", args.docker_socket] if docker else []),
            *(
                ["--gvisor-runtime", args.gvisor_runtime]
                if args.isolation == "gvisor"
                else []
            ),
        ),
        default_egress=None,
    )
    report = Report(
        args.report_dir,
        capsid=session.capsid,
        guest_assets=json.loads(args.assets.read_bytes()),
        real_internet_tested=False,
        runtime=args.runtime,
        isolation=args.isolation,
    )
    checks, processes = report.checks, []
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
            for kind in ("--serve-http", "--serve-dns", "--serve-udp"):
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
                assert response.getresponse().read() == b"CAPSID_PUBLIC\n"
                response.close()
            for name in ("http.jsonl", "node-http.jsonl"):
                (args.report_dir / name).unlink()
            report.checked("denied_destinations_have_live_positive_controls")
            session.start()
            if docker:
                session.command(
                    "image",
                    "import",
                    "--runtime",
                    "docker",
                    args.layout.parent / f"{args.layout.name}.oci.tar",
                    "--name",
                    "hello",
                    timeout=300,
                )
                session.command("image", "import", args.layout, "--name", "hello-vm")
            else:
                session.command("image", "import", args.layout, "--name", "hello")
            port = unused_port()
            request = str(uuid.uuid4())
            launch = (
                "run",
                *runtime,
                "-d",
                "--name",
                "net",
                "--request-id",
                request,
                "--memory-mib",
                "256",
                "--writable-mib",
                "64",
                "--egress",
                "public",
                "-p",
                f"{port}:8080",
                "--entrypoint",
                "/bin/busybox",
                "hello",
                "--",
                "sh",
                "-c",
                # Not /tmp: gVisor mounts its own tmpfs over an empty /tmp, so
                # files there would not survive a stop and start.
                "mkdir -p /srv; exec /bin/busybox httpd -f -p 8080 -h /srv",
            )
            session.command(*launch)
            instance = session.inspect("net")
            assert instance["spec"]["egress"] == "public"
            status_path = root / "attempts" / instance["attempt"] / "status.json"
            lease_path = status_path.with_name("network.json")
            lease = json.loads(lease_path.read_bytes())
            report["lease"] = lease
            report.checked(
                "default_public_policy_is_persisted_with_attempt_owned_network_lease"
            )

            def execute(*argv, expected=0):
                return session.command("exec", "net", "--", *argv, expected=expected)

            assert "nameserver 172.30.0.1" in execute(
                "/bin/busybox", "cat", "/etc/resolv.conf"
            )
            for address in ("93.184.216.34", "public.capsid.test"):
                assert "CAPSID_PUBLIC" in execute(
                    "/bin/busybox",
                    "wget",
                    "-T",
                    "2",
                    "-q",
                    "-O",
                    "-",
                    f"http://{address}:18080/allowed",
                )
            report.checked("guest_http_works_by_public_address_and_managed_dns")
            echoed = execute(
                "/bin/busybox",
                "sh",
                "-c",
                f"echo capsid-udp | /bin/busybox nc -u -w 2 {UDP_ECHO[0]} {UDP_ECHO[1]}",
            )
            assert "capsid-udp" in echoed, echoed
            report.checked("guest_udp_reaches_a_public_address_directly")
            query = b"\x12\x34\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x06public\x06capsid\x04test\x00\x00\x01\x00\x01"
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
            report.checked("guest_dns_tcp_frontend_returns_verified_public_answer")
            report["private_dns_answer"] = execute(
                "/bin/busybox", "nslookup", "private.capsid.test", "172.30.0.1"
            )
            assert "10.0.0.1" in report["private_dns_answer"]
            for address in (
                "private.capsid.test",
                "10.0.0.1",
                "169.254.169.254",
                "93.184.216.35",
                "93.184.216.37",
                "93.184.216.36",
            ):
                assert "CAPSID_PUBLIC" not in execute(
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
            report.checked(
                "private_dns_metadata_node_and_protected_destinations_and_host_dnat_are_denied"
            )
            execute("/bin/busybox", "sh", "-c", "echo published > /srv/index.html")
            assert fetch(port) == b"published\n"
            report.checked("publication_and_exec_work_alongside_egress")
            before = json.loads(status_path.read_bytes())
            session.crash_daemon()
            assert fetch(port) == b"published\n"
            session.start()
            assert "CAPSID_PUBLIC" in execute(
                "/bin/busybox",
                "wget",
                "-T",
                "2",
                "-q",
                "-O",
                "-",
                "http://public.capsid.test:18080/recovered",
            )
            after = json.loads(status_path.read_bytes())
            assert (
                before["runtime"] == after["runtime"]
                and before["supervisor"] == after["supervisor"]
            )
            assert json.loads(lease_path.read_bytes()) == lease
            session.command(*launch)
            assert session.inspect("net")["attempt"] == instance["attempt"]
            changed = ["none" if value == "public" else value for value in launch]
            assert "different" in session.execute(*changed, expected=1).stderr
            report.checked(
                "daemon_restart_and_retry_preserve_original_network_and_policy"
            )
            session.command("stop", "net")
            if docker:
                session.wait(lambda: not any(running(h) for h in holders(root)))
            session.command("start", "net")
            session.wait(
                lambda: session.inspect("net")["observed"]["kind"] == "running"
            )
            assert session.inspect("net")["attempt"] != instance["attempt"]
            assert fetch(port) == b"published\n"
            assert "CAPSID_PUBLIC" in execute(
                "/bin/busybox",
                "wget",
                "-T",
                "2",
                "-q",
                "-O",
                "-",
                "http://public.capsid.test:18080/restarted",
            )
            report.checked("stop_and_start_keep_files_and_give_a_fresh_network")
            session.command(
                "run",
                *runtime,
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
            assert "CAPSID_PUBLIC" in session.command(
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
                "http://public.capsid.test:18080/second",
            )
            report.checked("concurrent_public_instances_reserve_distinct_uplinks")
            session.command(
                "run",
                *runtime,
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
            if docker:
                mode = subprocess.run(
                    [
                        "docker",
                        "inspect",
                        "--format",
                        "{{.HostConfig.NetworkMode}}",
                        f"capsid-{isolated['id']}",
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                ).stdout.strip()
                assert mode == "none", mode
                assert f"capsid-{isolated['id']}-net" not in holders(root)
            else:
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
            report.checked("none_policy_omits_nic_and_has_no_public_egress")
            session.command(
                "run",
                *runtime,
                "-d",
                "--name",
                "orphan",
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
                "--egress",
                "public",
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
            # A dead supervisor cannot enforce the VM's network lifetime, so the
            # worker stops its VMM and keeps the outcome unknown.
            session.wait(lambda: not alive(snapshot["runtime"]["process"]))
            after = session.inspect("orphan")
            assert after["attempt"] == orphan["attempt"]
            assert after["observed"]["kind"] == "unknown"
            report.checked(
                "supervisor_loss_stops_dns_and_vm_preserves_unknown_outcome_and_does_not_replay_vm"
            )
            session.command("stop", "orphan")
            session.command("rm", "orphan")
            assert not alive(snapshot["runtime"]["process"])
            report.checked("worker_collects_orphan_network_only_after_vmm_termination")
            names = ["isolated", "second", "net"]
            if docker:
                names += private_service(session, runtime, report)
            for name in names:
                session.command("stop", name)
                session.command("rm", name)
            available(port)
            tables = json.loads(command("nft", "-json", "list", "tables"))
            assert not any(
                row.get("table", {}).get("name", "").startswith("capsid_")
                for row in tables["nftables"]
            )
            assert not any(
                row["ifname"].startswith("ce")
                for row in json.loads(command("ip", "-json", "link", "show"))
            )
            assert not (args.report_dir / "node-http.jsonl").exists()
            if docker:
                assert holders(root) == []
            entries = [
                json.loads(line)
                for line in (args.report_dir / "http.jsonl").read_text().splitlines()
            ]
            assert not any(e["path"] in ("/denied", "/isolated") for e in entries), (
                entries
            )
            report.checked(
                "stop_and_removal_release_owned_interfaces_tables_resolvers_and_listener"
            )
            clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("ps"):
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
            if clean:
                report.succeed(diagnostic=True)
            report["state_root"] = None if clean else str(root)
            report.save()
            if clean:
                shutil.rmtree(root)
    print(f"PASS: {len(checks)} CLI egress and recovery checks")
    return 0


def running(container):
    return (
        subprocess.run(
            ["docker", "inspect", "--format", "{{.State.Running}}", container],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        == "true"
    )


def private_service(session, runtime, report):
    """A container's private service reached from a container and from a VM."""
    network = session.json(
        "network", "create", "app", "--service", "web:8080", timeout=300
    )
    vip = network["services"][0]["address"]

    def run(name, image, *options, argv):
        session.command(
            "run",
            *options,
            "-d",
            "--name",
            name,
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            "--egress",
            "none",
            "--network",
            "app",
            "--entrypoint",
            "/bin/busybox",
            image,
            "--",
            *argv,
        )
        session.wait(lambda: session.inspect(name)["observed"]["kind"] == "running")

    run(
        "web",
        "hello",
        *runtime,
        "--private-service",
        "web:8080",
        argv=(
            "sh",
            "-c",
            "mkdir -p /srv; echo capsid-private > /srv/index.html; "
            "exec /bin/busybox httpd -f -p 8080 -h /srv",
        ),
    )
    clients = {"container-client": ("hello", runtime), "vm-client": ("hello-vm", [])}
    for name, (image, options) in clients.items():
        run(
            name, image, *options, "--allow-service", "web:8080", argv=("sleep", "3600")
        )

        def fetched(name=name):
            return (
                "capsid-private"
                in session.execute(
                    "exec",
                    name,
                    "--",
                    "/bin/busybox",
                    "wget",
                    "-T",
                    "2",
                    "-q",
                    "-O",
                    "-",
                    f"http://{vip}:8080/",
                    expected=None,
                ).stdout
            )

        session.wait(fetched, timeout=60)
    report["private_service_address"] = vip
    report.checked("container_private_service_reaches_container_and_vm_clients")
    return ["web", *clients]


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--serve-udp":
        serve_udp()
        return 0
    if len(sys.argv) > 1 and sys.argv[1] == "--serve-http":
        serve_http(sys.argv[2])
        return 0
    if len(sys.argv) > 1 and sys.argv[1] == "--serve-dns":
        serve_dns("93.184.216.53")
        return 0
    parser = suite_parser(__doc__, "capsid", "assets", "layout")
    parser.add_argument(
        "--runtime", choices=["firecracker", "docker"], default="firecracker"
    )
    parser.add_argument(
        "--isolation", choices=["standard", "gvisor"], default="standard"
    )
    parser.add_argument("--gvisor-runtime", default="runsc")
    parser.add_argument("--docker-socket", type=Path, default="/var/run/docker.sock")
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    docker = args.runtime == "docker"
    if docker and os.geteuid() != 0:
        print("BLOCKED: --runtime docker needs real root, as in the test VM")
        return 77
    if not args.inside:
        argv, env = namespaced(
            __file__,
            [
                "--inside",
                "--capsid",
                args.capsid.resolve(),
                "--assets",
                args.assets.resolve(),
                "--layout",
                args.layout.resolve(),
                "--report-dir",
                args.report_dir,
                "--runtime",
                args.runtime,
                "--isolation",
                args.isolation,
                "--gvisor-runtime",
                args.gvisor_runtime,
                "--docker-socket",
                args.docker_socket,
            ],
            map_root=not docker,
        )
        return subprocess.run(argv, env=env).returncode
    return lab(args)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        raise SystemExit(1) from None
