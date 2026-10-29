#!/usr/bin/env python3
"""Exercise private DNS, TCP authorization, PostgreSQL, and cleanup in real VMs."""

import argparse
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import unused_port
from acceptance_network import command
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent
POSTGRES = "sha256:aa90e97ee862e558111d34cfb8b2c4bec768c2b039fb791341686928560263b3"


def lab(args):
    original = os.environ.get("CELL_PRIVATE_HOST_NETNS")
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("private-network acceptance requires a disposable namespace")
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-pn-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, True, args.assets)
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(REPO / "guest/private-network.rs"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "postgres_manifest": POSTGRES,
        "state_root": str(root),
    }
    identities, clean = [], False

    def checked(label):
        report["checks"].append(label)
        print("PASS:", label, flush=True)

    def cli(*argv):
        result = subprocess.run(
            [str(session.cell), "--socket", str(session.socket_path), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=300,
            env=session.environment,
        )
        if result.returncode:
            raise AssertionError(f"cell {argv}: {result.stdout}\n{result.stderr}")
        return result.stdout

    def ready(name):
        def inspect():
            instance = session.inspect(name)
            if instance["observed"]["kind"] == "failed":
                raise AssertionError(instance)
            return instance if instance["observed"]["kind"] == "running" else None

        return session.wait(inspect, timeout=30)

    def run(name, image, *options, argv=(), egress="none"):
        cli(
            "run",
            "-d",
            "--name",
            name,
            "--memory-mib",
            "256",
            "--writable-mib",
            "128",
            "--egress",
            egress,
            *options,
            image,
            "--",
            *argv,
        )
        instance = ready(name)
        directory = root / "attempts" / instance["attempt"]
        status = json.loads((directory / "status.json").read_bytes())
        identities.extend([status["supervisor"], status["vmm"]["process"]])
        if (directory / "network.json").exists():
            lease = json.loads((directory / "network.json").read_bytes())
            identities.extend(p for key in ("dns", "gateway") if (p := lease.get(key)))
        return instance

    def probe(name, mode, address, expected=0):
        return session.command(
            "exec", name, "--", "/app/private-network", mode, address, expected=expected
        )

    def fetch_api(port):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            connection.request("GET", "/query")
            response = connection.getresponse()
            return response.status, response.read().decode()
        finally:
            connection.close()

    try:
        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=0")
        assert {
            v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
        } == {"lo"}
        index = json.loads((args.postgres_layout / "index.json").read_bytes())
        assert index["manifests"][0]["digest"] == POSTGRES
        session.start()
        assert (
            "private_networks"
            in json.loads(session.command("node", "inspect"))["capabilities"]
        )
        request = str(uuid.uuid4())
        network = json.loads(
            cli(
                "network",
                "create",
                "app",
                "--service",
                "db:5432",
                "--service",
                "db:5433",
                "--service",
                "web:8080",
                "--request-id",
                request,
            )
        )
        assert (
            json.loads(
                cli(
                    "network",
                    "create",
                    "app",
                    "--service",
                    "db:5432",
                    "--service",
                    "db:5433",
                    "--service",
                    "web:8080",
                    "--request-id",
                    request,
                )
            )
            == network
        )
        assert json.loads(cli("network", "inspect", "app")) == {
            "network": network,
            "members": [],
        }
        assert json.loads(cli("network", "ls")) == [network]
        vip = network["services"][0]["address"]
        checked("network_catalogue_and_create_replay")
        cli("image", "import", args.layout, "--name", "api")
        cli("image", "import", args.postgres_layout, "--name", "postgres")
        if args.fault_injection:
            from test_egress_faults import kill

            faults = root / "faults"
            faults.mkdir(mode=0o700)
            for point in (
                "network_namespace",
                "network_instance_policy",
                "network_gateway_ready",
            ):
                flag = faults / point
                flag.touch(mode=0o600)
                name = point.replace("_", "-")
                with (args.report_dir / f"{name}.log").open("wb") as log:
                    client = subprocess.Popen(
                        [
                            str(session.cell),
                            "--socket",
                            str(session.socket_path),
                            "run",
                            "-d",
                            "--name",
                            name,
                            "--network",
                            "app",
                            "--egress",
                            "none",
                            "--memory-mib",
                            "256",
                            "--writable-mib",
                            "64",
                            "--entrypoint",
                            "/bin/sleep",
                            "api",
                            "--",
                            "3600",
                        ],
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        env=session.environment,
                    )
                    try:
                        session.wait(
                            lambda: flag.with_suffix(".reached").exists(), timeout=15
                        )
                        reached = json.loads(flag.with_suffix(".reached").read_bytes())
                        directory = root / "attempts" / reached["attempt"]
                        lease = json.loads((directory / "network.json").read_bytes())
                        owned = [
                            lease["supervisor"],
                            *[p for key in ("dns", "gateway") if (p := lease.get(key))],
                        ]
                        snapshot = json.loads((directory / "status.json").read_bytes())
                        assert snapshot["vmm"]["kind"] == "not_started"
                        kill(reached["process"])
                        flag.unlink()
                        session.command("stop", name)
                        session.command("rm", name)
                        session.wait(
                            lambda: all(not process(identity) for identity in owned)
                        )
                        with socket.socket(socket.AF_UNIX) as reservation:
                            reservation.bind("\0" + f"cell-egress-slot-{lease['slot']}")
                        report.setdefault("failed_setup", []).append(
                            {"checkpoint": point, "snapshot": snapshot, "lease": lease}
                        )
                        checked(
                            point + "_crash_releases_helpers_namespace_and_reservation"
                        )
                    finally:
                        flag.unlink(missing_ok=True)
                        client.wait(timeout=10)
        source = next(
            p
            for p in root.glob("images/*/prepared.json")
            if json.loads(p.read_bytes())["argv"] == ["/bin/echo", "works"]
        )
        old = root / "legacy-fixture"
        shutil.copytree(source.parent, old, copy_function=os.link)
        metadata = json.loads(source.read_bytes())
        metadata["guest_protocol_version"] -= 1
        (old / "prepared.json").unlink()
        (old / "prepared.json").write_text(json.dumps(metadata))
        before = json.loads(session.command("ps", "--json"))
        attempts = set((root / "attempts").glob("*"))
        incompatible = session.execute(
            "run",
            "-d",
            "--name",
            "unsupported",
            "--egress",
            "none",
            "--network",
            "app",
            "--prepared",
            old / "prepared.json",
            expected=1,
        )
        assert "does not support private networking" in incompatible.stderr
        assert json.loads(session.command("ps", "--json")) == before
        assert set((root / "attempts").glob("*")) == attempts
        checked(
            "missing_guest_capability_rejected_before_instance_and_attempt_allocation"
        )
        assert (
            session.command(
                "run", "--egress", "none", "--prepared", old / "prepared.json"
            )
            == "works\n"
        )
        checked("legacy_prepared_metadata_remains_runnable_without_private_attachment")
        legacy = run("isolated", "api", "--entrypoint", "/bin/sleep", argv=("3600",))
        config = json.loads(
            (root / "attempts" / legacy["attempt"] / "vm/config.json").read_bytes()
        )
        assert "network-interfaces" not in config
        checked("legacy_isolated_vm_has_no_nic")
        db = run(
            "db",
            "postgres",
            "--network",
            "app",
            "--private-service",
            "db:5432",
            "--readiness-file",
            "/var/lib/postgresql/data/.cell-ready",
            "-e",
            "POSTGRES_USER=cell",
            "-e",
            "POSTGRES_DB=cell",
            "-e",
            "POSTGRES_HOST_AUTH_METHOD=trust",
            "--entrypoint",
            "/bin/sh",
            argv=(
                "-c",
                "mkdir -p /dev/shm; chmod 1777 /dev/shm; exec /usr/local/bin/docker-entrypoint.sh postgres",
            ),
        )
        session.wait(
            lambda: (
                "database system is ready to accept connections"
                in session.command("logs", "db")
            ),
            timeout=30,
        )
        port = unused_port()
        api = run(
            "api",
            "api",
            "--network",
            "app",
            "--allow-service",
            "db:5432",
            "--allow-service",
            "web:8080",
            "-p",
            f"{port}:8080",
            "--entrypoint",
            "/app/private-network",
            argv=("serve", "db:5432"),
        )
        assert probe("api", "resolve", "db:5432").strip() == vip
        probe("api", "query", f"{vip}:5432", expected=1)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.cell-ready"
        )
        session.wait(lambda: session.inspect("db")["observed"].get("application_ready"))
        session.wait(lambda: fetch_api(port) == (200, "cell-private\n"), timeout=30)
        rows = session.command(
            "exec",
            "db",
            "--",
            "psql",
            "-U",
            "cell",
            "-At",
            "-c",
            "SELECT id FROM records",
        )
        assert rows == "cell-private\n"
        report["http_response"] = fetch_api(port)
        report["sql_rows"] = rows
        assert db["spec"].get("published_ports", []) == []
        report["instances"] = {"api": api["id"], "db": db["id"]}
        report["service_address"] = vip
        checked(
            "http_api_writes_and_reads_postgres_by_service_name_without_internet_or_db_publication"
        )
        session.command(
            "exec", "db", "--", "/bin/rm", "/var/lib/postgresql/data/.cell-ready"
        )
        session.wait(
            lambda: not session.inspect("db")["observed"].get("application_ready")
        )
        probe("api", "query", f"{vip}:5432", expected=1)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.cell-ready"
        )
        session.wait(lambda: session.inspect("db")["observed"].get("application_ready"))
        assert fetch_api(port) == (200, "cell-private\n")
        checked("configured_readiness_withdraws_and_restores_new_private_connections")
        assert probe("api", "query", f"{vip}:5432") == "cell-private\n"
        probe("api", "query", f"{vip}:5433", expected=1)
        connection = session.send(
            "/v1/private/connect",
            {
                "instance": api["id"],
                "attempt": api["attempt"],
                "address": vip,
                "port": 5433,
            },
        )
        try:
            denied = connection.getresponse()
            assert denied.status == 409 and b"access denied" in denied.read()
        finally:
            connection.close()
        checked("direct_service_address_obeys_destination_port_policy")
        run(
            "outsider",
            "api",
            "--network",
            "app",
            "--entrypoint",
            "/bin/sleep",
            argv=("3600",),
        )
        probe("outsider", "resolve", "db:5432", expected=1)
        probe("outsider", "query", f"{vip}:5432", expected=1)
        probe("isolated", "query", f"{vip}:5432", expected=1)
        checked("network_membership_and_known_service_address_do_not_grant_access")
        other = json.loads(
            session.command("network", "create", "other", "--service", "db:5432")
        )
        run(
            "other",
            "api",
            "--network",
            "other",
            "--allow-service",
            "db:5432",
            "--entrypoint",
            "/bin/sleep",
            argv=("3600",),
        )
        assert (
            probe("other", "resolve", "db:5432").strip()
            == other["services"][0]["address"]
        )
        probe("other", "query", f"{vip}:5432", expected=1)
        checked("same_service_name_in_another_network_cannot_reach_this_backend")
        for address in (
            "1.1.1.1:80",
            "169.254.169.254:80",
            "10.0.0.1:80",
            "172.30.0.1:22",
        ):
            probe("api", "connect", address, expected=1)
        assert "default" not in session.command(
            "exec", "api", "--", "/bin/busybox", "ip", "route"
        )
        checked("private_only_routes_block_internet_metadata_and_host_management")
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "link",
            "set",
            "eth0",
            "address",
            "02:fc:00:00:00:03",
        )
        probe("api", "query", f"{vip}:5432", expected=1)
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "link",
            "set",
            "eth0",
            "address",
            "02:fc:00:00:00:02",
        )
        assert fetch_api(port) == (200, "cell-private\n")
        checked("spoofed_source_mac_is_blocked_and_management_still_works")
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "addr",
            "del",
            "172.30.0.2/30",
            "dev",
            "eth0",
        )
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "addr",
            "add",
            "172.30.0.6/29",
            "dev",
            "eth0",
        )
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "route",
            "replace",
            "198.19.0.0/16",
            "via",
            "172.30.0.1",
            "dev",
            "eth0",
        )
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "arp",
            "-i",
            "eth0",
            "-s",
            "172.30.0.1",
            "02:fc:00:00:00:01",
        )
        probe("api", "query", f"{vip}:5432", expected=1)
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "addr",
            "del",
            "172.30.0.6/29",
            "dev",
            "eth0",
        )
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "addr",
            "add",
            "172.30.0.2/30",
            "dev",
            "eth0",
        )
        session.command(
            "exec",
            "api",
            "--",
            "/bin/busybox",
            "ip",
            "route",
            "replace",
            "198.19.0.0/16",
            "via",
            "172.30.0.1",
            "dev",
            "eth0",
        )
        supervisor = json.loads(
            (root / "attempts" / api["attempt"] / "status.json").read_bytes()
        )["supervisor"]
        for counter in ("source_ip", "source_mac"):
            result = json.loads(
                command(
                    "nsenter",
                    f"--net=/proc/{supervisor['pid']}/ns/net",
                    "nft",
                    "-j",
                    "list",
                    "counter",
                    "netdev",
                    "cell_guest",
                    counter,
                )
            )
            report.setdefault("source_counters", {})[counter] = result
            assert any(
                v.get("counter", {}).get("packets", 0) > 0 for v in result["nftables"]
            ), result
        assert fetch_api(port) == (200, "cell-private\n")
        checked("source_ip_and_mac_drops_have_packet_counter_evidence")
        session.command("network", "rm", "app", expected=1)
        session.command("stop", "db")
        probe("api", "query", f"{vip}:5432", expected=1)
        checked("stopped_backend_is_ineligible_and_in_use_network_removal_is_refused")
        session.command("start", "db")
        restarted = ready("db")
        new_status = json.loads(
            (root / "attempts" / restarted["attempt"] / "status.json").read_bytes()
        )
        new_lease = json.loads(
            (root / "attempts" / restarted["attempt"] / "network.json").read_bytes()
        )
        identities.extend(
            [
                new_status["supervisor"],
                new_status["vmm"]["process"],
                new_lease["dns"],
                new_lease["gateway"],
            ]
        )
        session.wait(lambda: fetch_api(port) == (200, "cell-private\n"), timeout=30)
        assert probe("api", "resolve", "db:5432").strip() == vip
        checked(
            "backend_attempt_replacement_preserves_service_address_and_restores_sql_connections"
        )
        members = json.loads(cli("network", "inspect", "app"))["members"]
        assert any(m["instance"] == api["id"] and m["active"] for m in members)
        assert any(m["instance"] == restarted["id"] and m["ready"] for m in members)
        caller = next(m for m in members if m["instance"] == api["id"])
        assert caller["connections"][0]["ready_backends"] == [restarted["id"]]
        assert caller["connections"][0]["denial"] is None
        assert (
            next(m for m in members if m["name"] == "outsider")["denial"]
            == "no_service_permission"
        )
        checked("network_inspection_reports_membership_permissions_and_ready_backends")

        session.crash_daemon()
        assert all(process(identity) for identity in identities[-4:])
        assert fetch_api(port)[0] == 503
        session.start()
        session.wait(lambda: fetch_api(port) == (200, "cell-private\n"), timeout=30)
        assert session.inspect("api")["attempt"] == api["attempt"]
        assert session.inspect("db")["attempt"] == restarted["attempt"]
        assert probe("api", "resolve", "db:5432").strip() == vip
        checked(
            "daemon_restart_adopts_live_attachments_without_changing_attempts_or_dns"
        )

        session.command("stop", "api")
        session.command("start", "api")
        new_api = ready("api")
        assert new_api["attempt"] != api["attempt"]
        assert new_api["spec"]["private_network"] == api["spec"]["private_network"]
        connection = session.send(
            "/v1/private/connect",
            {
                "instance": api["id"],
                "attempt": api["attempt"],
                "address": vip,
                "port": 5432,
            },
        )
        try:
            response = connection.getresponse()
            assert response.status == 409, response.read()
        finally:
            connection.close()
        session.wait(lambda: fetch_api(port) == (200, "cell-private\n"), timeout=30)
        checked(
            "retained_caller_restart_preserves_permissions_and_rejects_the_old_attempt"
        )
        assert probe("api", "saturate", "db:5432").strip() == (
            "saturated-and-recovered: cell-private"
        )
        checked("saturated_private_connections_recover_after_clients_close")

        # Both service replacement and finite jobs consume the same attachment contract.
        manifest = root / "client.toml"
        definition = (
            'name = "private-client"\nkind = "service"\nimage = "api"\n'
            'entrypoint = "/app/private-network"\ncommand = ["serve", "db:5432"]\negress = "none"\n'
            'readiness = { kind = "http", port = 8080, path = "/query" }\n'
            '[resources]\ncpu = 1\nmemory = "256MiB"\nwritable = "64MiB"\n'
            f'[private_network]\nnetwork = "{network["id"]}"\nprovide = ["web:8080"]\nallow = ["db:5432"]\n'
        )
        manifest.write_text(definition)
        deployment = str(uuid.uuid4())
        first = json.loads(
            cli("deploy", manifest, "--json", "--request-id", deployment)
        )
        repeated = json.loads(
            cli("deploy", manifest, "--json", "--request-id", deployment)
        )
        assert repeated["workload"]["id"] == first["workload"]["id"]

        def declared():
            value = json.loads(cli("workload", "inspect", "private-client"))
            instance = value["instance"]
            return (
                instance
                if instance and instance["observed"]["kind"] == "running"
                else None
            )

        client = session.wait(declared, timeout=30)
        assert probe(client["id"], "query", "db:5432") == "cell-private\n"
        assert probe("api", "http", "web:8080") == "cell-private\n"
        # Change the template to replace a replica through normal reconciliation.
        manifest.write_text(
            definition.replace('memory = "256MiB"', 'memory = "257MiB"')
        )
        cli("deploy", manifest, "--json")
        replacement_client = session.wait(
            lambda: (
                value
                if (value := declared()) and value["attempt"] != client["attempt"]
                else None
            ),
            timeout=30,
        )
        assert probe(replacement_client["id"], "query", "db:5432") == "cell-private\n"
        assert probe("api", "http", "web:8080") == "cell-private\n"
        session.command("workload", "rm", "private-client")
        manifest.write_text(
            definition.replace('kind = "service"', 'kind = "job"')
            .replace(
                'readiness = { kind = "http", port = 8080, path = "/query" }\n', ""
            )
            .replace('provide = ["web:8080"]\n', "")
            .replace(
                'entrypoint = "/app/private-network"\ncommand = ["serve", "db:5432"]',
                'entrypoint = "/app/private-network"\ncommand = ["query", "db:5432"]',
            )
        )
        cli("deploy", manifest, "--json")
        finished = json.loads(
            session.command("workload", "wait", "private-client", "--json")
        )
        assert finished["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        session.command("workload", "rm", "private-client")
        checked(
            "declarative_replay_replica_replacement_and_jobs_preserve_private_intent"
        )
        command("ip", "link", "add", "wan0", "type", "dummy")
        command("ip", "addr", "add", "192.0.2.1/24", "dev", "wan0")
        command("ip", "link", "set", "wan0", "up")
        command("ip", "route", "add", "default", "via", "192.0.2.254")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
        run(
            "public-private",
            "api",
            "--network",
            "app",
            "--allow-service",
            "db:5432",
            "--entrypoint",
            "/bin/sleep",
            argv=("3600",),
            egress="public",
        )
        assert probe("public-private", "query", "db:5432") == "cell-private\n"
        checked("private_services_also_work_with_explicit_public_egress")
        session.command("stop", "public-private")
        session.command("rm", "public-private")
        command("ip", "link", "del", "wan0")
        for instance in json.loads(session.command("ps", "--json")):
            session.command("stop", instance["id"])
            session.command("rm", instance["id"])
        session.command("network", "rm", "app")
        session.command("network", "rm", "other")
        replacement = json.loads(
            session.command("network", "create", "app", "--service", "db:5432")
        )
        assert replacement["id"] != network["id"]
        assert replacement["services"][0]["address"] != vip
        session.command("network", "rm", "app")
        session.wait(lambda: all(not process(identity) for identity in identities))
        assert {
            v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
        } == {"lo"}
        assert command("nft", "list", "tables").strip() == ""
        checked(
            "stop_and_remove_reap_processes_and_release_network_resources_without_address_reuse"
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
            report["result"] = "diagnostic_pass" if clean else "failed"
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
    print(f"PASS: {len(report['checks'])} private-network checks", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets",
        type=Path,
        default=REPO / ".artifacts/private-network/assets/builder.json",
    )
    parser.add_argument(
        "--layout", type=Path, default=REPO / ".artifacts/private-network/api-oci"
    )
    parser.add_argument(
        "--postgres-layout",
        type=Path,
        default=REPO / ".artifacts/private-network/postgres-oci",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument(
        "--fault-injection",
        action="store_true",
        help="require a fault-injection binary and exercise setup crashes",
    )
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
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
                str(args.cell.resolve()),
                "--assets",
                str(args.assets.resolve()),
                "--layout",
                str(args.layout.resolve()),
                "--postgres-layout",
                str(args.postgres_layout.resolve()),
                "--report-dir",
                str(args.report_dir),
                *(["--fault-injection"] if args.fault_injection else []),
            ],
            env=dict(
                os.environ, CELL_PRIVATE_HOST_NETNS=os.readlink("/proc/self/ns/net")
            ),
        ).returncode
    lab(args)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
