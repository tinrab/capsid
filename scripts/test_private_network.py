#!/usr/bin/env python3
"""Exercise private DNS, TCP authorization, PostgreSQL, and cleanup in real VMs."""

import argparse
import http.client
import json
import os
import socket
import subprocess
import threading
import uuid

from acceptance_arguments import POSTGRES_LAYOUT, PRIVATE_LAYOUT, suite_parser
from acceptance_http import unused_port
from acceptance_network import (
    POSTGRES,
    command,
    frame,
    host_namespace,
    namespaced,
    receive,
)
from acceptance_process import kill, process
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from guest_images import digest
from host_prerequisites import jailed


def lab(args):
    original = host_namespace()
    if not original or original == os.readlink("/proc/self/ns/net"):
        raise RuntimeError("private-network acceptance requires a disposable namespace")
    with suite(
        args,
        "capsid-pn-",
        postgres_manifest=POSTGRES,
        jailed=jailed(),
    ) as report:
        root = report.root
        report.update(
            probe_sha256=digest(REPO / "guest/private-network.rs"),
            guest_assets=json.loads(args.assets.read_bytes()),
        )
        session = CliSession(args.capsid, root, report.directory, args.assets)
        report.defer(session.stop_daemon)

        @report.defer
        def remove_instances():
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in session.json("ps"):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])

        identities = []

        def cli(*argv):
            return session.command(*argv, timeout=300)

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
            identities.extend([status["supervisor"], status["runtime"]["process"]])
            if (directory / "network.json").exists():
                lease = json.loads((directory / "network.json").read_bytes())
                identities.extend(
                    p for key in ("dns", "gateway") if (p := lease.get(key))
                )
            return instance

        def probe(name, mode, address, *arguments, expected=0):
            return session.command(
                "exec",
                name,
                "--",
                "/app/private-network",
                mode,
                address,
                *arguments,
                expected=expected,
            )

        # Whether the backend at ADDRESS answers NAME with any HTTP response; the
        # gate below has no database, so it answers 503.
        def answered(name, address):
            result = session.execute(
                "exec",
                name,
                "--",
                "/app/private-network",
                "http",
                address,
                expected=None,
            )
            return "HTTP/1.1 " in result.stdout + result.stderr

        def fetch_api(port):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            try:
                connection.request("GET", "/query")
                response = connection.getresponse()
                return response.status, response.read().decode()
            finally:
                connection.close()

        # Asks the worker's gateway directly, as the attempt of INSTANCE.
        def accepts(instance, port):
            with socket.socket(socket.AF_UNIX) as stream:
                stream.settimeout(10)
                stream.connect(str(root / "private.sock"))
                source = {
                    "instance": instance["id"],
                    "attempt": instance["attempt"],
                    "address": vip,
                    "port": port,
                }
                frame(stream, source)
                try:
                    return receive(stream)["accepted"]
                except ConnectionError:
                    return False

        command("ip", "link", "set", "lo", "up")
        command("sysctl", "-q", "-w", "net.ipv4.ip_forward=0")
        assert {
            v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
        } == {"lo"}
        index = json.loads((args.postgres_layout / "index.json").read_bytes())
        assert index["manifests"][0]["digest"] == POSTGRES
        session.start()
        assert "private_networks" in session.json("node", "inspect")["capabilities"]
        request = str(uuid.uuid4())
        network = session.json(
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
            timeout=300,
        )
        assert (
            session.json(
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
                timeout=300,
            )
            == network
        )
        assert session.json("network", "inspect", "app", timeout=300) == {
            "network": network,
            "members": [],
        }
        assert session.json("network", "ls", timeout=300) == [network]
        vip = network["services"][0]["address"]
        report.check("network_catalogue_and_create_replay")
        cli("image", "import", args.layout, "--name", "api")
        cli("image", "import", args.postgres_layout, "--name", "postgres")
        if args.fault_injection:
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
                with (report.directory / f"{name}.log").open("wb") as log:
                    client = subprocess.Popen(
                        [
                            str(session.capsid),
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
                            *[
                                p
                                for key in ("dns", "gateway", "uplink_helper")
                                if (p := lease.get(key))
                            ],
                        ]
                        snapshot = json.loads((directory / "status.json").read_bytes())
                        assert snapshot["runtime"]["kind"] == "not_started"
                        assert kill(reached["process"])
                        flag.unlink()
                        session.command("stop", name)
                        session.command("rm", name)
                        session.wait(
                            lambda: all(not process(identity) for identity in owned)
                        )
                        # A confined attempt reserves nothing on the node.
                        if jailed():
                            with socket.socket(socket.AF_UNIX) as reservation:
                                reservation.bind(
                                    "\0" + f"capsid-egress-slot-{lease['slot']}"
                                )
                        report.setdefault("failed_setup", []).append(
                            {"checkpoint": point, "snapshot": snapshot, "lease": lease}
                        )
                        report.check(
                            point + "_crash_releases_helpers_namespace_and_reservation"
                        )
                    finally:
                        flag.unlink(missing_ok=True)
                        client.wait(timeout=10)
        isolated = run("isolated", "api", "--entrypoint", "/bin/sleep", argv=("3600",))
        config = json.loads(
            (
                root / "jails/firecracker" / isolated["attempt"] / "root"
                if jailed()
                else root / "attempts" / isolated["attempt"] / "vm"
            )
            .joinpath("config.json")
            .read_bytes()
        )
        assert "network-interfaces" not in config
        report.check("isolated_vm_has_no_nic")
        db = run(
            "db",
            "postgres",
            "--network",
            "app",
            "--private-service",
            "db:5432",
            "--readiness-file",
            "/var/lib/postgresql/data/.capsid-ready",
            "-e",
            "POSTGRES_USER=capsid",
            "-e",
            "POSTGRES_DB=capsid",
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
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.capsid-ready"
        )
        session.wait(lambda: session.inspect("db")["observed"].get("application_ready"))
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        rows = session.command(
            "exec",
            "db",
            "--",
            "psql",
            "-U",
            "capsid",
            "-At",
            "-c",
            "SELECT id FROM records",
        )
        assert rows == "capsid-private\n"
        report["http_response"] = fetch_api(port)
        report["sql_rows"] = rows
        assert db["spec"].get("published_ports", []) == []
        report["instances"] = {"api": api["id"], "db": db["id"]}
        report["service_address"] = vip
        report.check(
            "http_api_writes_and_reads_postgres_by_service_name_without_internet_or_db_publication"
        )
        session.command(
            "exec", "db", "--", "/bin/rm", "/var/lib/postgresql/data/.capsid-ready"
        )
        session.wait(
            lambda: not session.inspect("db")["observed"].get("application_ready")
        )
        probe("api", "query", f"{vip}:5432", expected=1)
        session.command(
            "exec", "db", "--", "/bin/touch", "/var/lib/postgresql/data/.capsid-ready"
        )
        session.wait(lambda: session.inspect("db")["observed"].get("application_ready"))
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        report.check(
            "configured_readiness_withdraws_and_restores_new_private_connections"
        )
        assert probe("api", "query", f"{vip}:5432") == "capsid-private\n"
        probe("api", "query", f"{vip}:5433", expected=1)
        assert accepts(api, 5432) and not accepts(api, 5433)
        report.check("direct_service_address_obeys_destination_port_policy")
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
        report.check("network_membership_and_known_service_address_do_not_grant_access")
        other = session.json("network", "create", "other", "--service", "db:5432")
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
        report.check("same_service_name_in_another_network_cannot_reach_this_backend")
        session.json("network", "create", "rules", "--service", "gate:8080")
        run(
            "gate",
            "api",
            "--network",
            "rules",
            "--private-service",
            "gate:8080",
            "--allow-caller",
            "instance/allowed",
            "--entrypoint",
            "/app/private-network",
            argv=("serve", "db:5432"),
        )
        for name in ("allowed", "refused"):
            run(
                name,
                "api",
                "--network",
                "rules",
                "--allow-service",
                "gate:8080",
                "--entrypoint",
                "/bin/sleep",
                argv=("3600",),
            )
        assert answered("allowed", "gate:8080")
        assert not answered("refused", "gate:8080")
        members = session.json("network", "inspect", "rules")["members"]
        refused = next(m for m in members if m["name"] == "refused")
        assert refused["connections"][0]["denial"] == "not_a_caller", refused
        session.command(
            "run",
            "--name",
            "bad",
            "--network",
            "rules",
            "--allow-caller",
            "instance/allowed",
            "api",
            expected=FAILURE,
        )
        report.check("a_backend_admits_only_the_callers_it_lists")
        # The test VM has 8 CPUs; free these before the HTTP rule instances.
        for name in ("gate", "allowed", "refused"):
            cli("stop", name)
            cli("rm", name)

        cli("network", "create", "filtered", "--service", "api:8080")
        run(
            "reflector",
            "api",
            "--network",
            "filtered",
            "--private-service",
            "api:8080",
            "--http-rule",
            "api:8080 GET /v1/*",
            "--http-rule",
            "api:8080 /admin/* instance/trusted",
            "--entrypoint",
            "/app/private-network",
            argv=("reflect",),
        )
        for name in ("client", "trusted"):
            run(
                name,
                "api",
                "--network",
                "filtered",
                "--allow-service",
                "api:8080",
                "--entrypoint",
                "/bin/sleep",
                argv=("3600",),
            )

        def request(name, method, path):
            return session.command(
                "exec",
                name,
                "--",
                "/app/private-network",
                "request",
                method,
                "api:8080",
                path,
            ).strip()

        # The backend sees the normalized path and the caller its host
        # named, never the forged header the caller sent.
        assert request("client", "GET", "/v1/orders") == (
            "200 GET /v1/orders instance/client"
        )
        assert request("client", "GET", "/v1/%7Euser") == (
            "200 GET /v1/~user instance/client"
        )
        assert request("client", "POST", "/v1/orders").startswith("403 ")
        assert request("client", "GET", "/admin/users").startswith("403 ")
        assert request("trusted", "DELETE", "/admin/users") == (
            "200 DELETE /admin/users instance/trusted"
        )
        for path in ("/v1/%2e%2e/admin", "/v1//x", "/v1/%2fadmin"):
            assert request("client", "GET", path).startswith("400 "), path
        report.check("http_rules_admit_by_path_method_and_caller_and_name_the_caller")
        for name in ("reflector", "client", "trusted"):
            cli("stop", name)
            cli("rm", name)
        cli("network", "rm", "filtered")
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
        report.check("private_only_routes_block_internet_metadata_and_host_management")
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
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        report.check("spoofed_source_mac_is_blocked_and_management_still_works")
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
                    "capsid_guest",
                    counter,
                )
            )
            report.setdefault("source_counters", {})[counter] = result
            assert any(
                v.get("counter", {}).get("packets", 0) > 0 for v in result["nftables"]
            ), result
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        report.check("source_ip_and_mac_drops_have_packet_counter_evidence")
        session.command("network", "rm", "app", expected=FAILURE)
        session.command("stop", "db")
        probe("api", "query", f"{vip}:5432", expected=1)
        report.check(
            "stopped_backend_is_ineligible_and_in_use_network_removal_is_refused"
        )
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
                new_status["runtime"]["process"],
                new_lease["dns"],
                new_lease["gateway"],
            ]
        )
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        assert probe("api", "resolve", "db:5432").strip() == vip
        report.check(
            "backend_attempt_replacement_preserves_service_address_and_restores_sql_connections"
        )
        members = session.json("network", "inspect", "app", timeout=300)["members"]
        assert any(m["instance"] == api["id"] and m["active"] for m in members)
        assert any(m["instance"] == restarted["id"] and m["ready"] for m in members)
        caller = next(m for m in members if m["instance"] == api["id"])
        assert caller["connections"][0]["ready_backends"] == [restarted["id"]]
        assert caller["connections"][0]["denial"] is None
        assert (
            next(m for m in members if m["name"] == "outsider")["denial"]
            == "no_service_permission"
        )
        report.check(
            "network_inspection_reports_membership_permissions_and_ready_backends"
        )

        session.crash_daemon()
        assert all(process(identity) for identity in identities[-4:])
        assert fetch_api(port)[0] == 503
        session.start()
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        assert session.inspect("api")["attempt"] == api["attempt"]
        assert session.inspect("db")["attempt"] == restarted["attempt"]
        assert probe("api", "resolve", "db:5432").strip() == vip
        report.check(
            "daemon_restart_adopts_live_attachments_without_changing_attempts_or_dns"
        )

        session.command("stop", "api")
        session.command("start", "api")
        new_api = ready("api")
        assert new_api["attempt"] != api["attempt"]
        assert new_api["spec"]["private_network"] == api["spec"]["private_network"]
        assert not accepts(api, 5432)
        session.wait(lambda: fetch_api(port) == (200, "capsid-private\n"), timeout=30)
        report.check(
            "retained_caller_restart_preserves_permissions_and_rejects_the_old_attempt"
        )
        assert probe(
            "api",
            "saturate",
            "db:5432",
            str(session.json("limits")["connections_per_replica"]),
        ).strip() == ("saturated-and-recovered: capsid-private")
        report.check("saturated_private_connections_recover_after_clients_close")

        # Both service replacement and finite jobs consume the same attachment contract.
        manifest = root / "client.toml"
        definition = (
            'name = "private-client"\nkind = "service"\nimage = "api"\n'
            'entrypoint = "/app/private-network"\nargv = ["serve", "db:5432"]\negress = "none"\n'
            'readiness = { kind = "http", port = 8080, path = "/query" }\n'
            "[resources]\nvcpus = 1\nmemory_mib = 256\nwritable_mib = 64\n"
            f'[private_network]\nnetwork = "{network["id"]}"\nprovide = ["web:8080"]\nallow = ["db:5432"]\n'
        )
        manifest.write_text(definition)
        deployment = str(uuid.uuid4())
        first = session.json(
            "deploy", manifest, "--request-id", deployment, timeout=300
        )
        repeated = session.json(
            "deploy", manifest, "--request-id", deployment, timeout=300
        )
        assert repeated["workload"]["id"] == first["workload"]["id"]

        def declared():
            value = session.json("workload", "inspect", "private-client", timeout=300)
            instance = value["instance"]
            return (
                instance
                if instance and instance["observed"]["kind"] == "running"
                else None
            )

        client = session.wait(declared, timeout=30)
        assert probe(client["id"], "query", "db:5432") == "capsid-private\n"
        assert probe("api", "http", "web:8080") == "capsid-private\n"
        # Change the service spec to replace a replica through normal reconciliation.
        manifest.write_text(definition.replace("memory_mib = 256", "memory_mib = 257"))
        cli("--json", "deploy", manifest)
        replacement_client = session.wait(
            lambda: (
                value
                if (value := declared()) and value["attempt"] != client["attempt"]
                else None
            ),
            timeout=30,
        )
        assert probe(replacement_client["id"], "query", "db:5432") == "capsid-private\n"
        assert probe("api", "http", "web:8080") == "capsid-private\n"
        session.command("workload", "rm", "private-client")
        manifest.write_text(
            definition.replace('kind = "service"', 'kind = "job"')
            .replace(
                'readiness = { kind = "http", port = 8080, path = "/query" }\n', ""
            )
            .replace('provide = ["web:8080"]\n', "")
            .replace(
                'entrypoint = "/app/private-network"\nargv = ["serve", "db:5432"]',
                'entrypoint = "/app/private-network"\nargv = ["query", "db:5432"]',
            )
        )
        cli("--json", "deploy", manifest)
        finished = session.json("workload", "wait", "private-client")
        assert finished["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        session.command("workload", "rm", "private-client")
        report.check(
            "declarative_replay_replica_replacement_and_jobs_preserve_private_intent"
        )

        named = session.json(
            "network",
            "create",
            "named",
            "--service",
            "echo:8080",
            "--ordinals",
            "echo=2",
        )
        ordinals = named["services"][0]["ordinals"]
        assert len(ordinals) == 2, named
        manifest = root / "named.toml"
        manifest.write_text(
            'name = "named"\nkind = "service"\nimage = "api"\nreplicas = 2\n'
            'entrypoint = "/app/private-network"\nargv = ["echo", "CAPSID_REPLICA_ORDINAL"]\n'
            'egress = "none"\nreadiness = { kind = "http", port = 8080, path = "/query" }\n'
            "[resources]\nvcpus = 1\nmemory_mib = 128\nwritable_mib = 32\n"
            f'[private_network]\nnetwork = "{named["id"]}"\n'
            'provide = ["echo:8080"]\nallow = ["echo:8080"]\n'
        )
        manifest.write_text(
            manifest.read_text().replace(
                'egress = "none"\n', 'egress = "none"\nevents = ["workload"]\n'
            )
        )
        replicas = session.json("deploy", manifest, timeout=300)["replicas"]
        caller = replicas[0]["instance"]["id"]
        for ordinal, address in enumerate(ordinals):
            assert probe(caller, "resolve", f"{ordinal}.echo:8080").strip() == address
            for _ in range(4):
                answer = probe(caller, "http", f"{ordinal}.echo:8080")
                assert answer == f"{ordinal}\n", answer
        answers = {probe(caller, "http", "echo:8080") for _ in range(16)}
        assert answers == {"0\n", "1\n"}, answers
        report.check("an_ordinal_name_reaches_only_the_replica_with_that_ordinal")

        def api(path):
            status, _, body = probe(caller, "api", path).partition(" ")
            return int(status), json.loads(body or "null")

        assert probe(caller, "srv", "_echo._tcp.echo").split("\n")[:2] == [
            "0.echo 8080",
            "1.echo 8080",
        ]
        status, view = api("/services/echo")
        assert status == 200, view
        assert view["address"] == named["services"][0]["address"], view
        assert (view["ports"], view["ready"]) == ([8080], 2), view
        assert [o["ready"] for o in view["ordinals"]] == [True, True], view
        assert api("/services/absent")[0] == 404
        status, page = api("/events?kinds=workload,instance")
        assert status == 200, page
        assert page["events"], page
        assert {event["kind"] for event in page["events"]} == {"workload"}, page
        # A read past the end waits for the next commit; scaling down to one
        # replica changes the ready set the waiting caller sees.
        waiting = {}

        def follow():
            waiting["reply"] = api(
                f"/services/echo?after={view['version']}&wait_ms=30000"
            )

        follower = threading.Thread(target=follow)
        follower.start()
        session.command("scale", "named", "--replicas", "1", timeout=300)
        follower.join(timeout=60)
        status, changed = waiting["reply"]
        assert status == 200, changed
        assert changed["version"] != view["version"], changed
        assert changed["ready"] == 1, changed
        report.check("a_guest_discovers_its_services_and_reads_its_projects_events")
        session.command("workload", "rm", "named", timeout=300)
        session.command("network", "rm", "named")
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
        assert probe("public-private", "query", "db:5432") == "capsid-private\n"
        report.check("private_services_also_work_with_explicit_public_egress")
        session.command("stop", "public-private")
        session.command("rm", "public-private")
        command("ip", "link", "del", "wan0")

        # A network in a project below imports the shared `db` and reaches it
        # at an address of its own; `web` stays unshared.
        session.command("project", "create", "default/below")
        below = ["--project", "default/below"]
        session.command("image", "share", "api", "--with", "subtree")
        session.command(
            "network", "share", "app", "--service", "db", "--with", "subtree"
        )
        session.refused(
            *below,
            "network",
            "create",
            "mine",
            "--import",
            "app/web",
            contains="app/web",
        )
        mine = session.json(*below, "network", "create", "mine", "--import", "app/db")
        assert [s["name"] for s in mine["services"]] == ["db"], mine
        assert mine["services"][0]["source"]["network"] == network["id"], mine
        imported = mine["services"][0]["address"]
        session.command(
            *below, "run", "-d", "--name", "importer", "--memory-mib", "256",
            "--writable-mib", "128", "--egress", "none", "--network", "mine",
            "--allow-service", "db:5432", "--entrypoint", "/bin/sleep", "api",
            "--", "3600",
            timeout=300,
        )  # fmt: skip
        session.wait(
            lambda: (
                session.json(*below, "inspect", "importer")["observed"]["kind"]
                == "running"
            ),
            timeout=30,
        )

        def imported_probe(mode, address, expected=0):
            return session.command(
                *below, "exec", "importer", "--", "/app/private-network", mode,
                address, expected=expected,
            )  # fmt: skip

        assert imported_probe("resolve", "db:5432").strip() == imported
        assert imported_probe("query", "db:5432") == "capsid-private\n"
        session.refused(
            "network", "rm", "app", contains="networks below import its services"
        )
        session.command("network", "share", "app", "--service", "db", "--with", "none")
        session.wait(
            lambda: (
                imported_probe("query", "db:5432", expected=None) != "capsid-private\n"
            ),
            timeout=30,
        )
        session.command(*below, "stop", "importer", timeout=120)
        session.command(*below, "rm", "importer")
        session.command(*below, "network", "rm", "mine")
        session.command("project", "rm", "default/below")
        report.check("a_network_below_reaches_a_shared_service_at_its_own_address")
        for instance in session.json("ps"):
            session.command("stop", instance["id"])
            session.command("rm", instance["id"])
        session.command("network", "rm", "app")
        session.command("network", "rm", "other")
        session.command("network", "rm", "rules")
        replacement = session.json("network", "create", "app", "--service", "db:5432")
        assert replacement["id"] != network["id"]
        # Each network numbers its own services, so the address comes back; the
        # service behind it is a new one.
        assert replacement["services"][0]["address"] == vip
        assert replacement["services"][0]["id"] != network["services"][0]["id"]
        session.command("network", "rm", "app")
        session.wait(lambda: all(not process(identity) for identity in identities))
        assert {
            v["ifname"] for v in json.loads(command("ip", "-json", "link", "show"))
        } == {"lo"}
        assert command("nft", "list", "tables").strip() == ""
        report.check(
            "stop_and_remove_reap_processes_and_release_network_resources_and_a_new_network_is_a_new_one"
        )
        report.succeed()
        print(f"PASS: {len(report['checks'])} private-network checks", flush=True)


def main():
    parser = suite_parser(
        __doc__,
        "capsid",
        "assets",
        layout=PRIVATE_LAYOUT,
        postgres_layout=POSTGRES_LAYOUT,
    )
    parser.add_argument(
        "--fault-injection",
        action="store_true",
        help="require a fault-injection binary and exercise setup crashes",
    )
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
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
                "--postgres-layout",
                args.postgres_layout.resolve(),
                "--report-dir",
                args.report_dir,
                *(["--fault-injection"] if args.fault_injection else []),
            ],
            # Real root keeps its user namespace, so only the network is private.
            map_root=not jailed(),
        )
        return subprocess.run(argv, env=env).returncode
    return lab(args)


if __name__ == "__main__":
    raise SystemExit(main())
