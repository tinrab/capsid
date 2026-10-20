#!/usr/bin/env python3
"""Prove persistent route sets with two owned real VMs; requires a fault build."""

import argparse
import http.client
import json
import os
import shutil
import signal
import socket
import sys
import time
import traceback
import uuid
from collections import Counter
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--faults", action="store_true", required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-route-sets-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/identity"
    )
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    flag = faults / "rollout_ready"
    checks, identities, clients = [], {}, []
    clean, frozen, directory = False, None, None
    generation = 0
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "faults_injected": True,
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def inspect():
        return json.loads(session.command("workload", "inspect", "web"))

    def definition(value, guest_port):
        path = root / f"web-{value}.toml"
        program = SERVER.replace("httpd -f -p 8080", f"httpd -f -p {guest_port}")
        path.write_text(
            f'name = "web"\nkind = "service"\nimage = "{registry.authority}/test/app:latest"\n'
            f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(program)}]\n'
            f'publish = ["{port}:{guest_port}"]\nuser = "0:0"\negress = "none"\nrestart = "never"\n'
            f'[environment]\nVALUE = "{value}"\n'
            '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
            "[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 1000\n"
        )
        return path

    def atomic(path, value):
        temporary = path.with_suffix(".next")
        temporary.write_text(json.dumps(value))
        temporary.replace(path)

    def status():
        return json.loads((directory / "status.json").read_bytes())

    def wait_publisher(predicate, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            assert process(publisher), "publisher exited during controller outage"
            value = status()
            if predicate(value):
                return value
            time.sleep(0.025)
        raise TimeoutError("publisher state did not converge")

    def install(targets):
        nonlocal generation
        generation += 1
        route = {"version": 2, "generation": generation, "targets": targets}
        atomic(directory / "route.json", route)
        return route

    def acknowledge(route):
        return wait_publisher(
            lambda value: (
                value["bound"]
                and value["error"] is None
                and value["generation"] == route["generation"]
                and value["targets"] == route["targets"]
            )
        )

    def remember():
        for path in [
            *(root / "attempts").glob("*/status.json"),
            *(root / "publishers").glob("*/status.json"),
            *(root / "preparations").glob("*/status.json"),
        ]:
            try:
                value = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = (
                [value["process"]] if "process" in value else [value["supervisor"]]
            )
            if value.get("vmm", {}).get("kind") == "running":
                records.append(value["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def receive(stream):
        data = bytearray()
        while block := stream.recv(32768):
            data.extend(block)
            assert len(data) <= 1024 * 1024
        assert data.startswith((b"HTTP/1.0 200", b"HTTP/1.1 200"))
        return bytes(data).split(b"\r\n\r\n", 1)[1]

    try:
        session.start()
        port = unused_port()
        first = json.loads(
            session.command("deploy", definition("first", 8080), "--json")
        )
        session.wait(lambda: fetch(port) == b"first\n")
        flag.touch()
        session.command("deploy", definition("second", 8081), "-d", "--json")
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
        value = inspect()
        old, candidate = value["instance"], value["candidate"]
        rollout = value["workload"]["replicas"][0]["rollout"]
        # The guest is ready to serve, while the parent still owns promotion.
        session.wait(
            lambda: (
                session.command(
                    "exec",
                    candidate["id"],
                    "--",
                    "/bin/busybox",
                    "wget",
                    "-qO-",
                    "http://127.0.0.1:8081/data",
                )
                == "second\n"
            )
        )
        targets = [
            {
                "revision": value["workload"]["replicas"][0]["revision"],
                "instance": old["id"],
                "attempt": old["attempt"],
            },
            {
                "revision": rollout["selection"]["revision"],
                "instance": candidate["id"],
                "attempt": candidate["attempt"],
            },
        ]
        publisher = value["publication"]["process"]
        assert value["publication"]["route_set_version"] == 2
        directory = root / "publishers" / first["workload"]["id"]
        session.wait(
            lambda: json.loads((directory / "route.json").read_bytes())["version"] == 2
        )
        generation = json.loads((directory / "route.json").read_bytes())["generation"]
        payload = b"large-reverse-output\n" * 16384
        source = root / "large"
        source.write_bytes(payload)
        for instance in (old, candidate):
            session.command("cp", source, f"{instance['id']}:/tmp/www/large")
        old_snapshot = json.loads(
            (root / "attempts" / old["attempt"] / "status.json").read_bytes()
        )
        remember()
        report["targets"] = targets
        report["publisher"] = publisher
        session.crash_daemon()
        checked(
            "two_owned_real_vms_with_different_guest_ports_remain_available_to_the_independent_publisher"
        )

        acknowledge(install(targets))
        responses = Counter(fetch(port) for _ in range(20))
        assert responses == {b"first\n": 10, b"second\n": 10}, responses
        checked(
            "persistent_two_target_route_distributes_real_http_connections_round_robin"
        )
        raw = socket.create_connection(("127.0.0.1", port), timeout=5)
        clients.append(raw)
        raw.sendall(b"GET /large HTTP/1.0\r\nHost: localhost\r\n\r\n")
        raw.shutdown(socket.SHUT_WR)
        assert receive(raw) == payload
        raw.close()
        checked(
            "tcp_half_close_preserves_large_reverse_output_through_a_real_vm_target"
        )

        acknowledge(install([targets[0]]))
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        clients.append(connection)
        connection.request("GET", "/cgi-bin/stream")
        held = connection.getresponse()
        clients.append(held)
        assert held.read(5) == b"tick\n"
        wait_publisher(lambda value: value["connections"].get(old["attempt"], 0) == 1)
        frozen = old_snapshot["vmm"]["process"]
        assert process(frozen)
        os.kill(frozen["pid"], signal.SIGSTOP)
        captured = socket.create_connection(("127.0.0.1", port), timeout=5)
        clients.append(captured)
        captured.sendall(b"GET /data HTTP/1.0\r\nHost: localhost\r\n\r\n")
        wait_publisher(
            lambda value: value["connections"].get(old["attempt"], 0) >= 2, timeout=2
        )
        withdrawn = acknowledge(install([targets[1]]))
        assert withdrawn["connections"].get(old["attempt"], 0) >= 2
        assert all(fetch(port) == b"second\n" for _ in range(5))
        os.kill(frozen["pid"], signal.SIGCONT)
        frozen = None
        assert receive(captured) == b"first\n"
        captured.close()
        assert held.read(5) == b"tick\n"
        checked(
            "route_acknowledgement_fences_a_captured_frozen_vm_handshake_and_withdrawal_preserves_its_stream"
        )

        acknowledge(install([]))
        assert fetch(port) is None
        assert held.read(5) == b"tick\n"
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
                raise AssertionError("empty route released its listener")
            except OSError:
                pass
        checked("acknowledged_empty_route_holds_listeners_and_existing_connections")

        good = install(targets)
        acknowledge(good)
        bad = install([dict(targets[0], revision=str(uuid.uuid4())), targets[1]])
        rejected = wait_publisher(
            lambda value: value["error"] is not None and not value["targets"]
        )
        assert "revision" in rejected["error"]
        assert rejected["generation"] != bad["generation"] and fetch(port) is None
        atomic(directory / "route.json", good)
        time.sleep(0.15)
        assert status()["error"] is not None and fetch(port) is None
        atomic(directory / "route.json", dict(bad, targets=targets))
        time.sleep(0.15)
        assert status()["error"] is not None and fetch(port) is None
        acknowledge(install(targets))
        checked(
            "foreign_revision_and_backwards_or_same_generation_rewrites_cannot_acknowledge_a_route"
        )

        for invalid in (
            [targets[0], targets[0]],
            [
                {
                    "revision": str(uuid.uuid4()),
                    "instance": str(uuid.uuid4()),
                    "attempt": str(uuid.uuid4()),
                }
                for _ in range(17)
            ],
        ):
            route = install(invalid)
            wait_publisher(
                lambda value: value["error"] is not None and not value["targets"]
            )
            assert status()["generation"] != route["generation"] and fetch(port) is None
            atomic(directory / "route.json", dict(route, targets=targets))
            time.sleep(0.15)
            assert status()["error"] is not None and fetch(port) is None
            acknowledge(install(targets))
        checked(
            "duplicate_and_oversized_target_sets_fail_closed_without_partial_acknowledgement"
        )
        held.close()
        connection.close()
        session.start()
        assert inspect()["publication"]["process"] == publisher
        assert inspect()["instance"]["attempt"] == old["attempt"]
        assert inspect()["candidate"]["attempt"] == candidate["attempt"]
        flag.unlink()
        session.wait(
            lambda: (
                inspect()["workload"]["replicas"][0]["rollout"]["phase"]["kind"]
                == "succeeded"
            ),
            timeout=40,
        )
        assert fetch(port) == b"second\n"
        assert not process(old_snapshot["vmm"]["process"])
        checked(
            "controller_recovery_reuses_both_attempts_then_finishes_acknowledged_update_and_old_vm_cleanup"
        )
        remember()
        session.command("workload", "rm", "web")
        session.wait(lambda: all(not process(record) for record in identities.values()))
        assert json.loads(session.command("ps", "--json")) == []
        checked("all_observed_publishers_vms_and_builders_are_removed")
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        if frozen and process(frozen):
            os.kill(frozen["pid"], signal.SIGCONT)
        for client in clients:
            client.close()
        flag.unlink(missing_ok=True)
        try:
            if not clean and directory is not None:
                atomic(
                    directory / "route.json",
                    {"version": 2, "generation": generation + 1, "targets": []},
                )
            if session.daemon is None or session.daemon.poll() is not None:
                session.start()
            remember()
            for workload in json.loads(session.command("workload", "ls", "--json")):
                session.command("workload", "rm", workload["id"])
        except Exception:
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        finally:
            session.stop_daemon()
            registry.close()
        if any(process(record) for record in identities.values()):
            clean = False
        report["observed_processes"] = list(identities.values())
        report["state_root"] = None if clean else str(root)
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(f"RETAINED: {root}", file=sys.stderr)
    print(
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} route-set checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
