#!/usr/bin/env python3
"""Prove bounded replica admission and rejection under measured host memory and disk limits."""

import argparse
import http.client
import json
import os
import shutil
import sqlite3
import sys
import time
import traceback
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import scratch
from acceptance_driver import remember_execution
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites
from test_scaling import PROGRAM

REPO = Path(__file__).resolve().parent.parent
MAX_MEMORY_MIB = 32768
MAX_WRITABLE_MIB = 262144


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
    total_mib = (
        int(
            next(
                line.split()[1]
                for line in Path("/proc/meminfo").read_text().splitlines()
                if line.startswith("MemTotal:")
            )
        )
        // 1024
    )
    disk = os.statvfs("/var/tmp")
    available_mib = disk.f_bavail * disk.f_frsize // 1024 // 1024
    # These requests must fail admission before any large allocation. Do not
    # turn a topology-specific negative check into a real large VM or disk.
    if total_mib >= MAX_MEMORY_MIB or available_mib >= MAX_WRITABLE_MIB:
        print(
            "BLOCKED: this test requires host RAM below 32768 MiB and free state storage below 262144 MiB",
            file=sys.stderr,
        )
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-scale-capacity-", default_dir="/var/tmp"))
    registry = RegistryFixture(REPO / "fixtures/oci/hello")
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
    checks, identities, flags, inspection_seconds = [], {}, [], []
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "program_driver_sha256": digest(REPO / "scripts/test_scaling.py"),
        "faults_injected": True,
        "maximum_inspection_seconds": inspection_seconds,
        "host_memory_mib": total_mib,
        "available_storage_mib": available_mib,
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def remember():
        remember_execution(root, identities)

    def inspect(name):
        remember()
        started = time.monotonic()
        value = json.loads(session.command("workload", "inspect", name))
        if name == "maximum":
            elapsed = time.monotonic() - started
            inspection_seconds.append(elapsed)
            assert elapsed < 2, (
                f"inspection stalled for {elapsed:.3f}s during sixteen-replica launch"
            )
        return value

    def definition(name, count, memory=128, writable=32):
        path = root / f"{name}-{count}-{memory}-{writable}.toml"
        path.write_text(
            f'name="{name}"\nkind="service"\nreplicas={count}\nimage="{registry.authority}/test/app:latest"\n'
            'entrypoint="/bin/sh"\ncommand=["-c","while :; do sleep 1; done"]\negress="none"\n'
            f'[resources]\ncpu=1\nmemory="{memory}MiB"\nwritable="{writable}MiB"\n'
        )
        return path

    def deploy(path, *options):
        return json.loads(session.command("deploy", path, "--json", *options))

    def scale(name, count, *options):
        return json.loads(
            session.command("scale", name, "--replicas", str(count), "--json", *options)
        )

    def pause(name):
        flag = faults / name
        flag.touch()
        flags.append(flag)
        return flag

    def receipt(request):
        with sqlite3.connect(
            f"file:{root / 'controller.db'}?mode=ro", uri=True
        ) as database:
            return database.execute(
                "SELECT record FROM workload_requests WHERE request=?", (request,)
            ).fetchone()

    def restart():
        remember()
        session.crash_daemon()
        session.start()

    try:
        session.start()
        accepted_flag = pause("workload_accepted")
        withdrawing_flag = pause("scale_withdrawing")
        deploy(definition("bounds", 0))
        incarnations = set()
        for cycle in range(4):
            grown = scale("bounds", 16, "-d")
            current = [
                entry
                for entry in grown["replicas"]
                if entry["replica"]["state"]["kind"] == "pending"
            ]
            assert len(current) == 16
            new = {entry["replica"]["id"] for entry in current}
            assert not new & incarnations
            incarnations |= new
            scale("bounds", 0, "-d")
        session.wait(lambda: withdrawing_flag.with_suffix(".reached").exists())
        before = inspect("bounds")
        assert len(before["replicas"]) == 64
        assert all(
            entry["instance"] is None
            and entry["replica"]["state"]["kind"] == "retiring"
            for entry in before["replicas"]
        )
        assert (
            before["source"]["state"]["kind"] == "deferred" and registry.records == []
        )
        rejected_request = str(uuid.uuid4())
        result = session.execute(
            "scale",
            "bounds",
            "--replicas",
            "16",
            "--request-id",
            rejected_request,
            "-d",
            expected=1,
        )
        assert "replica cleanup" in result.stderr
        assert receipt(rejected_request) is None
        assert inspect("bounds")["workload"] == before["workload"]
        restart()
        assert inspect("bounds")["workload"] == before["workload"]
        assert receipt(rejected_request) is None
        checked(
            "sixty_four_owned_incarnations_bound_admission_and_rejected_scale_leaves_count_generation_and_receipt_unchanged_after_restart"
        )

        withdrawing_flag.unlink()
        session.wait(lambda: not inspect("bounds")["replicas"], timeout=15)
        accepted = scale("bounds", 16, "-d", "--request-id", rejected_request)
        fresh = {entry["replica"]["id"] for entry in accepted["replicas"]}
        assert len(fresh) == 16 and not fresh & incarnations
        assert receipt(rejected_request) is not None
        assert (
            scale("bounds", 16, "-d", "--request-id", rejected_request)["submission"]
            == accepted["submission"]
        )
        assert json.loads(session.command("ps", "--json")) == []
        requests = [(count, str(uuid.uuid4())) for count in (0, 4, 1, 0)]
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(
                pool.map(
                    lambda entry: scale(
                        "bounds", entry[0], "-d", "--request-id", entry[1]
                    ),
                    requests,
                )
            )
        current = inspect("bounds")
        generation = max(response["submission"]["generation"] for response in responses)
        assert current["workload"]["generation"] == generation
        assert {
            response["submission"]["replicas"]
            for response in responses
            if response["submission"]["generation"] == generation
        } == {current["workload"]["desired_replicas"]}
        for (count, request), response in zip(requests, responses):
            replay = scale("bounds", count, "-d", "--request-id", request)
            assert replay["submission"] == response["submission"]
            assert replay["workload"]["generation"] == generation
            assert (
                replay["workload"]["desired_replicas"]
                == current["workload"]["desired_replicas"]
            )
        assert json.loads(session.command("ps", "--json")) == []
        checked(
            "concurrent_count_changes_follow_committed_generations_and_replaying_any_receipt_cannot_overwrite_current_intent"
        )
        session.command("workload", "rm", "bounds")
        accepted_flag.unlink()
        checked(
            "cleanup_releases_record_capacity_and_same_previously_rejected_request_admits_fresh_incarnations_without_duplicates"
        )

        for name, memory, writable, diagnostic in (
            ("memory", MAX_MEMORY_MIB, 32, "host memory"),
            ("disk", 128, MAX_WRITABLE_MIB, "writable disk capacity"),
        ):
            request = str(uuid.uuid4())
            accepted = deploy(
                definition(name, 2, memory, writable), "-d", "--request-id", request
            )

            def blocked():
                value = inspect(name)
                return (
                    value
                    if value["source"]["state"]["kind"] == "ready"
                    and all(
                        diagnostic in (entry["replica"].get("blocked") or "")
                        for entry in value["replicas"]
                    )
                    else None
                )

            waiting = session.wait(blocked, timeout=60)
            assert all(
                entry["instance"] is None
                and entry["replica"]["state"]["kind"] == "pending"
                for entry in waiting["replicas"]
            )
            assert json.loads(session.command("ps", "--json")) == []
            restart()
            recovered = session.wait(blocked)
            assert (
                recovered["workload"] == waiting["workload"]
                and recovered["source"] == waiting["source"]
            )
            replay = deploy(
                root / f"{name}-2-{memory}-{writable}.toml",
                "-d",
                "--request-id",
                request,
            )
            assert replay["submission"] == accepted["submission"]
            assert all(entry["instance"] is None for entry in replay["replicas"])
            scale(name, 0)
            assert inspect(name)["source"] == waiting["source"]
            healthy = deploy(definition(name, 2))
            assert (
                healthy["workload"]["template_generation"]
                > waiting["workload"]["template_generation"]
            )
            assert all(
                entry["instance"]["observed"]["kind"] == "running"
                for entry in healthy["replicas"]
            )
            assert {entry["replica"]["id"] for entry in healthy["replicas"]}.isdisjoint(
                entry["replica"]["id"] for entry in waiting["replicas"]
            )
            remember()
            session.command("workload", "rm", name)
            checked(
                f"measured_{name}_pressure_blocks_before_instance_allocation_preserves_identity_after_crash_and_converges_after_template_change"
            )

        port = unused_port()
        maximum = root / "maximum.toml"
        maximum.write_text(
            'name="maximum"\nkind="service"\nreplicas=16\n'
            f'image="{registry.authority}/test/app:latest"\nentrypoint="/bin/sh"\ncommand=["-c",{json.dumps(PROGRAM)}]\n'
            f'publish=["{port}:8080"]\negress="none"\nuser="0:0"\n'
            '[environment]\nVALUE="maximum"\n[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n'
            '[readiness]\nkind="http"\nport=8080\npath="/data"\ninterval_ms=100\ntimeout_ms=100\n'
            "[update]\ndrain_timeout_ms=3000\n"
        )
        deploy(maximum, "-d")

        def all_sixteen_ready():
            value = inspect("maximum")
            return (
                value
                if len(value["replicas"]) == 16
                and len(value["publication"]["targets"]) == 16
                and all(
                    entry["instance"]
                    and entry["instance"]["observed"].get("application_ready")
                    for entry in value["replicas"]
                )
                else None
            )

        ready = session.wait(all_sixteen_ready, timeout=90)
        assert len(json.loads(session.command("ps", "--json"))) == 16
        assert len({entry["instance"]["attempt"] for entry in ready["replicas"]}) == 16
        counts = Counter(fetch(port) for _ in range(32))
        assert (
            len(counts) == 16 and None not in counts and set(counts.values()) == {2}
        ), counts
        checked("maximum_supported_count_routes_balanced_traffic_to_sixteen_real_vms")
        with closing(
            http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        ) as held_connection:
            held_connection.request("GET", "/cgi-bin/stream")
            held = held_connection.getresponse()
            assert held.status == 200 and held.readline() == b"maximum\n"
            held.readline()  # Guest boot identity precedes the stream ticks.
            assert held.readline() == b"tick\n"
            remember()
            started = time.monotonic()
            scale("maximum", 0, "-d")

            def draining_connection():
                value = inspect("maximum")
                return (
                    value
                    if not value["publication"]["targets"]
                    and any(value["publication"]["connections"].values())
                    and any(
                        entry["replica"]["state"].get("phase", {}).get("kind")
                        == "draining"
                        for entry in value["replicas"]
                    )
                    else None
                )

            draining = session.wait(draining_connection)
            attempt = next(
                attempt
                for attempt, count in draining["publication"]["connections"].items()
                if count
            )
            snapshot = json.loads(
                (root / "attempts" / attempt / "status.json").read_bytes()
            )
            assert snapshot["vmm"]["kind"] == "running" and process(
                snapshot["vmm"]["process"]
            )
            assert held.readline() == b"tick\n"
            scale("maximum", 0)
            elapsed = time.monotonic() - started
            assert 3 <= elapsed < 15, elapsed
            assert not process(snapshot["vmm"]["process"])
            held.read()  # Deadline cleanup closes the still-open connection.
        assert json.loads(session.command("ps", "--json")) == []
        session.command("workload", "rm", "maximum")
        checked(
            "scale_to_zero_enforces_its_drain_deadline_and_terminates_the_held_stream_and_all_actual_vms"
        )

        session.wait(
            lambda: all(not process(record) for record in identities.values()),
            timeout=20,
        )
        assert json.loads(session.command("ps", "--json")) == []
        checked(
            "all_observed_builders_and_admitted_application_processes_are_terminated_after_capacity_checks"
        )
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        for flag in flags:
            flag.unlink(missing_ok=True)
        try:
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
    print(f"PASS: {len(checks)} replica capacity checks through real CLI and KVM")
    return 0


if __name__ == "__main__":
    sys.exit(main())
