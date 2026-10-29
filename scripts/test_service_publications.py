#!/usr/bin/env python3
"""Prove service-owned listeners, routing, and teardown through real CLI and KVM."""

import argparse
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import CONTROLLER_SCHEMA_VERSION, digest
from registry_fixture import RegistryFixture
from smoke import prerequisites
from test_readiness import PROGRAM

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--older", type=Path)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-service-ports-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/identity"
    )
    session = CliSession(
        args.older or args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    current = root / "test-bin/current"
    shutil.copyfile(args.cell, current)
    current.chmod(0o700)
    checks, identities, clients = [], {}, []
    clean = False
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(current),
        "driver_sha256": digest(Path(__file__)),
        "faults_injected": args.faults,
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def inspect(name):
        return json.loads(session.command("workload", "inspect", name))

    def remember():
        for path in [
            *(root / "attempts").glob("*/status.json"),
            *(root / "publishers").glob("*/status.json"),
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

    def definition(name, port=None, readiness=False):
        path = root / f"{name}.toml"
        text = (
            f'name = "{name}"\nkind = "service"\n'
            f'image = "{registry.authority}/test/app:latest"\n'
            f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps("echo once >> /tmp/starts; " + PROGRAM)}]\n'
            'egress = "none"\nrestart = "never"\n'
        )
        if port is not None:
            text += f'publish = ["{port}:8080"]\n'
        text += '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
        if readiness:
            text += '[readiness]\nkind = "file"\npath = "/tmp/ready"\n'
        path.write_text(text)
        return path

    def deploy(path, *argv):
        return json.loads(session.command("deploy", path, "--json", *argv))

    def running(name):
        value = inspect(name)
        if value["instance"] and value["instance"]["observed"]["kind"] == "running":
            return value
        return None

    def api(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status == 200, value
            return value
        finally:
            connection.close()

    def atomic(path, value):
        temporary = path.with_suffix(".test-tmp")
        temporary.write_text(json.dumps(value))
        os.replace(temporary, path)

    try:
        session.start()
        if args.older:
            port = unused_port()
            old = deploy(definition("legacy", port))
            session.wait(lambda: fetch(port) == b"served\n")
            remember()
            session.stop_daemon()
            session.cell = current
            session.start()
            adopted = inspect("legacy")
            assert not adopted["workload"].get("managed_publications", False)
            assert adopted["instance"]["attempt"] == old["instance"]["attempt"]
            assert adopted.get("publication") is None
            session.wait(lambda: fetch(port) == b"served\n")
            session.command("workload", "rm", "legacy")
            checked(
                "actual_previous_controller_service_keeps_its_live_vm_owned_listener_after_upgrade"
            )
            session.stop_daemon()
            rejected = subprocess.run(
                [
                    str(args.older),
                    "--socket",
                    str(session.socket_path),
                    "daemon",
                    "--state-dir",
                    str(root),
                    *(["--diagnostic-unjailed"] if args.diagnostic_unjailed else []),
                ],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            assert (
                rejected.returncode != 0
                and f"unsupported database schema {CONTROLLER_SCHEMA_VERSION}"
                in rejected.stderr
            ), rejected
            report["older_cell_sha256"] = digest(args.older)
            session.start()
            checked(
                "actual_previous_controller_refuses_new_publication_ownership_schema"
            )
        else:
            session.stop_daemon()
            session.cell = current
            session.start()

        if args.faults:
            flag = faults / "publisher_claimed"
            flag.touch()
            claimed = deploy(definition("claimed", unused_port()), "-d")
            session.wait(lambda: flag.with_suffix(".reached").exists())
            owner = json.loads(flag.with_suffix(".reached").read_bytes())["process"]
            identities[(owner["pid"], owner["start_ticks"])] = owner
            assert inspect("claimed")["instance"] is None
            duplicate = subprocess.run(
                [
                    str(session.cell),
                    "internal",
                    "publish-service",
                    "--state-dir",
                    str(root),
                    "--workload",
                    claimed["workload"]["id"],
                ],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
                env=session.environment,
            )
            assert duplicate.returncode == 0 and process(owner), duplicate
            api(
                f"/v1/workloads/{claimed['workload']['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            session.wait(
                lambda: inspect("claimed")["workload"]["state"]["kind"] == "deleting"
            )
            session.crash_daemon()
            session.start()
            assert inspect("claimed")["workload"]["state"]["kind"] == "deleting"
            flag.unlink()
            session.wait(
                lambda: (
                    inspect(claimed["workload"]["id"])["workload"]["state"]["kind"]
                    == "removed"
                )
            )
            session.wait(lambda: not process(owner))
            assert inspect(claimed["workload"]["id"])["instance"] is None
            checked(
                "exclusive_bootstrap_lock_and_stop_tombstone_prevent_duplicates_and_premature_removal_before_pid_publication"
            )

        port = unused_port()
        deploy(definition("web", port, readiness=True), "-d")
        initial = session.wait(lambda: running("web"), timeout=40)
        instance = initial["instance"]
        workload = initial["workload"]
        assert (
            workload["managed_publications"] and instance["publisher"] == workload["id"]
        )
        config = json.loads(
            (root / "attempts" / instance["attempt"] / "supervisor.json").read_bytes()
        )
        assert config["publisher"] == workload["id"]
        assert fetch(port) is None
        session.command("exec", instance["id"], "--", "/bin/touch", "/tmp/ready")
        session.wait(lambda: fetch(port) == b"served\n")
        initial = session.wait(
            lambda: (
                value if (value := inspect("web"))["publication"]["target"] else None
            )
        )
        publisher = initial["publication"]["process"]
        assert initial["publication"]["target"]["attempt"] == instance["attempt"]
        remember()
        checked(
            "service_publisher_binds_before_creation_and_routes_only_ready_owned_guest_traffic"
        )

        held = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        clients.append(held)
        held.request("GET", "/cgi-bin/stream")
        stream = held.getresponse()
        assert stream.status == 200 and stream.read(5) == b"tick\n"
        session.wait(
            lambda: (
                inspect("web")["publication"]["connections"].get(instance["attempt"], 0)
                >= 1
            )
        )
        session.crash_daemon()
        assert (
            process(publisher)
            and fetch(port) == b"served\n"
            and stream.read(5) == b"tick\n"
        )
        session.start()
        assert inspect("web")["publication"]["process"] == publisher
        assert inspect("web")["instance"]["attempt"] == instance["attempt"]
        checked(
            "controller_loss_preserves_publisher_vm_and_established_stream_with_attempt_scoped_accounting"
        )

        session.command("exec", instance["id"], "--", "/bin/rm", "/tmp/ready")
        session.wait(lambda: fetch(port) is None)
        assert stream.read(5) == b"tick\n"
        assert inspect("web")["publication"]["process"] == publisher
        session.command("exec", instance["id"], "--", "/bin/touch", "/tmp/ready")
        session.wait(lambda: fetch(port) == b"served\n")
        stream.close()
        held.close()
        clients.remove(held)
        session.wait(lambda: not inspect("web")["publication"]["connections"])
        checked(
            "readiness_withdrawal_preserves_streams_and_listener_and_connection_counts_drain"
        )

        session.command(
            "exec",
            instance["id"],
            "--",
            "/bin/sh",
            "-c",
            "(sleep 2; rm /tmp/ready; sleep 3; touch /tmp/ready) </dev/null >/tmp/readiness-change.log 2>&1 &",
        )
        session.crash_daemon()
        deadline = time.monotonic() + 10
        while fetch(port) is not None:
            assert time.monotonic() < deadline, (
                "guest did not withdraw traffic during controller outage"
            )
            time.sleep(0.05)
        while fetch(port) != b"served\n":
            assert time.monotonic() < deadline, (
                "guest did not restore traffic during controller outage"
            )
            time.sleep(0.05)
        assert process(publisher)
        session.start()
        assert inspect("web")["instance"]["attempt"] == instance["attempt"]
        checked(
            "guest_readiness_still_gates_service_owned_listener_during_controller_outage"
        )

        # A publisher continues to enforce target ownership and route order without a controller.
        directory = root / "publishers" / workload["id"]
        route_path = directory / "route.json"
        status_path = directory / "status.json"
        good = json.loads(route_path.read_bytes())
        session.crash_daemon()
        bad = dict(
            good,
            generation=good["generation"] + 1,
            targets=[dict(good["targets"][0], instance=str(uuid.uuid4()))],
        )
        atomic(route_path, bad)
        deadline = time.monotonic() + 5
        while not json.loads(status_path.read_bytes())["error"]:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        assert fetch(port) is None
        atomic(route_path, good)
        time.sleep(0.2)
        assert fetch(port) is None, "backwards route was accepted"
        restored = dict(good, generation=bad["generation"] + 1)
        atomic(route_path, restored)
        deadline = time.monotonic() + 5
        while fetch(port) != b"served\n":
            assert time.monotonic() < deadline
            time.sleep(0.05)
        session.start()
        checked(
            "controller_independent_router_rejects_foreign_identity_and_backwards_routes_and_recovers"
        )

        os.kill(publisher["pid"], signal.SIGKILL)
        recovered = session.wait(
            lambda: (
                value
                if (value := inspect("web"))["publication"]["process"]
                and value["publication"]["process"] != publisher
                and value["publication"]["bound"]
                else None
            )
        )
        publisher = recovered["publication"]["process"]
        remember()
        session.wait(lambda: fetch(port) == b"served\n")
        assert recovered["instance"]["attempt"] == instance["attempt"]
        checked("publisher_crash_rebinds_without_restarting_the_application")

        session.command("stop", instance["id"])
        assert fetch(port) is None
        assert inspect("web")["publication"]["process"] == publisher
        with socket.socket() as competitor:
            competitor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                competitor.bind(("127.0.0.1", port))
            except OSError:
                pass
            else:
                raise AssertionError(
                    "stopped service lost its declared listener reservation"
                )
        session.command("start", instance["id"])
        restarted = session.wait(lambda: running("web"))
        remember()
        assert restarted["instance"]["attempt"] != instance["attempt"]
        assert restarted["publication"]["process"] == publisher
        session.wait(lambda: fetch(port) == b"served\n")
        assert (
            session.command("exec", instance["id"], "--", "/bin/cat", "/tmp/starts")
            == "once\nonce\n"
        )
        checked(
            "manual_stop_reserves_service_port_and_retained_start_changes_only_vm_attempt"
        )

        with socket.socket() as foreign:
            foreign.bind(("127.0.0.1", 0))
            foreign.listen()
            blocked_port = foreign.getsockname()[1]
            blocked = deploy(definition("blocked", blocked_port), "-d")
            blocked = session.wait(
                lambda: (
                    value
                    if (value := inspect("blocked"))["publication"]["error"]
                    and "cannot publish" in value["publication"]["error"]
                    else None
                )
            )
            assert blocked["workload"]["replicas"][0]["state"]["kind"] == "pending"
            assert blocked["instance"] is None and blocked["acquisition"] is None
            unrelated = deploy(definition("unrelated"))
            assert unrelated["instance"]["observed"]["kind"] == "running"
            remember()
            session.command("workload", "rm", "unrelated")
        session.wait(lambda: fetch(blocked_port) == b"served\n", timeout=40)
        remember()
        session.command("workload", "rm", "blocked")
        checked(
            "foreign_port_conflict_blocks_before_acquisition_without_blocking_other_work_and_recovers_on_release"
        )

        if args.faults:
            flag = faults / "publisher_stopping"
            flag.touch()
            api(
                f"/v1/workloads/{workload['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            session.wait(lambda: flag.with_suffix(".reached").exists())
            assert inspect("web")["workload"]["state"]["kind"] == "deleting"
            assert process(publisher)
            assert (
                "removal is in progress"
                in session.execute("deploy", root / "web.toml", expected=1).stderr
            )
            session.crash_daemon()
            session.start()
            assert inspect("web")["workload"]["state"]["kind"] == "deleting"
            flag.unlink()
            session.wait(
                lambda: (
                    inspect(workload["id"])["workload"]["state"]["kind"] == "removed"
                )
            )
            checked(
                "deletion_and_name_release_wait_for_actual_publisher_exit_across_controller_loss"
            )
        else:
            session.command("workload", "rm", "web")
        session.wait(lambda: not process(publisher))
        with socket.socket() as released:
            released.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            released.bind(("127.0.0.1", port))
        assert inspect(workload["id"])["instance"]["observed"]["kind"] == "removed"
        assert not (root / "instances" / instance["id"]).exists()
        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert json.loads(session.command("ps", "--json")) == []
        remember()
        session.wait(lambda: all(not process(record) for record in identities.values()))
        checked("removal_releases_listeners_vm_disks_and_all_observed_owned_processes")
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        for client in clients:
            client.close()
        for flag in faults.iterdir():
            if not flag.name.endswith(".reached"):
                flag.unlink()
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                remember()
                for value in json.loads(session.command("workload", "ls", "--json")):
                    session.command("workload", "rm", value["id"])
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
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} service publication checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
