#!/usr/bin/env python3
"""Interrupt scaling at durable boundaries and prove handshake fencing and volume ownership."""

import argparse
import http.client
import json
import os
import shutil
import signal
import socket
import sqlite3
import sys
import time
import traceback
import uuid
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
from test_scaling_updates import PROGRAM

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
    root = Path(scratch.mkdtemp(prefix="cell-scale-faults-", default_dir="/var/tmp"))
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
    checks, identities, clients, flags = [], {}, [], []
    clean, frozen = False, None
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "program_driver_sha256": digest(REPO / "scripts/test_scaling_updates.py"),
        "faults_injected": True,
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def remember():
        remember_execution(root, identities)

    def inspect(name="web"):
        remember()
        value = json.loads(session.command("workload", "inspect", name))
        assert len(inflight(value)) <= 1
        return value

    def active(value):
        return [
            entry
            for entry in value["replicas"]
            if entry["replica"]["state"]["kind"]
            not in ("retiring", "deleting", "removed")
        ]

    def inflight(value):
        return [
            entry
            for entry in active(value)
            if entry["replica"].get("rollout", {}).get("phase", {}).get("kind")
            not in (None, "succeeded", "failed")
        ]

    def definition(
        count, release="v1", name="web", volume=None, automatic=True, timeout=60000
    ):
        path = root / f"{name}-{release}-{count}.toml"
        program = PROGRAM
        if volume:
            program = (
                "if [ ! -e /data/marker ]; then echo persistent > /data/marker; fi; echo boot >> /data/boots; "
                + program
            )
        text = (
            f'name="{name}"\nkind="service"\nreplicas={count}\nimage="{registry.authority}/test/app:latest"\n'
            f'entrypoint="/bin/sh"\ncommand=["-c",{json.dumps(program)}]\n'
            f'publish=["{ports[name]}:8080"]\negress="none"\nuser="0:0"\nrestart="unless-stopped"\n'
            f'[environment]\nVALUE="{release}"\nAUTO_READY="{int(automatic)}"\n'
            '[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n'
            '[readiness]\nkind="http"\nport=8080\npath="/ready"\ninterval_ms=100\ntimeout_ms=100\n'
            f"[update]\nready_timeout_ms={timeout}\ndrain_timeout_ms=30000\n"
        )
        if volume:
            text += f'[[mounts]]\nvolume="{volume}"\ntarget="/data"\n'
        path.write_text(text)
        return path

    def deploy(path, *options):
        return json.loads(session.command("deploy", path, "--json", *options))

    def scale(count, *options, name="web"):
        return json.loads(
            session.command("scale", name, "--replicas", str(count), "--json", *options)
        )

    def settled(count, name="web"):
        value = inspect(name)
        if (
            len(value["replicas"]) != count
            or len(active(value)) != count
            or inflight(value)
        ):
            return None
        if not all(
            entry["instance"]
            and entry["instance"]["observed"]["kind"] == "running"
            and entry["instance"]["observed"].get("application_ready")
            for entry in active(value)
        ):
            return None
        return value if len(value["publication"]["targets"]) == count else None

    def pause(name):
        flag = faults / name
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.touch()
        flags.append(flag)
        return flag

    def reached(flag):
        return session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)

    def restart():
        remember()
        session.crash_daemon()
        session.start()

    def selected(value, slot):
        return next(
            entry for entry in value["replicas"] if entry["replica"]["id"] == slot
        )

    def snapshot(instance):
        return json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )

    def receive(stream):
        data = bytearray()
        while block := stream.recv(32768):
            data.extend(block)
            assert len(data) < 65536
        assert data.startswith((b"HTTP/1.0 200", b"HTTP/1.1 200"))
        return bytes(data).split(b"\r\n\r\n", 1)[1]

    try:
        ports = {"web": unused_port(), "stateful": unused_port()}
        session.start()
        deploy(definition(0))
        session.wait(lambda: inspect()["publication"]["bound"])
        accepted_flag = pause("workload_accepted")
        request = str(uuid.uuid4())
        accepted = scale(2, "-d", "--request-id", request)
        reached(accepted_flag)
        before = inspect()
        assert all(entry["instance"] is None for entry in before["replicas"])
        assert before["source"]["state"]["kind"] == "deferred"
        restart()
        replay = scale(2, "-d", "--request-id", request)
        assert (
            replay["submission"] == accepted["submission"]
            and replay["workload"] == before["workload"]
        )
        assert json.loads(session.command("ps", "--json")) == []
        accepted_flag.unlink()
        two = session.wait(lambda: settled(2), timeout=60)
        assert two["source"]["request_id"] == before["source"]["request_id"]
        checked(
            "scale_acceptance_recovers_same_pending_launches_and_source_receipt_without_preacceptance_vms"
        )

        created_flag = pause("workload_created")
        request = str(uuid.uuid4())
        accepted = scale(3, "-d", "--request-id", request)
        reached(created_flag)

        def created_running():
            value = inspect()
            entries = [
                entry
                for entry in value["replicas"]
                if entry["replica"]["state"]["kind"] == "pending"
                and entry["instance"]
                and entry["instance"]["observed"]["kind"] == "running"
            ]
            return (value, entries[0]) if len(entries) == 1 else None

        before, created = session.wait(created_running, timeout=40)
        restart()
        replay = scale(3, "-d", "--request-id", request)
        assert replay["submission"] == accepted["submission"]
        current = selected(replay, created["replica"]["id"])
        assert current["instance"]["id"] == created["instance"]["id"]
        assert current["instance"]["attempt"] == created["instance"]["attempt"]
        assert len(json.loads(session.command("ps", "--json"))) == 3
        created_flag.unlink()
        three = session.wait(lambda: settled(3))
        checked(
            "creation_before_replica_binding_is_adopted_after_crash_without_allocating_another_instance_or_attempt"
        )

        victim = max(three["replicas"], key=lambda entry: entry["replica"]["ordinal"])
        victim_instance = victim["instance"]
        victim_boot = (
            session.command(
                "exec",
                victim_instance["id"],
                "--",
                "/bin/cat",
                "/proc/sys/kernel/random/boot_id",
            )
            .strip()
            .encode()
        )
        streams = []
        for _ in range(3):
            connection = http.client.HTTPConnection(
                "127.0.0.1", ports["web"], timeout=5
            )
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            clients.extend((response, connection))
            assert response.status == 200 and response.readline() == b"v1\n"
            boot = response.readline().strip()
            assert response.readline() == b"tick\n"
            streams.append((boot, response, connection))
        assert len({boot for boot, _, _ in streams}) == 3
        position = next(
            index for index, (boot, _, _) in enumerate(streams) if boot == victim_boot
        )
        for _ in range(position):
            assert fetch(ports["web"]) is not None
        publication = inspect()["publication"]
        publisher = publication["process"]
        session.wait(
            lambda: (
                inspect()["publication"]["connections"].get(
                    victim_instance["attempt"], 0
                )
                == 1
            )
        )
        victim_process = snapshot(victim_instance)["vmm"]["process"]
        frozen = victim_process
        assert process(frozen)
        os.kill(frozen["pid"], signal.SIGSTOP)
        captured = socket.create_connection(("127.0.0.1", ports["web"]), timeout=5)
        clients.append(captured)
        captured.sendall(b"GET /data HTTP/1.0\r\nHost: localhost\r\n\r\n")
        session.wait(
            lambda: (
                inspect()["publication"]["connections"].get(
                    victim_instance["attempt"], 0
                )
                >= 2
            ),
            timeout=2,
        )
        withdrawing_flag = pause("scale_withdrawing")
        request = str(uuid.uuid4())
        accepted = scale(2, "-d", "--request-id", request)
        reached(withdrawing_flag)

        def withdrawn():
            value = inspect()
            return (
                value
                if len(value["publication"]["targets"]) == 2
                and all(
                    target["instance"] != victim_instance["id"]
                    for target in value["publication"]["targets"]
                )
                else None
            )

        acknowledged = session.wait(withdrawn)
        desired = json.loads(
            (
                root / "publishers" / acknowledged["workload"]["id"] / "route.json"
            ).read_bytes()
        )
        assert acknowledged["publication"]["generation"] == desired["generation"]
        assert acknowledged["publication"]["targets"] == desired["targets"]
        assert (
            acknowledged["publication"]["connections"].get(
                victim_instance["attempt"], 0
            )
            >= 2
        )
        os.kill(frozen["pid"], signal.SIGCONT)
        frozen = None
        assert receive(captured).splitlines() == [b"v1", victim_boot]
        captured.close()
        held = next(response for boot, response, _ in streams if boot == victim_boot)
        assert held.readline() == b"tick\n"
        assert all(fetch(ports["web"]).splitlines()[1] != victim_boot for _ in range(6))
        checked(
            "scale_api_acknowledgement_fences_a_captured_frozen_vm_handshake_and_excludes_it_from_new_routes"
        )

        before = inspect()
        retirement = selected(before, victim["replica"]["id"])["replica"]
        assert retirement["state"]["phase"]["kind"] == "withdrawing"
        restart()
        assert selected(inspect(), victim["replica"]["id"])["replica"] == retirement
        assert (
            scale(2, "-d", "--request-id", request)["submission"]
            == accepted["submission"]
        )
        assert (
            inspect()["publication"]["process"] == publisher
            and held.readline() == b"tick\n"
        )
        draining_flag = pause("scale_draining")
        withdrawing_flag.unlink()
        reached(draining_flag)
        before = inspect()
        retirement = selected(before, victim["replica"]["id"])["replica"]
        assert retirement["state"]["phase"]["kind"] == "draining"
        restart()
        assert selected(inspect(), victim["replica"]["id"])["replica"] == retirement
        assert held.readline() == b"tick\n"
        for _, response, connection in streams:
            response.close()
            connection.close()
        draining_flag.unlink()
        session.wait(lambda: settled(2), timeout=30)
        assert not process(victim_process)
        checked(
            "withdrawal_and_drain_crashes_preserve_retirement_identity_deadline_and_old_stream_until_safe_cleanup"
        )

        removed_flag = pause("scale_removed")
        before = inspect()
        removed_slot = max(
            before["replicas"], key=lambda entry: entry["replica"]["ordinal"]
        )
        old_process = snapshot(removed_slot["instance"])["vmm"]["process"]
        scale(1, "-d")
        reached(removed_flag)
        before = inspect()
        assert (
            selected(before, removed_slot["replica"]["id"])["instance"]["observed"][
                "kind"
            ]
            == "removed"
        )
        assert not process(old_process)
        restart()
        after = inspect()
        assert (
            selected(after, removed_slot["replica"]["id"])["replica"]
            == selected(before, removed_slot["replica"]["id"])["replica"]
        )
        removed_flag.unlink()
        session.wait(lambda: settled(1))
        checked(
            "resource_removal_before_replica_tombstone_recovers_without_resurrection_or_duplicate_cleanup"
        )

        scale(2)
        session.wait(lambda: settled(2), timeout=40)
        promoted_flag = pause("rollout_promoted")
        deploy(definition(2, "v2"), "-d")
        reached(promoted_flag)
        promoted = inspect()
        entry = inflight(promoted)[0]
        bad_slot = entry["replica"]["id"]
        bad_candidate = entry["candidate"]
        survivor = next(
            other for other in active(promoted) if other["replica"]["id"] != bad_slot
        )
        session.command(
            "exec", bad_candidate["id"], "--", "/bin/busybox", "rm", "/tmp/www/ready"
        )
        session.wait(
            lambda: (
                not selected(inspect(), bad_slot)["instance"]["observed"].get(
                    "application_ready", True
                )
                and len(inspect()["publication"]["targets"]) == 1
            )
        )
        withdrawing_flag = pause("scale_withdrawing")
        accepted = scale(1, "-d")
        reached(withdrawing_flag)
        retired = selected(inspect(), bad_slot)
        assert retired["replica"]["state"]["kind"] == "retiring"
        assert active(inspect())[0]["instance"]["id"] == survivor["instance"]["id"]
        assert fetch(ports["web"]).startswith(b"v1\n")
        restart()
        assert selected(inspect(), bad_slot)["replica"] == retired["replica"]
        assert fetch(ports["web"]).startswith(b"v1\n")
        withdrawing_flag.unlink()
        deadline = time.monotonic() + 60
        while True:
            value = inspect()
            assert fetch(ports["web"]) is not None, (
                "last required healthy replica lost during shrink"
            )
            current = inflight(value)
            if (
                len(active(value)) == 1
                and current
                and current[0]["replica"]["id"] != bad_slot
                and current[0]["replica"]["rollout"]["phase"]["kind"] == "switching"
            ):
                break
            assert time.monotonic() < deadline, (
                "surviving slot did not reach replacement promotion"
            )
            time.sleep(0.05)
        assert current[0]["replica"]["id"] == survivor["replica"]["id"]
        assert current[0]["instance"]["id"] != bad_candidate["id"]
        promoted_flag.unlink()
        session.wait(lambda: settled(1), timeout=40)
        assert fetch(ports["web"]).startswith(b"v2\n")
        checked(
            "shrinking_after_promoted_readiness_loss_retires_bad_pair_and_preserves_last_required_healthy_capacity_through_recovery"
        )

        preparing_flag = pause("rollout_before_create")
        update_request = str(uuid.uuid4())
        accepted_update = deploy(
            definition(1, "v3"), "-d", "--request-id", update_request
        )
        reached(preparing_flag)
        before = inspect()
        entry = inflight(before)[0]
        stale_launch = entry["replica"]["rollout"]["selection"]["run_request"]
        old_slot = entry["replica"]["id"]
        assert entry["candidate"] is None
        scale(3, "-d")

        def three_ready_without_candidate():
            value = inspect()
            return (
                value
                if len(active(value)) == 3
                and len(value["publication"]["targets"]) == 3
                and inflight(value)[0]["candidate"] is None
                else None
            )

        grown = session.wait(three_ready_without_candidate, timeout=40)
        assert (
            grown["workload"]["template_generation"]
            == accepted_update["submission"]["template_generation"]
        )
        assert len(json.loads(session.command("ps", "--json"))) == 3
        draining_flag = pause("scale_draining")
        scale(2, "-d")
        reached(draining_flag)
        assert selected(inspect(), old_slot)["replica"]["state"]["kind"] == "retiring"
        restart()
        replay = deploy(root / "web-v3-1.toml", "-d", "--request-id", update_request)
        assert (
            replay["submission"] == accepted_update["submission"]
            and replay["workload"]["desired_replicas"] == 2
        )
        preparing_flag.unlink()
        draining_flag.unlink()
        session.wait(lambda: settled(2), timeout=30)
        with sqlite3.connect(
            f"file:{root / 'controller.db'}?mode=ro", uri=True
        ) as database:
            assert (
                database.execute(
                    "SELECT COUNT(*) FROM instances WHERE creation_request=?",
                    (stale_launch,),
                ).fetchone()[0]
                == 0
            )
        assert len(json.loads(session.command("ps", "--json"))) == 2
        checked(
            "count_changes_during_preparation_cancel_uncreated_candidate_and_old_receipt_cannot_revive_it_after_recovery"
        )

        aborting_flag = pause("rollout_aborting")
        healthy_ids = {entry["instance"]["id"] for entry in inspect()["replicas"]}
        deploy(definition(2, "aborted", automatic=False, timeout=10000), "-d")
        reached(aborting_flag)
        aborted = inspect()
        candidate = inflight(aborted)[0]["candidate"]
        assert inflight(aborted)[0]["replica"]["rollout"]["phase"]["kind"] == "aborting"
        assert {entry["instance"]["id"] for entry in active(aborted)} == healthy_ids
        scale(3, "-d")
        restart()
        after = inspect()
        assert len(active(after)) == 3
        assert inflight(after)[0]["candidate"]["id"] == candidate["id"]
        assert inflight(after)[0]["candidate"]["attempt"] == candidate["attempt"]
        draining_flag = pause("scale_draining")
        scale(0, "-d")
        reached(draining_flag)
        assert len(inspect()["publication"]["targets"]) == 0
        aborting_flag.unlink()
        draining_flag.unlink()
        session.wait(lambda: settled(0), timeout=40)
        assert json.loads(session.command("ps", "--json")) == []
        session.command(
            "workload",
            "rollback",
            "web",
            accepted_update["submission"]["revision"],
            "--json",
        )
        scale(2)
        session.wait(lambda: settled(2), timeout=40)
        checked(
            "count_changes_during_failed_candidate_abort_recover_same_candidate_then_zero_cancels_every_owned_launch"
        )

        retiring_flag = pause("rollout_retiring")
        deploy(definition(2, "v4"), "-d")
        reached(retiring_flag)
        before = inspect()
        assert inflight(before)[0]["replica"]["rollout"]["phase"]["kind"] == "retiring"
        assert len(json.loads(session.command("ps", "--json"))) == 3
        scale(0, "-d")
        session.wait(lambda: settled(0), timeout=30)
        retiring_flag.unlink()
        assert json.loads(session.command("ps", "--json")) == []
        checked(
            "scale_to_zero_during_rollout_retirement_removes_previous_candidate_and_sibling_launches_without_reviving_any"
        )

        session.command("volume", "create", "data", "--size", "32MiB", "--json")
        volume_id = json.loads(session.command("volume", "inspect", "data"))["volume"][
            "id"
        ]
        writer = deploy(definition(1, name="stateful", volume="data"))
        writer = session.wait(lambda: settled(1, "stateful"), timeout=40)
        old_writer = writer["replicas"][0]
        old_process = snapshot(old_writer["instance"])["vmm"]["process"]
        source = writer["source"]
        draining_flag = pause("scale_draining")
        scale(0, "-d", name="stateful")
        reached(draining_flag)
        scale(1, "-d", name="stateful")

        def volume_blocked():
            value = inspect("stateful")
            pending = [
                entry
                for entry in active(value)
                if entry["replica"]["state"]["kind"] == "pending"
            ]
            return (
                (value, pending[0])
                if len(pending) == 1 and pending[0]["replica"].get("blocked")
                else None
            )

        before, waiting = session.wait(volume_blocked)
        assert (
            waiting["instance"] is None
            and "exclusive-volume" in waiting["replica"]["blocked"]
        )
        assert process(old_process)
        retirement = selected(before, old_writer["replica"]["id"])
        assert retirement["instance"]["restart"]["phase"]["kind"] == "suspended"
        restart()
        after, resumed = session.wait(volume_blocked)
        assert (
            resumed["replica"]["id"] == waiting["replica"]["id"]
            and resumed["instance"] is None
        )
        assert (
            selected(after, old_writer["replica"]["id"])["instance"]["attempt"]
            == old_writer["instance"]["attempt"]
        )
        assert process(old_process)
        draining_flag.unlink()
        new_writer = session.wait(lambda: settled(1, "stateful"), timeout=40)
        instance = new_writer["replicas"][0]["instance"]
        assert instance["id"] != old_writer["instance"]["id"] and not process(
            old_process
        )
        assert (
            new_writer["source"] == source
            and instance["spec"]["mounts"][0]["volume"] == volume_id
        )
        assert (
            session.command("exec", instance["id"], "--", "/bin/cat", "/data/marker")
            == "persistent\n"
        )
        assert (
            session.command("exec", instance["id"], "--", "/bin/cat", "/data/boots")
            == "boot\nboot\n"
        )
        checked(
            "exclusive_volume_zero_then_immediate_up_waits_for_actual_old_execution_termination_and_preserves_data_after_crash"
        )

        remember()
        for name in ("web", "stateful"):
            session.command("workload", "rm", name)
        session.command("volume", "rm", "data")
        session.wait(
            lambda: all(not process(record) for record in identities.values()),
            timeout=20,
        )
        assert json.loads(session.command("ps", "--json")) == []
        checked(
            "all_observed_publishers_builders_management_and_application_processes_terminate_after_fault_scenarios"
        )
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        if frozen and process(frozen):
            os.kill(frozen["pid"], signal.SIGCONT)
        for client in clients:
            client.close()
        for flag in flags:
            flag.unlink(missing_ok=True)
        try:
            if session.daemon is None or session.daemon.poll() is not None:
                session.start()
            remember()
            for workload in json.loads(session.command("workload", "ls", "--json")):
                session.command("workload", "rm", workload["id"])
            for volume in json.loads(session.command("volume", "ls", "--json")):
                session.command("volume", "rm", volume["id"])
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
    print(f"PASS: {len(checks)} scaling interruption checks through real CLI and KVM")
    return 0


if __name__ == "__main__":
    sys.exit(main())
