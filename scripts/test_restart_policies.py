#!/usr/bin/env python3
"""Exercise durable restart policy, manual intent, fencing, and backoff in real VMs."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import CONTROLLER_SCHEMA_VERSION, digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
COUNTER = 'n=0; if [ -e /tmp/count ]; then n=$(cat /tmp/count); fi; n=$((n+1)); echo "$n" > /tmp/count; echo "attempt-$n"; '
LOOP = "while [ ! -e /tmp/quit ]; do sleep 1; done; rm /tmp/quit; exit 17"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--older", type=Path)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-rp-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, identities, histories = [], [], {}
    clean = False
    legacy = None
    report = {
        "result": "failed",
        "checks": checks,
        "histories": histories,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "faults_injected": args.faults,
        "actual_host_reboot_exercised": False,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def run(
        name,
        command,
        policy="on-failure",
        *,
        detached=True,
        expected=0,
        prepared=False,
        options=(),
        entrypoint="/bin/sh",
    ):
        source = ["--prepared", str(args.prepared)] if prepared else ["app"]
        return session.execute(
            "run",
            *(["-d"] if detached else []),
            "--name",
            name,
            "--restart",
            policy,
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            *([] if prepared else ["--entrypoint", entrypoint]),
            *options,
            *source,
            "--",
            *(["/bin/sh"] if prepared else []),
            "-c",
            command,
            expected=expected,
        )

    def phase(name, kind):
        value = session.inspect(name)
        if value.get("restart", {}).get("phase", {}).get("kind") == kind:
            return value
        return None

    def running(name):
        value = session.inspect(name)
        return value if value["observed"]["kind"] == "running" else None

    def remember(name):
        value = session.inspect(name)
        path = root / "attempts" / value["attempt"] / "status.json"
        snapshot = json.loads(path.read_bytes())
        identities.append(snapshot["supervisor"])
        if snapshot["vmm"]["kind"] == "running":
            identities.append(snapshot["vmm"]["process"])
        return value, snapshot

    def history(name):
        values = json.loads(session.command("attempts", name, "--json"))
        histories[name] = values
        return values

    def remove(name):
        session.command("stop", name)
        session.command("rm", name)

    def positive_control(name):
        assert (
            run(name, "echo progress", "never", detached=False).stdout == "progress\n"
        )
        remove(name)

    def send(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            value = json.loads(response.read())
            assert response.status == 200, value
            return value
        finally:
            connection.close()

    def wait_dead(*records):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if all(not process(record) for record in records):
                return
            time.sleep(0.02)
        raise TimeoutError("owned processes did not terminate")

    def rewrite_record(path, table, key_column, key, change):
        # Only used with the controller stopped, on this test's owned state.
        assert session.daemon.poll() is not None
        connection = sqlite3.connect(path)
        try:
            value = json.loads(
                connection.execute(
                    f"SELECT record FROM {table} WHERE {key_column}=?", (key,)
                ).fetchone()[0]
            )
            change(value)
            connection.execute(
                f"UPDATE {table} SET record=? WHERE {key_column}=?",
                (json.dumps(value), key),
            )
            connection.commit()
        finally:
            connection.close()

    try:
        session.start()
        rejected = session.execute(
            "run",
            "-d",
            "--rm",
            "--restart",
            "on-failure",
            "--prepared",
            args.prepared,
            expected=1,
        )
        assert "cannot be combined" in rejected.stderr
        assert json.loads(session.command("ps", "--json")) == []
        checked("restart_and_automatic_removal_are_rejected_before_acquisition")
        session.command(
            "image", "import", REPO / "fixtures/oci/hello.oci.tar", "--name", "app"
        )

        first = run(
            "failure",
            COUNTER + 'if [ "$n" -eq 1 ]; then exit 17; fi; exit 0',
            detached=False,
            expected=17,
        )
        assert first.stdout == "attempt-1\n"
        final = session.wait(lambda: phase("failure", "finished"), timeout=25)
        assert final["restart"]["restarts"] == 1
        attempts = history("failure")
        assert [value["observed"]["outcome"]["value"] for value in attempts] == [17, 0]
        assert [
            session.command("logs", "failure", "--attempt", value["id"])
            for value in attempts
        ] == ["attempt-1\n", "attempt-2\n"]
        remove("failure")
        checked(
            "on_failure_preserves_foreground_exit_and_attempt_logs_then_stops_after_success"
        )

        signalled = run(
            "signal",
            COUNTER + 'if [ "$n" -eq 1 ]; then kill -KILL $$; fi; exit 0',
            detached=False,
            expected=137,
        )
        assert signalled.stdout == "attempt-1\n"
        session.wait(lambda: phase("signal", "finished"), timeout=25)
        assert history("signal")[0]["observed"]["outcome"] == {
            "kind": "signal",
            "value": 9,
        }
        remove("signal")
        checked(
            "confirmed_application_signal_exit_is_retried_and_retains_its_actual_signal"
        )

        missing = run("startup", "unused", entrypoint="/missing", expected=1)
        assert missing.stderr.strip()
        session.wait(
            lambda: (
                (value := session.inspect("startup"))["restart"]["restarts"] >= 1
                and value["observed"]["kind"] == "failed"
            ),
            timeout=25,
        )
        outcomes = history("startup")
        assert len(outcomes) >= 2
        assert all(
            value["observed"]["kind"] == "failed"
            and value["observed"]["stage"] == "application"
            for value in outcomes
        )
        remove("startup")
        checked(
            "known_application_startup_failure_retries_with_the_same_image_and_retained_disk"
        )

        run(
            "unless",
            COUNTER + 'if [ "$n" -eq 1 ]; then exit 0; fi; ' + LOOP,
            "unless-stopped",
            prepared=True,
        )
        live = session.wait(
            lambda: (
                value
                if (value := session.inspect("unless"))["observed"]["kind"] == "running"
                and value["restart"]["restarts"] == 1
                else None
            ),
            timeout=25,
        )
        session.wait(
            lambda: (
                session.command("exec", "unless", "--", "/bin/cat", "/tmp/count")
                == "2\n"
            ),
            timeout=25,
        )
        live, _ = remember("unless")
        assert live["restart"]["restarts"] == 1
        session.crash_daemon()
        session.start()
        assert session.inspect("unless")["attempt"] == live["attempt"]
        stop_id = str(uuid.uuid4())
        session.command("stop", "unless", "--request-id", stop_id)
        assert phase("unless", "suspended")
        session.crash_daemon()
        session.start()
        positive_control("stopped-control")
        assert session.inspect("unless")["attempt"] == live["attempt"]
        session.command("start", "unless")
        resumed = session.wait(lambda: running("unless"))
        remember("unless")
        assert resumed["attempt"] != live["attempt"]
        assert resumed["restart"]["consecutive"] == 0
        session.command("stop", "unless", "--request-id", stop_id)
        assert running("unless")["attempt"] == resumed["attempt"]
        remove("unless")
        checked(
            "unless_stopped_restarts_clean_exit_and_manual_intent_survives_recovery_and_old_stop_retries"
        )

        run("cancel-delay", "echo fail; exit 7", "unless-stopped")
        waiting = session.wait(lambda: phase("cancel-delay", "backoff"))
        deadline = waiting["restart"]["phase"]["plan"]["not_before"]
        session.command("stop", "cancel-delay")
        session.crash_daemon()
        session.start()
        positive_control("backoff-control")
        assert phase("cancel-delay", "suspended")["attempt"] == waiting["attempt"]
        assert session.inspect("cancel-delay")["restart"]["restarts"] == 0
        report["cancelled_deadline"] = deadline
        remove("cancel-delay")
        checked("manual_stop_during_backoff_cancels_the_retry_before_its_deadline")

        session.command("volume", "create", "data", "--size", "32MiB")
        volume_command = (
            COUNTER.replace("/tmp/count", "/data/count")
            + 'if [ "$n" -lt 3 ]; then exit 19; fi; exit 0'
        )
        run("volume", volume_command, options=("--mount", "volume=data,target=/data"))
        completed = session.wait(lambda: phase("volume", "finished"), timeout=40)
        assert completed["restart"]["restarts"] == 2
        assert len(history("volume")) == 3
        remove("volume")
        assert (
            session.command(
                "run",
                "--rm",
                "--entrypoint",
                "/bin/cat",
                "--mount",
                "volume=data,target=/data,mode=ro",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "app",
                "--",
                "/data/count",
            )
            == "3\n"
        )
        session.command("volume", "rm", "data")
        checked(
            "exclusive_named_volume_commits_survive_automatic_attempts_and_instance_removal"
        )

        run("uncertain", COUNTER + LOOP)
        session.wait(lambda: running("uncertain"))
        old, snapshot = remember("uncertain")
        os.kill(snapshot["vmm"]["process"]["pid"], signal.SIGKILL)
        blocked = session.wait(lambda: phase("uncertain", "blocked"))
        assert blocked["observed"]["kind"] == "unknown"
        assert blocked["attempt"] == old["attempt"]
        session.crash_daemon()
        session.start()
        positive_control("unknown-control")
        assert phase("uncertain", "blocked")["attempt"] == old["attempt"]
        assert session.inspect("uncertain")["restart"]["restarts"] == 0
        remove("uncertain")
        checked("on_failure_does_not_retry_an_unobserved_application_result")

        run("recover", COUNTER + LOOP, "unless-stopped")
        session.wait(lambda: running("recover"))
        old, snapshot = remember("recover")
        session.command("exec", "recover", "--", "/bin/busybox", "sync")
        old_vmm = snapshot["vmm"]["process"]
        os.kill(snapshot["supervisor"]["pid"], signal.SIGKILL)
        replacement = session.wait(
            lambda: (
                value
                if (value := session.inspect("recover"))["attempt"] != old["attempt"]
                and value["observed"]["kind"] == "running"
                else None
            ),
            timeout=30,
        )
        assert not process(old_vmm)
        remember("recover")
        session.wait(
            lambda: (
                session.command("exec", "recover", "--", "/bin/cat", "/tmp/count")
                == "2\n"
            )
        )
        assert history("recover")[0]["observed"]["kind"] == "unknown"
        assert replacement["restart"]["restarts"] == 1
        remove("recover")
        checked(
            "unless_stopped_quiesces_a_surviving_vmm_before_recovery_and_preserves_unknown_history"
        )

        declaration = root / "service.toml"
        service_program = COUNTER + 'if [ "$n" -eq 1 ]; then exit 23; fi; ' + LOOP
        declaration.write_text(
            'name="service"\nkind="service"\nimage="app"\nrestart="on-failure"\negress="none"\nentrypoint="/bin/sh"\n'
            + f'command=["-c",{json.dumps(service_program)}]\n'
            + '[resources]\nmemory="128MiB"\nwritable="32MiB"\n'
        )
        deployed = json.loads(session.command("deploy", declaration, "--json"))
        selected = deployed["instance"]["id"]
        session.wait(
            lambda: (
                running(selected)
                and session.inspect(selected)["restart"]["restarts"] == 1
            ),
            timeout=25,
        )
        reapplied = json.loads(session.command("deploy", declaration, "--json"))
        assert deployed["revision"] == reapplied["revision"]
        assert reapplied["instance"]["id"] == selected
        remember(selected)
        session.command("stop", selected)
        session.crash_daemon()
        session.start()
        assert (
            json.loads(session.command("deploy", declaration, "--json"))["instance"][
                "restart"
            ]["phase"]["kind"]
            == "suspended"
        )
        session.command("workload", "rm", "service")
        checked(
            "declarative_services_use_the_same_retry_engine_and_reapply_preserves_manual_stop"
        )

        if not args.faults:
            run("stable", COUNTER + 'if [ "$n" -lt 3 ]; then exit 17; fi; ' + LOOP)
            settled = session.wait(
                lambda: (
                    running("stable")
                    and session.inspect("stable")["restart"]["restarts"] == 2
                ),
                timeout=35,
            )
            assert settled
            print(
                "INFO: waiting for the unchanged 60-second stable-running backoff reset",
                flush=True,
            )
            reset = session.wait(
                lambda: (
                    value
                    if (value := session.inspect("stable"))["restart"]["consecutive"]
                    == 0
                    else None
                ),
                timeout=75,
            )
            remember("stable")
            assert reset["restart"]["restarts"] == 2
            session.command("exec", "stable", "--", "/bin/touch", "/tmp/quit")
            next_delay = session.wait(lambda: phase("stable", "backoff"))
            assert next_delay["restart"]["phase"]["plan"]["delay_ms"] == 1000
            remove("stable")
            checked(
                "sixty_seconds_of_real_stable_execution_reset_exponential_backoff_without_resetting_total_restarts"
            )

        if args.faults:
            capacity = faults / "restart_capacity_busy"
            capacity.touch()
            run("capacity", COUNTER + 'if [ "$n" -eq 1 ]; then exit 7; fi; ' + LOOP)
            waiting = session.wait(
                lambda: (
                    value
                    if (value := session.inspect("capacity"))
                    .get("restart", {})
                    .get("phase", {})
                    .get("waiting", {})
                    .get("kind")
                    == "capacity"
                    else None
                ),
                timeout=20,
            )
            original_plan = waiting["restart"]["phase"]["plan"]
            positive_control("capacity-control")
            assert session.inspect("capacity")["attempt"] == waiting["attempt"]
            assert len(history("capacity")) == 1
            session.crash_daemon()
            session.start()
            assert (
                session.inspect("capacity")["restart"]["phase"]["plan"] == original_plan
            )
            capacity.unlink()
            session.wait(
                lambda: (
                    running("capacity")
                    and session.inspect("capacity")["restart"]["restarts"] == 1
                ),
                timeout=20,
            )
            remember("capacity")
            remove("capacity")
            checked(
                "capacity_pressure_waits_with_one_durable_plan_and_no_failed_attempt_churn_then_recovers"
            )

            for checkpoint in (
                "restart_scheduled",
                "restart_ready",
                "restart_committed",
            ):
                flag = faults / checkpoint
                flag.touch()
                name = checkpoint
                run(name, COUNTER + 'if [ "$n" -eq 1 ]; then exit 7; fi; ' + LOOP)
                session.wait(lambda flag=flag: flag.with_suffix(".reached").exists())
                connection = sqlite3.connect(
                    f"file:{root / 'controller.db'}?mode=ro", uri=True
                )
                try:
                    saved = json.loads(
                        connection.execute(
                            "SELECT record FROM instances WHERE name=?", (name,)
                        ).fetchone()[0]
                    )
                finally:
                    connection.close()
                session.crash_daemon()
                flag.unlink()
                session.start()
                final = session.wait(
                    lambda name=name: (
                        value
                        if (value := session.inspect(name))["observed"]["kind"]
                        == "running"
                        and value["restart"]["restarts"] == 1
                        else None
                    ),
                    timeout=25,
                )
                remember(name)
                assert (
                    session.command("exec", name, "--", "/bin/cat", "/tmp/count")
                    == "2\n"
                )
                assert len(history(name)) == 2
                if checkpoint == "restart_committed":
                    assert final["attempt"] == saved["attempt"]
                remove(name)
                checked(
                    f"controller_loss_at_{checkpoint}_commits_one_replacement_attempt"
                )

            schedule_flag = faults / "restart_scheduled"
            ready_flag = faults / "restart_ready"
            schedule_flag.with_suffix(".reached").unlink(missing_ok=True)
            schedule_flag.touch()
            run("deadline", COUNTER + 'if [ "$n" -eq 1 ]; then exit 7; fi; ' + LOOP)
            session.wait(lambda: schedule_flag.with_suffix(".reached").exists())
            saved = session.inspect("deadline")
            old_plan = saved["restart"]["phase"]["plan"]
            session.crash_daemon()
            rewrite_record(
                root / "controller.db",
                "instances",
                "id",
                saved["id"],
                lambda value: value["restart"]["phase"]["plan"]["not_before"].update(
                    boot_id=str(uuid.uuid4())
                ),
            )
            ready_flag.with_suffix(".reached").unlink(missing_ok=True)
            ready_flag.touch()
            schedule_flag.unlink()
            session.start()
            session.wait(lambda: ready_flag.with_suffix(".reached").exists())
            rebased = session.inspect("deadline")["restart"]["phase"]["plan"]
            assert rebased["start_request"] == old_plan["start_request"]
            assert rebased["delay_ms"] == old_plan["delay_ms"]
            assert (
                rebased["not_before"]["boot_id"]
                == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            )
            session.crash_daemon()
            session.start()
            assert session.inspect("deadline")["restart"]["phase"]["plan"] == rebased
            ready_flag.unlink()
            session.wait(
                lambda: (
                    running("deadline")
                    and session.inspect("deadline")["restart"]["restarts"] == 1
                ),
                timeout=20,
            )
            remember("deadline")
            remove("deadline")
            checked(
                "a_prior_boot_deadline_rebases_once_and_keeps_retry_identity_across_controller_recovery"
            )

            admission = faults / "worker_admission_failed"
            schedule_flag.with_suffix(".reached").unlink(missing_ok=True)
            schedule_flag.touch()
            admission.touch()
            assert (
                "injected admission failure"
                in run("admission", COUNTER + LOOP, expected=1).stderr
            )
            first = session.wait(lambda: phase("admission", "backoff"))
            assert first["observed"]["stage"] == "admission"
            assert not (root / "instances" / first["id"] / "private.ext4").exists()
            admission.unlink()
            schedule_flag.unlink()
            session.wait(lambda: running("admission"), timeout=20)
            final, _ = remember("admission")
            assert final["attempt"] != first["attempt"]
            assert final["restart"]["restarts"] == 1
            assert (
                session.command("exec", "admission", "--", "/bin/cat", "/tmp/count")
                == "1\n"
            )
            history("admission")
            remove("admission")
            checked(
                "an_admission_failure_can_retry_before_the_first_disk_has_ever_been_allocated"
            )

            admission.touch()
            assert (
                "injected admission failure"
                in run("manual-admission", COUNTER + LOOP, "never", expected=1).stderr
            )
            admission.unlink()
            session.command("start", "manual-admission")
            session.wait(lambda: running("manual-admission"))
            remember("manual-admission")
            assert (
                session.command(
                    "exec", "manual-admission", "--", "/bin/cat", "/tmp/count"
                )
                == "1\n"
            )
            assert len(history("manual-admission")) == 2
            remove("manual-admission")
            checked(
                "explicit_start_can_recover_an_unallocated_admission_failure_without_enabling_a_policy"
            )

            schedule_flag.with_suffix(".reached").unlink(missing_ok=True)
            schedule_flag.touch()
            run("missing-disk", "exit 7")
            session.wait(lambda: schedule_flag.with_suffix(".reached").exists())
            saved = session.inspect("missing-disk")
            status = json.loads(
                (root / "attempts" / saved["attempt"] / "status.json").read_bytes()
            )
            session.wait(lambda: not process(status["supervisor"]))
            assert status["vmm"]["kind"] == "exited"
            (root / "instances" / saved["id"] / "private.ext4").unlink()
            schedule_flag.unlink()
            blocked = session.wait(lambda: phase("missing-disk", "blocked"))
            assert "writable disk is missing" in blocked["restart"]["phase"]["reason"]
            assert blocked["attempt"] == saved["attempt"]
            assert blocked["restart"]["restarts"] == 0
            remove("missing-disk")
            checked(
                "a_lost_disk_from_a_real_execution_blocks_retry_without_creating_an_empty_replacement"
            )

            declaration.write_text(
                declaration.read_text()
                .replace('restart="on-failure"', 'restart="unless-stopped"')
                .replace(json.dumps(service_program), json.dumps(COUNTER + LOOP))
            )
            deployed = json.loads(session.command("deploy", declaration, "--json"))
            selected = deployed["instance"]["id"]
            session.wait(lambda: running(selected))
            remember(selected)
            deletion = faults / "workload_deleting"
            deletion.touch()
            send(
                f"/v1/workloads/{deployed['workload']['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            assert phase(selected, "suspended")
            positive_control("deletion-control")
            assert session.inspect(selected)["restart"]["restarts"] == 0
            deletion.unlink()
            session.command("workload", "rm", deployed["workload"]["id"])
            checked(
                "declaration_removal_atomically_suppresses_policy_even_when_workload_teardown_is_paused"
            )

            run(
                "stale-running", COUNTER + 'if [ "$n" -eq 1 ]; then exit 7; fi; ' + LOOP
            )
            session.wait(
                lambda: (
                    running("stale-running")
                    and session.inspect("stale-running")["restart"]["restarts"] == 1
                ),
                timeout=25,
            )
            saved, snapshot = remember("stale-running")
            session.crash_daemon()
            os.kill(snapshot["vmm"]["process"]["pid"], signal.SIGKILL)
            wait_dead(snapshot["supervisor"], snapshot["vmm"]["process"])
            rewrite_record(
                root / "controller.db",
                "instances",
                "id",
                saved["id"],
                lambda value: value["restart"]["phase"].update(
                    running_since={
                        "boot_id": Path("/proc/sys/kernel/random/boot_id")
                        .read_text()
                        .strip(),
                        "millis": 0,
                    }
                ),
            )
            session.start()
            final = session.wait(lambda: phase("stale-running", "blocked"))
            assert final["restart"]["consecutive"] == 1
            remove("stale-running")
            checked(
                "fresh_worker_observation_prevents_a_stale_running_record_from_resetting_backoff_after_controller_loss"
            )

        for policy in ("on-failure", "unless-stopped"):
            name = f"prior-{policy}"
            run(name, COUNTER + LOOP, policy)
            session.wait(lambda name=name: running(name))
            saved, snapshot = remember(name)
            session.command("exec", name, "--", "/bin/busybox", "sync")
            session.crash_daemon()
            os.kill(snapshot["supervisor"]["pid"], signal.SIGKILL)
            os.kill(snapshot["vmm"]["process"]["pid"], signal.SIGKILL)
            wait_dead(snapshot["supervisor"], snapshot["vmm"]["process"])
            old_boot = str(uuid.uuid4())
            rewrite_record(
                root / "worker.db",
                "attempts",
                "id",
                saved["attempt"],
                lambda value, old_boot=old_boot: value.update(host_boot_id=old_boot),
            )
            status_path = root / "attempts" / saved["attempt"] / "status.json"
            status = json.loads(status_path.read_bytes())
            status["host_boot_id"] = old_boot
            status_path.write_text(json.dumps(status))
            session.start()
            if policy == "on-failure":
                final = session.wait(lambda name=name: phase(name, "blocked"))
                assert final["attempt"] == saved["attempt"]
                assert final["observed"]["kind"] == "unknown"
            else:
                final = session.wait(
                    lambda name=name, saved=saved: (
                        value
                        if (value := session.inspect(name))["attempt"]
                        != saved["attempt"]
                        and value["observed"]["kind"] == "running"
                        else None
                    ),
                    timeout=25,
                )
                _, recovered_snapshot = remember(name)
                assert final["restart"]["restarts"] == 1
                assert history(name)[0]["observed"]["kind"] == "unknown"
                session.command("stop", name)
                wait_dead(
                    recovered_snapshot["supervisor"],
                    recovered_snapshot["vmm"]["process"],
                )
                stopped = session.inspect(name)
                session.crash_daemon()
                stopped_boot = str(uuid.uuid4())
                rewrite_record(
                    root / "worker.db",
                    "attempts",
                    "id",
                    stopped["attempt"],
                    lambda value, stopped_boot=stopped_boot: value.update(
                        host_boot_id=stopped_boot
                    ),
                )
                stopped_status = root / "attempts" / stopped["attempt"] / "status.json"
                metadata = json.loads(stopped_status.read_bytes())
                metadata["host_boot_id"] = stopped_boot
                stopped_status.write_text(json.dumps(metadata))
                session.start()
                positive_control("boot-stop-control")
                assert phase(name, "suspended")["attempt"] == stopped["attempt"]
                checked(
                    "manual_stop_suppression_survives_a_prior_boot_record_without_restarting_execution"
                )
            remove(name)
            checked(
                f"{policy}_honors_its_unknown_outcome_rule_for_a_prior_boot_record_after_actual_process_death"
            )

        if args.older:
            legacy_root = Path(
                scratch.mkdtemp(prefix="cell-rpo-", default_dir="/var/tmp")
            )
            legacy_report = args.report_dir / "legacy"
            legacy_report.mkdir(mode=0o700)
            legacy = CliSession(
                args.older,
                legacy_root,
                legacy_report,
                args.diagnostic_unjailed,
                args.assets,
            )
            report["legacy_state_root"] = str(legacy_root)
            legacy.start()
            declined = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(legacy.socket_path),
                    "run",
                    "--restart",
                    "on-failure",
                    "--prepared",
                    str(args.prepared),
                ],
                check=False,
                capture_output=True,
                text=True,
                timeout=20,
                env=session.environment,
            )
            assert (
                declined.returncode == 1
                and "does not support automatic restart" in declined.stderr
            )
            assert json.loads(legacy.command("ps", "--json")) == []
            assert (
                json.loads(legacy.command("image", "usage", "--json"))["used_bytes"]
                == 0
            )
            legacy.command(
                "run",
                "-d",
                "--name",
                "legacy",
                "--prepared",
                args.prepared,
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "--",
                "/bin/sh",
                "-c",
                COUNTER + LOOP,
            )
            original = legacy.inspect("legacy")
            snapshot = json.loads(
                (
                    legacy_root / "attempts" / original["attempt"] / "status.json"
                ).read_bytes()
            )
            identities.extend([snapshot["supervisor"], snapshot["vmm"]["process"]])
            legacy.stop_daemon()
            replacement_binary = legacy.cell.with_suffix(".new")
            shutil.copyfile(session.cell, replacement_binary)
            replacement_binary.chmod(0o700)
            os.replace(replacement_binary, legacy.cell)
            legacy.start()
            adopted = legacy.inspect("legacy")
            assert adopted["attempt"] == original["attempt"]
            assert adopted.get("restart") is None
            legacy.stop_daemon()
            with (legacy_report / "downgrade.log").open("wb") as log:
                result = subprocess.run(
                    [
                        str(args.older),
                        "--socket",
                        str(legacy.socket_path),
                        "daemon",
                        "--state-dir",
                        str(legacy_root),
                        *(
                            ["--diagnostic-unjailed"]
                            if args.diagnostic_unjailed
                            else []
                        ),
                    ],
                    check=False,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=20,
                )
            assert result.returncode != 0
            assert (
                f"unsupported database schema {CONTROLLER_SCHEMA_VERSION}"
                in (legacy_report / "downgrade.log").read_text()
            )
            legacy.start()
            assert legacy.inspect("legacy")["attempt"] == original["attempt"]
            legacy.command("stop", "legacy")
            legacy.command("rm", "legacy")
            report["older_cell_sha256"] = digest(args.older)
            checked(
                "actual_legacy_preflight_upgrade_and_downgrade_preserve_a_live_instance_with_no_policy"
            )

        assert json.loads(session.command("ps", "--json")) == []
        assert all(not process(identity) for identity in identities)
        report["observed_processes"] = identities
        clean = True
    finally:
        for flag in faults.iterdir():
            if not flag.name.endswith(".reached"):
                flag.unlink()
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for workload in json.loads(session.command("workload", "ls", "--json")):
                    session.command("workload", "rm", workload["id"])
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - keep state if actual cleanup is unproven.
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
            if legacy is not None:
                try:
                    if legacy.daemon is not None and legacy.daemon.poll() is None:
                        for instance in json.loads(legacy.command("ps", "--json")):
                            legacy.command("stop", instance["id"])
                            legacy.command("rm", instance["id"])
                except Exception:  # noqa: BLE001 - retain the legacy directory too.
                    clean = False
                    traceback.print_exc()
                finally:
                    legacy.stop_daemon()
        if any(process(identity) for identity in identities):
            clean = False
        report["result"] = (
            ("diagnostic_pass" if args.diagnostic_unjailed else "pass")
            if clean
            else "failed"
        )
        report["state_root"] = None if clean else str(root)
        if legacy is not None:
            report["legacy_state_root"] = None if clean else str(legacy.root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
            if legacy is not None:
                shutil.rmtree(legacy.root)
        else:
            print(f"State retained at {root}", file=sys.stderr)
    print(f"PASS: {len(checks)} restart policy checks through real CLI and KVM")
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
