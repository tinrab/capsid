#!/usr/bin/env python3
"""Prove finite job results, bounded retry, uncertainty, and recovery with real KVM."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import CONTROLLER_SCHEMA_VERSION, digest
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent
COUNTER = 'n=0; if [ -e /tmp/count ]; then n=$(cat /tmp/count); fi; n=$((n+1)); echo "$n" > /tmp/count; echo "attempt-$n"; '
LOOP = "while :; do sleep 1; done"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--older", type=Path)
    parser.add_argument(
        "--faults",
        action="store_true",
        help="requires a CLI built with --features fault-injection",
    )
    parser.add_argument(
        "--recovery-only",
        action="store_true",
        help="run only the live-job controller-loss proof",
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--defer-persistent-storage",
        action="store_true",
        help="omit the named-volume case and report partial qualification",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-jobs-", default_dir="/var/tmp"))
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
    checks, identities, results = [], {}, {}
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "runs": results,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "faults_injected": args.faults,
        "deferred_checks": ["named_volume_persistence"]
        if args.defer_persistent_storage
        else [],
    }

    def checked(name):
        checks.append(name)
        print(f"PASS: {name}", flush=True)

    def remember():
        for path in (root / "attempts").glob("*/status.json"):
            try:
                value = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = [value["supervisor"]]
            if value.get("vmm", {}).get("kind") == "running":
                records.append(value["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def definition(name, command, *, settings="", extra="", volume=None):
        path = root / f"{name}.toml"
        text = (
            f'name = "{name}"\nkind = "job"\nimage = "{registry.authority}/test/app:latest"\n'
            f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(command)}]\n'
            'user = "0:0"\negress = "none"\n' + extra + "\n"
            '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
        )
        if settings:
            text += "[job]\n" + settings + "\n"
        if volume:
            text += f'[[mounts]]\nvolume = "{volume}"\ntarget = "/data"\n'
        path.write_text(text)
        return path

    def inspect(name):
        return json.loads(session.command("workload", "inspect", name))

    def state(name, kind):
        value = inspect(name)
        return value if value["job"]["state"]["kind"] == kind else None

    def running(name):
        value = inspect(name)
        return (
            value
            if value.get("instance")
            and value["instance"]["observed"]["kind"] == "running"
            else None
        )

    def deploy(path, *options, expected=0):
        return json.loads(
            session.command("deploy", path, "--json", *options, expected=expected)
        )

    def wait(name, expected=0, run=None):
        value = json.loads(
            session.command(
                "workload",
                "wait",
                name,
                "--json",
                *(["--run", run] if run else []),
                expected=expected,
            )
        )
        results[name] = value
        remember()
        return value

    def pause(name):
        flag = faults / name
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.touch()
        return flag

    def remove(name):
        remember()
        session.command("workload", "rm", name)

    try:
        session.start()
        for extra, settings in [
            ('restart = "on-failure"', ""),
            ('publish = ["9123:80"]', ""),
            ("", 'retry = "on-failure"\nmax_attempts = 17'),
            ("", 'retry = "never"\nmax_attempts = 2'),
        ]:
            session.execute(
                "deploy",
                definition("invalid", "exit 0", settings=settings, extra=extra),
                expected=1,
            )
        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert not registry.records
        checked("invalid_job_policies_fail_before_acquisition_or_declaration")

        path = definition(
            "survivor", COUNTER + "while [ ! -e /tmp/finish ]; do sleep 1; done; exit 0"
        )
        accepted = deploy(path, "-d")
        live = session.wait(lambda: running("survivor"), timeout=60)
        instance = live["instance"]
        session.wait(lambda: "attempt-1" in session.command("logs", instance["id"]))
        remember()
        lost_request = str(uuid.uuid4())
        connection = session.send(
            "/v1/workloads",
            {"request_id": lost_request, "spec": accepted["revision"]["spec"]},
        )
        assert connection.getresponse().status == 200
        connection.close()
        session.crash_daemon()
        session.start()
        assert inspect("survivor")["instance"]["attempt"] == instance["attempt"]
        assert (
            session.command("exec", instance["id"], "--", "/bin/cat", "/tmp/count")
            == "1\n"
        )
        session.command(
            "exec", instance["id"], "--", "/bin/busybox", "touch", "/tmp/finish"
        )
        completed = deploy(path, "--request-id", lost_request)
        assert completed["job_submission"]["id"] == accepted["job_submission"]["id"]
        assert completed["instance"]["attempt"] == instance["attempt"]
        assert completed["job_submission"]["attempts"] == 1
        remove("survivor")
        checked(
            "live_job_survives_controller_loss_and_lost_response_with_one_attempt_and_no_duplicate_execution"
        )
        if args.recovery_only:
            session.wait(
                lambda: all(not process(record) for record in identities.values())
            )
            clean = True
            return 0
        path = definition("once", COUNTER + "sleep 1; exit 0")
        original_path = root / "original-once.toml"
        original_path.write_text(path.read_text())
        request = str(uuid.uuid4())
        first = deploy(path, "--request-id", request)
        job = first["job_submission"]
        assert job["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        assert job["attempts"] == 1
        instance = first["instance"]
        assert "attempt-1" in session.command("logs", instance["id"])
        assert (
            "finite job" in session.execute("start", instance["id"], expected=1).stderr
        )
        requests_before = len(registry.records)
        session.crash_daemon()
        session.start()
        again = deploy(path)
        assert again["job_submission"] == job
        assert again["instance"]["attempt"] == instance["attempt"]
        assert len(registry.records) == requests_before
        checked(
            "successful_job_retains_exit_logs_and_identity_across_reapply_and_controller_loss"
        )

        changed = definition("once", "exit 1")
        assert "immutable" in session.execute("deploy", changed, expected=1).stderr
        session.execute(
            "workload", "rollback", "once", first["revision"]["id"], expected=1
        )
        path = definition("once", COUNTER + "sleep 1; exit 0")
        retry_request = str(uuid.uuid4())
        registry.selected = registry.other
        retried = json.loads(
            session.command(
                "workload", "retry", "once", "--request-id", retry_request, "--json"
            )
        )
        assert retried["job_submission"]["id"] != job["id"]
        assert retried["instance"]["id"] == instance["id"]
        assert retried["instance"]["spec"]["image"] == instance["spec"]["image"]
        assert len(registry.records) == requests_before
        registry.selected = registry.primary
        assert retried["instance"]["attempt"] != instance["attempt"]
        assert "attempt-2" in session.command("logs", instance["id"])
        assert deploy(path, "--request-id", request)["job_submission"] == job
        assert wait("once", run=job["id"]) == job
        runs = json.loads(session.command("workload", "runs", "once", "--json"))
        assert len(runs) == 2
        assert deploy(path)["job_submission"] == retried["job_submission"]
        assert (
            json.loads(
                session.command(
                    "workload", "retry", "once", "--request-id", retry_request, "--json"
                )
            )["job_submission"]
            == retried["job_submission"]
        )
        checked(
            "explicit_retry_retains_private_disk_and_pinned_image_with_separate_replayable_run_results"
        )
        remove("once")
        replacement = deploy(definition("once", "exit 41"), expected=41)
        assert replacement["workload"]["id"] != first["workload"]["id"]
        replay = deploy(original_path, "--request-id", request)
        assert replay["job_submission"] == job
        assert replay["workload"]["id"] == first["workload"]["id"]
        assert inspect("once")["job"] == replacement["job_submission"]
        remove("once")
        checked(
            "old_deploy_receipt_returns_original_result_without_retargeting_a_reused_name"
        )

        for name, command, code in [
            ("failed", "echo failed; exit 17", 17),
            ("signal", "kill -TERM $$", 143),
            ("launch", "exec /missing-job-command", 127),
        ]:
            value = deploy(definition(name, command), expected=code)
            assert value["job_submission"]["attempts"] == 1
            wait(name, expected=code)
            remove(name)
        checked(
            "foreground_deploy_and_later_wait_preserve_nonzero_and_signal_exit_results"
        )

        missing = definition("startup", "unused")
        missing.write_text(
            missing.read_text().replace(
                'entrypoint = "/bin/sh"', 'entrypoint = "/missing-job-command"'
            )
        )
        failed = deploy(missing, expected=125)
        assert failed["job_submission"]["state"]["result"]["kind"] == "failed"
        wait("startup", expected=125)
        remove("startup")
        checked(
            "failed_process_creation_is_retained_as_failure_without_inventing_an_application_exit"
        )

        settings = 'retry = "on-failure"\nmax_attempts = 3\nbackoff_ms = 100'
        value = deploy(
            definition("eventual", COUNTER + '[ "$n" -ge 3 ]', settings=settings)
        )
        assert value["job_submission"]["attempts"] == 3
        assert "attempt-3" in session.command("logs", value["instance"]["id"])
        assert (
            len(
                json.loads(
                    session.command("attempts", value["instance"]["id"], "--json")
                )
            )
            == 3
        )
        checked(
            "known_failures_retry_to_success_with_bounded_attempts_and_retained_writable_state"
        )
        remove("eventual")

        exhausted = deploy(
            definition("exhausted", COUNTER + "exit 23", settings=settings), expected=23
        )
        assert exhausted["job_submission"]["attempts"] == 3
        assert (
            deploy(root / "exhausted.toml", expected=23)["job_submission"]
            == exhausted["job_submission"]
        )
        remove("exhausted")
        checked("exhausted_retry_budget_is_terminal_and_reapply_never_resets_it")

        timed = deploy(
            definition("timed", LOOP, settings="timeout_ms = 2000"), expected=124
        )
        assert timed["job_submission"]["state"]["result"]["kind"] == "timed_out"
        remember()
        assert timed["instance"]["observed"]["kind"] in ("stopped", "failed")
        snapshot = json.loads(
            (
                root / "attempts" / timed["instance"]["attempt"] / "status.json"
            ).read_bytes()
        )
        assert snapshot["vmm"]["kind"] != "running"
        remove("timed")
        checked("attempt_timeout_reports_124_only_after_actual_vm_termination")

        definition_path = definition("uncertain", COUNTER + LOOP, settings=settings)
        deploy(definition_path, "-d")
        live = session.wait(lambda: running("uncertain"))
        session.wait(
            lambda: "attempt-1" in session.command("logs", live["instance"]["id"])
        )
        session.command("exec", live["instance"]["id"], "--", "/bin/busybox", "sync")
        remember()
        snapshot = json.loads(
            (
                root / "attempts" / live["instance"]["attempt"] / "status.json"
            ).read_bytes()
        )
        os.kill(snapshot["supervisor"]["pid"], signal.SIGKILL)
        uncertain = session.wait(lambda: state("uncertain", "unknown"))
        session.crash_daemon()
        session.start()
        assert wait("uncertain", expected=125)["id"] == uncertain["job"]["id"]
        assert (
            inspect("uncertain")["instance"]["attempt"] == live["instance"]["attempt"]
        )
        assert process(snapshot["vmm"]["process"]), (
            "positive control: old VMM must survive until acknowledged retry"
        )
        assert (
            "allow-unknown"
            in session.execute("workload", "retry", "uncertain", expected=1).stderr
        )
        retried = json.loads(
            session.command(
                "workload", "retry", "uncertain", "--allow-unknown", "-d", "--json"
            )
        )
        replacement = session.wait(
            lambda: (
                value
                if (value := running("uncertain"))
                and value["instance"]["attempt"] != live["instance"]["attempt"]
                else None
            ),
            timeout=30,
        )
        assert not process(snapshot["vmm"]["process"])
        session.wait(
            lambda: (
                "attempt-2" in session.command("logs", replacement["instance"]["id"])
            )
        )
        history = json.loads(
            session.command("attempts", replacement["instance"]["id"], "--json")
        )
        assert history[0]["observed"]["kind"] == "unknown"
        assert (
            wait("uncertain", run=uncertain["job"]["id"], expected=125)["state"]["kind"]
            == "unknown"
        )
        session.command("stop", replacement["instance"]["id"])
        wait("uncertain", expected=130)
        remove("uncertain")
        checked(
            "unknown_never_autoretries_and_acknowledged_retry_fences_surviving_vm_and_retains_uncertainty"
        )

        if args.defer_persistent_storage:
            print("DEFERRED: persistent named-volume acceptance", flush=True)
        else:
            session.command("volume", "create", "results", "--size", "32MiB")
            value = deploy(
                definition(
                    "writer",
                    "echo committed > /data/result; /bin/busybox sync",
                    volume="results",
                )
            )
            remove("writer")
            value = deploy(
                definition(
                    "reader", 'test "$(cat /data/result)" = committed', volume="results"
                )
            )
            remove("reader")
            session.command("volume", "rm", "results")
            checked(
                "finite_job_named_volume_result_survives_instance_removal_and_is_readable_by_another_job"
            )

        if args.faults:
            scheduled = pause("job_retry_scheduled")
            deploy(definition("paused", COUNTER + "exit 19", settings=settings), "-d")
            session.wait(lambda: scheduled.with_suffix(".reached").exists())
            paused = inspect("paused")
            remember()
            session.crash_daemon()
            session.start()
            assert inspect("paused")["job"]["state"] == paused["job"]["state"]
            session.command("stop", paused["instance"]["id"])
            wait("paused", expected=130)
            scheduled.unlink()
            capacity = pause("job_capacity")
            retry = json.loads(
                session.command("workload", "retry", "paused", "-d", "--json")
            )
            session.wait(lambda: capacity.with_suffix(".reached").exists())
            assert (
                inspect("paused")["instance"]["attempt"]
                == paused["instance"]["attempt"]
            )
            assert inspect("paused")["job"]["attempts"] == 0
            session.crash_daemon()
            session.start()
            capacity.unlink()
            wait("paused", expected=19)
            assert inspect("paused")["job"]["attempts"] == 3
            assert retry["job_submission"]["id"] == inspect("paused")["job"]["id"]
            remove("paused")
            checked(
                "durable_backoff_manual_stop_and_capacity_wait_survive_controller_loss_without_spending_attempts"
            )

            finished = deploy(definition("storage", COUNTER + "exit 0"))
            ready = pause("job_retry_ready")
            session.command("workload", "retry", "storage", "-d")
            session.wait(lambda: ready.with_suffix(".reached").exists())
            private = root / "instances" / finished["instance"]["id"] / "private.ext4"
            saved = private.with_suffix(".saved")
            private.rename(saved)
            session.wait(
                lambda: (
                    "writable disk is missing"
                    in (inspect("storage")["job"]["state"].get("blocked") or "")
                )
            )
            ready.unlink()
            assert (
                inspect("storage")["instance"]["attempt"]
                == finished["instance"]["attempt"]
            )
            assert not private.exists()
            control = deploy(definition("control", "exit 0"))
            assert control["job_submission"]["state"]["result"]["outcome"]["value"] == 0
            remove("control")
            saved.rename(private)
            wait("storage")
            assert "attempt-2" in session.command("logs", finished["instance"]["id"])
            remove("storage")
            checked(
                "missing_retained_disk_blocks_only_its_job_without_recreating_empty_storage_or_starving_other_jobs"
            )

        if args.older:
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
            )
            report["older_cell_sha256"] = digest(args.older)
            session.start()
            checked("actual_previous_controller_rejects_finite_job_schema")
        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert json.loads(session.command("ps", "--json")) == []
        session.wait(lambda: all(not process(record) for record in identities.values()))
        checked("all_owned_instances_and_observed_processes_are_removed")
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        for flag in faults.iterdir():
            if not flag.name.endswith(".reached"):
                flag.unlink()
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
            (
                "diagnostic_partial"
                if args.defer_persistent_storage
                else "diagnostic_pass"
            )
            if clean and args.diagnostic_unjailed
            else ("partial" if args.defer_persistent_storage else "pass")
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
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
