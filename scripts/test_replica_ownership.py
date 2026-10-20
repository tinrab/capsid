#!/usr/bin/env python3
"""Upgrade real legacy services and a job without replacing their execution."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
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
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument(
        "--older-schema", type=int, choices=[16, 17, 18, 19], default=16
    )
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-replicas-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/identity"
    )
    session = CliSession(
        args.older,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", registry.authority),
    )
    old_binary = session.cell
    current = root / "test-bin/current"
    shutil.copyfile(args.cell, current)
    current.chmod(0o700)
    checks, identities = [], {}
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "driver_sha256": digest(Path(__file__)),
        "cell_sha256": digest(current),
        "older_cell_sha256": digest(old_binary),
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def inspect(name):
        return json.loads(session.command("workload", "inspect", name))

    def deploy(path, *options):
        return json.loads(session.command("deploy", path, "--json", *options))

    def definition(
        name, command, *, value="v1", port=None, missing=False, volume=None, job=False
    ):
        path = root / f"{name}-{value}.toml"
        text = (
            f'name = "{name}"\nkind = "{"job" if job else "service"}"\n'
            f'image = "{registry.authority}/test/app:latest"\n'
            f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(command)}]\n'
            'user = "0:0"\negress = "none"\nrestart = "never"\n'
        )
        if port:
            text += f'publish = ["{port}:8080"]\n'
        text += (
            f'[environment]\nVALUE = "{value}"\n'
            '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
        )
        if port:
            text += (
                '[readiness]\nkind = "http"\nport = 8080\n'
                f'path = "{"/absent" if missing else "/data"}"\ninterval_ms = 100\ntimeout_ms = 100\n'
                "[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 1000\n"
            )
        if volume:
            text += f'[[mounts]]\nvolume = "{volume}"\ntarget = "/data"\n'
        path.write_text(text)
        return path

    def schema():
        with sqlite3.connect(root / "controller.db") as connection:
            return connection.execute("PRAGMA user_version").fetchone()[0]

    def remember():
        for path in [
            *(root / "attempts").glob("*/status.json"),
            *(root / "publishers").glob("*/status.json"),
            *(root / "preparations").glob("*/status.json"),
        ]:
            try:
                snapshot = json.loads(path.read_bytes())
            except FileNotFoundError:
                continue
            records = (
                [snapshot["process"]]
                if "process" in snapshot
                else [snapshot["supervisor"]]
            )
            if snapshot.get("vmm", {}).get("kind") == "running":
                records.append(snapshot["vmm"]["process"])
            for record in records:
                identities[(record["pid"], record["start_ticks"])] = record

    def finished_update():
        value = inspect("web")
        return (
            value
            if value["workload"]["replicas"][0]["rollout"]["phase"]["kind"]
            == "succeeded"
            else None
        )

    try:
        session.start()
        assert schema() == args.older_schema, "--older must match --older-schema"
        session.command("volume", "create", "data", "--size", "32MiB")
        volume = json.loads(session.command("volume", "inspect", "data"))["volume"][
            "id"
        ]
        writer_path = definition(
            "stopped",
            "echo boot >> /tmp/boots; echo persistent > /data/marker; while :; do sleep 1; done",
            volume="data",
        )
        writer_request = str(uuid.uuid4())
        writer = deploy(writer_path, "--request-id", writer_request)
        session.command("stop", writer["instance"]["id"])
        writer = inspect("stopped")
        assert writer["instance"]["observed"]["kind"] == "stopped"
        job_path = definition("finished", "echo completed; exit 0", job=True)
        job_request = str(uuid.uuid4())
        job = deploy(job_path, "--request-id", job_request)
        port = unused_port()
        first_path = definition("web", SERVER, port=port)
        first_request = str(uuid.uuid4())
        first = deploy(first_path, "--request-id", first_request)
        session.wait(lambda: fetch(port) == b"v1\n")
        update_path = definition("web", SERVER, port=port, value="v2", missing=True)
        update_request = str(uuid.uuid4())
        deploy(update_path, "-d", "--request-id", update_request)

        def unready():
            value = inspect("web")
            candidate = value.get("candidate")
            return (
                value
                if candidate
                and candidate["observed"]["kind"] == "running"
                and not candidate["observed"]["application_ready"]
                else None
            )

        before = session.wait(unready, timeout=40)
        legacy_replica = (
            before["workload"]["replicas"][0]
            if args.older_schema >= 17
            else before["workload"]
        )
        assert legacy_replica["rollout"]["phase"]["kind"] == "starting"
        remember()
        retained_processes = [
            record for record in identities.values() if process(record)
        ]
        report["legacy"] = {
            "web": before,
            "stopped": writer,
            "job": job,
            "volume": volume,
        }
        checked(
            "actual_legacy_controller_created_running_rollout_manually_stopped_volume_and_completed_job"
        )

        session.cell = current
        rejected = session.execute("deploy", first_path, "-d", expected=1)
        assert "upgrade the daemon" in rejected.stderr
        checked("new_cli_rejects_old_daemon_before_changing_deployment")
        assert schema() == args.older_schema
        session.cell = old_binary
        assert inspect("web")["workload"] == before["workload"]
        session.stop_daemon()
        session.cell = current
        session.start()
        assert schema() == CONTROLLER_SCHEMA_VERSION
        after = inspect("web")
        replica = after["workload"]["replicas"][0]
        assert len(after["workload"]["replicas"]) == 1
        assert after["workload"]["state"] == {"kind": "active"}
        assert after["workload"]["desired_replicas"] == 1
        assert (
            after["workload"]["revision"]
            == legacy_replica["rollout"]["selection"]["revision"]
        )
        assert replica["revision"] == legacy_replica["revision"]
        assert replica["run_request"] == legacy_replica["run_request"]

        def execution_fields(rollout):
            return {
                key: value
                for key, value in rollout.items()
                if key not in ("rollback", "generation", "previous_generation")
            }

        assert execution_fields(replica["rollout"]) == execution_fields(
            legacy_replica["rollout"]
        )
        assert (
            replica["rollout"]["generation"] == after["workload"]["template_generation"]
        )
        if args.older_schema >= 17:
            assert replica["id"] == legacy_replica["id"]
        if args.older_schema >= 18:
            assert after["source"] == before["source"]
        assert after["source"]["state"]["kind"] == "ready"
        assert after["source"]["state"]["resolved"] == before["candidate"]["spec"]
        assert (
            after["source"]["request_id"]
            != replica["rollout"]["selection"]["run_request"]
        )
        for key in ("id", "attempt", "spec"):
            assert after["instance"][key] == before["instance"][key]
            assert after["candidate"][key] == before["candidate"][key]
        assert after["publication"]["process"] == before["publication"]["process"]
        assert all(process(record) for record in retained_processes)
        assert fetch(port) == b"v1\n"
        expected_wire = 2 if args.older_schema >= 19 else 1
        assert after["publication"].get("route_set_version") == (
            2 if expected_wire == 2 else None
        )
        assert (
            json.loads(
                (
                    root / "publishers" / after["workload"]["id"] / "route.json"
                ).read_bytes()
            )["version"]
            == expected_wire
        )
        assert (
            "run_request" not in after["workload"]
            and "rollout" not in after["workload"]
        )
        report["migrated"] = after
        checked(
            "migration_preserves_both_live_attempts_publisher_pinned_selection_and_pending_rollout"
        )
        rejected_scale_request = str(uuid.uuid4())
        if args.older_schema < 19:
            rejected = session.execute(
                "scale",
                "web",
                "--replicas",
                "2",
                "-d",
                "--request-id",
                rejected_scale_request,
                expected=1,
            )
            assert "lacks safe scaling capabilities" in rejected.stderr
            assert inspect("web")["workload"] == after["workload"]
            with sqlite3.connect(root / "controller.db") as connection:
                assert (
                    connection.execute(
                        "SELECT COUNT(*) FROM workload_requests WHERE request=?",
                        (rejected_scale_request,),
                    ).fetchone()[0]
                    == 0
                )
            checked(
                "live_legacy_publisher_rejects_multi_replica_scale_before_count_launch_or_receipt_mutation"
            )

        stopped = inspect("stopped")
        assert stopped["instance"]["id"] == writer["instance"]["id"]
        assert stopped["instance"]["attempt"] == writer["instance"]["attempt"]
        assert stopped["instance"]["observed"]["kind"] == "stopped"
        assert inspect("finished")["job"] == job["job"]
        assert (
            json.loads(session.command("workload", "wait", "finished", "--json"))
            == job["job"]
        )
        assert (
            deploy(job_path, "--request-id", job_request)["job_submission"]
            == job["job_submission"]
        )
        replay = deploy(first_path, "--request-id", first_request)
        assert replay["submission"]["revision"] == first["submission"]["revision"]
        assert replay["submission"]["replicas"] == 1
        assert replay["submission"]["generation"] == 0
        assert replay["workload"] == after["workload"]
        assert (
            deploy(writer_path, "--request-id", writer_request)["instance"]["observed"][
                "kind"
            ]
            == "stopped"
        )
        checked(
            "manual_stop_job_result_and_original_deploy_receipts_survive_upgrade_without_rerun"
        )

        # Reopening must preserve the new replica identity and old VM identities.
        session.crash_daemon()
        session.start()
        assert inspect("web")["workload"] == after["workload"]
        assert inspect("web")["source"] == after["source"]
        assert (
            inspect("stopped")["workload"]["replicas"][0]["id"]
            == stopped["workload"]["replicas"][0]["id"]
        )
        assert all(process(record) for record in retained_processes)
        session.command(
            "exec",
            after["candidate"]["id"],
            "--",
            "/bin/sh",
            "-c",
            "echo ready > /tmp/www/absent",
        )
        promoted = session.wait(finished_update, timeout=40)
        assert promoted["instance"]["id"] == before["candidate"]["id"]
        assert promoted["workload"]["replicas"][0]["id"] == replica["id"]
        session.wait(lambda: fetch(port) == b"v2\n")
        replayed_update = deploy(update_path, "--request-id", update_request)[
            "submission"
        ]
        assert (
            replayed_update["revision"]
            == legacy_replica["rollout"]["selection"]["revision"]
        )
        assert replayed_update["replicas"] == 1 and replayed_update["generation"] == 1
        registry.selected = registry.other
        registry_before = len(registry.records)
        rolled = json.loads(
            session.command(
                "workload", "rollback", "web", first["revision"]["id"], "--json"
            )
        )
        assert rolled["workload"]["replicas"][0]["id"] == replica["id"]
        assert rolled["instance"]["id"] != first["instance"]["id"]
        assert rolled["instance"]["spec"]["image"] == first["instance"]["spec"]["image"]
        assert len(registry.records) == registry_before
        session.wait(lambda: fetch(port) == b"v1\n")
        checked(
            "replica_identity_survives_reopen_pending_update_completion_and_pinned_rollback"
        )
        before_recovery = inspect("web")
        remember()
        os.kill(before_recovery["publication"]["process"]["pid"], signal.SIGKILL)
        recovered = session.wait(
            lambda: (
                value
                if (value := inspect("web"))["publication"].get("route_set_version")
                == 2
                and value["publication"]["bound"]
                else None
            ),
            timeout=15,
        )
        assert recovered["instance"]["id"] == before_recovery["instance"]["id"]
        assert (
            recovered["instance"]["attempt"] == before_recovery["instance"]["attempt"]
        )
        session.wait(lambda: fetch(port) == b"v1\n")
        remember()
        checked(
            "legacy_publisher_keeps_single_target_wire_until_recovery_then_negotiates_route_sets_without_vm_restart"
        )
        registry_before = len(registry.records)
        scaled = json.loads(
            session.command(
                "scale",
                "web",
                "--replicas",
                "2",
                "--request-id",
                rejected_scale_request,
                "--json",
            )
        )
        session.wait(lambda: len(inspect("web")["publication"]["targets"]) == 2)
        assert (
            scaled["workload"]["desired_replicas"] == 2 and len(scaled["replicas"]) == 2
        )
        assert scaled["replicas"][0]["instance"]["id"] == recovered["instance"]["id"]
        assert (
            scaled["replicas"][0]["instance"]["attempt"]
            == recovered["instance"]["attempt"]
        )
        assert scaled["replicas"][1]["instance"]["id"] != recovered["instance"]["id"]
        assert all(
            entry["instance"]["spec"]["image"] == recovered["instance"]["spec"]["image"]
            for entry in scaled["replicas"]
        )
        assert (
            scaled["source"] == recovered["source"]
            and len(registry.records) == registry_before
        )
        assert scaled["publication"]["process"] == recovered["publication"]["process"]
        remember()
        checked(
            "publisher_recovery_admits_previously_rejected_scale_using_legacy_revision_pin_without_replacing_original_vm"
        )

        session.command("start", writer["instance"]["id"])
        assert (
            session.command(
                "exec", writer["instance"]["id"], "--", "/bin/cat", "/tmp/boots"
            )
            == "boot\nboot\n"
        )
        assert (
            session.command(
                "exec", writer["instance"]["id"], "--", "/bin/cat", "/data/marker"
            )
            == "persistent\n"
        )
        assert (
            json.loads(session.command("volume", "inspect", "data"))["volume"]["id"]
            == volume
        )
        checked(
            "explicit_start_preserves_retained_private_disk_and_original_named_volume"
        )

        remember()
        for name in ("web", "stopped", "finished"):
            session.command("workload", "rm", name)
        session.command("volume", "rm", "data")
        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert json.loads(session.command("ps", "--json")) == []
        session.wait(lambda: all(not process(record) for record in identities.values()))
        session.stop_daemon()
        rejected = subprocess.run(
            [
                str(old_binary),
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
        checked(
            "all_owned_processes_removed_and_real_older_controller_rejects_upgraded_schema"
        )
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        try:
            if session.daemon is None or session.daemon.poll() is not None:
                session.cell = current
                session.start()
            remember()
            for workload in json.loads(session.command("workload", "ls", "--json")):
                session.command("workload", "rm", workload["id"])
            for volume_record in json.loads(session.command("volume", "ls", "--json")):
                session.command("volume", "rm", volume_record["id"])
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
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} replica ownership upgrade checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
