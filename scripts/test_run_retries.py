#!/usr/bin/env python3
"""Exercise named CLI creation retries across restart, eviction, and name reuse."""

import argparse
import copy
import json
import os
import shutil
import sqlite3
import sys
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import CONTROLLER_SCHEMA_VERSION, digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument(
        "--other-archive", type=Path, default=REPO / "fixtures/oci/nonroot.oci.tar"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-run-retry-", default_dir="/var/tmp"))
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    clean, checks, evidence = False, [], {}
    request_id = str(uuid.uuid4())

    def run(
        *options,
        request=request_id,
        name="original",
        image="hello",
        argv=(),
        expected=0,
    ):
        command = [
            "run",
            "--name",
            name,
            "--request-id",
            request,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
            *options,
            image,
        ]
        if argv:
            command += ["--", *argv]
        return session.execute(*command, expected=expected)

    def identity(record):
        return f"instance {record['id']} attempt {record['attempt']} operation {record['operation']}"

    def get_instance(name):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request("GET", f"/v1/instances/{name}")
            response = connection.getresponse()
            data = response.read()
            return json.loads(data) if response.status == 200 else None
        finally:
            connection.close()

    def post(path, data, expected=200):
        connection = session.send(path, data)
        try:
            response = connection.getresponse()
            data = response.read()
            assert response.status == expected, (response.status, data)
            return json.loads(data)
        finally:
            connection.close()

    try:
        # A retained version-1 request has no record of its original image alias.
        legacy_id, legacy_attempt, legacy_operation, legacy_request = (
            str(uuid.uuid4()) for _ in range(4)
        )
        legacy_spec = {
            "name": "legacy",
            "image": "f" * 64,
            "argv": ["/app"],
            "env": {},
            "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 64},
        }
        legacy_instance = {
            "id": legacy_id,
            "attempt": legacy_attempt,
            "spec": legacy_spec,
            "desired": "absent",
            "observed": {"kind": "removed"},
            "operation": legacy_operation,
        }
        legacy_action = {
            "id": legacy_operation,
            "request": legacy_request,
            "instance": legacy_id,
            "action": "create",
            "state": {"kind": "complete"},
        }
        connection = sqlite3.connect(root / "controller.db")
        try:
            connection.executescript(
                "CREATE TABLE instances(id TEXT PRIMARY KEY,name TEXT UNIQUE,creation_request TEXT UNIQUE NOT NULL,record TEXT NOT NULL); CREATE TABLE operations(id TEXT PRIMARY KEY,request TEXT UNIQUE NOT NULL,record TEXT NOT NULL); PRAGMA user_version=1;"
            )
            connection.execute(
                "INSERT INTO instances VALUES(?,NULL,?,?)",
                (legacy_id, legacy_request, json.dumps(legacy_instance)),
            )
            connection.execute(
                "INSERT INTO operations VALUES(?,?,?)",
                (legacy_operation, legacy_request, json.dumps(legacy_action)),
            )
            connection.commit()
        finally:
            connection.close()
        session.start()
        connection = sqlite3.connect(root / "controller.db")
        try:
            assert connection.execute("PRAGMA user_version").fetchone() == (
                CONTROLLER_SCHEMA_VERSION,
            )
        finally:
            connection.close()
        legacy = post(
            "/v1/instances", {"request_id": legacy_request, "spec": legacy_spec}
        )
        assert (
            legacy["instance"]["id"] == legacy_id
            and legacy["instance"]["creation_input"] is None
        )
        assert legacy["instance"]["observed"]["kind"] == "removed"
        legacy_run = {
            "name": "legacy",
            "image": "not-recorded",
            "argv": [],
            "entrypoint": None,
            "environment": {},
            "working_directory": None,
            "user": None,
            "stop_signal": None,
            "resources": legacy_spec["resources"],
        }
        post(
            "/v1/runs", {"request_id": legacy_request, "run": legacy_run}, expected=409
        )
        assert json.loads(session.command("ps", "--json")) == []
        checks += [
            "version_one_controller_upgrades_and_preserves_resolved_request_tombstones",
            "legacy_named_input_is_not_invented_during_retry",
        ]
        session.command("image", "import", args.archive, "--name", "hello")
        first = run()
        assert first.stdout == "works\n", first
        original = session.inspect("original")
        assert identity(original) in first.stderr, first.stderr
        assert original["creation_input"]["run"]["image"] == "hello"
        selected = json.loads(session.command("image", "inspect", "hello"))
        assert (
            original["creation_input"]["manifest"]
            == selected["preparation"]["state"]["image"]["manifest"]
        )
        assert (
            original["spec"]["image"] == selected["preparation"]["state"]["image"]["id"]
        )
        evidence["original"] = original
        checks.append("original_request_and_oci_selection_are_persisted_with_instance")

        repeated = run()
        assert repeated.stdout == "works\n" and identity(original) in repeated.stderr
        detached = run("-d")
        assert detached.stdout == "original\n" and identity(original) in detached.stderr
        assert len(json.loads(session.command("ps", "--json"))) == 1
        assert len(list((root / "attempts").iterdir())) == 1
        checks += [
            "same_cli_request_returns_original_attempt_and_output",
            "attachment_preference_does_not_change_launch_input",
        ]

        conflicts = [
            (("--entrypoint", "/bin/echo"), {}),
            (("--entrypoint", ""), {}),
            (("--env", "EXPLICIT=value"), {}),
            (("--workdir", "/"), {}),
            (("--user", "0"), {}),
            (("--stop-signal", "TERM"), {}),
            (("--cpus", 2), {}),
            ((), {"name": "changed"}),
            ((), {"image": "alias-that-does-not-exist"}),
            ((), {"argv": ["different-command"]}),
        ]
        for options, changes in conflicts:
            result = run(*options, expected=1, **changes)
            assert (
                "409" in result.stderr and "different creation input" in result.stderr
            ), result.stderr
        for field, value in (("memory_mib", 256), ("writable_mib", 96)):
            changed = copy.deepcopy(original["creation_input"]["run"])
            changed["resources"][field] = value
            assert (
                "different creation input"
                in post(
                    "/v1/runs", {"request_id": request_id, "run": changed}, expected=409
                )["error"]
            )
        post(
            "/v1/instances",
            {"request_id": request_id, "spec": original["spec"]},
            expected=409,
        )
        assert len(json.loads(session.command("ps", "--json"))) == 1
        assert len(list((root / "attempts").iterdir())) == 1
        checks += [
            "changed_launch_options_conflict_before_name_resolution",
            "request_identity_cannot_switch_between_named_and_resolved_inputs",
        ]

        failed_request = str(uuid.uuid4())
        failed_launch = run(
            "--entrypoint",
            "/missing-application",
            request=failed_request,
            name="failed-launch",
            expected=1,
        )
        failure = session.inspect("failed-launch")
        assert (
            failure["observed"]["kind"] == "failed"
            and identity(failure) in failed_launch.stderr
        )
        session.command("rm", "failed-launch")
        checks.append("failed_launch_keeps_original_creation_input_and_operation")

        session.crash_daemon()
        session.start()
        repeated = run()
        assert repeated.stdout == "works\n" and identity(original) in repeated.stderr
        checks.append("cli_retry_after_daemon_loss_preserves_original_resolution")

        lost_request = str(uuid.uuid4())
        lost_run = copy.deepcopy(original["creation_input"]["run"])
        lost_run["name"] = "lost-response"
        connection = session.send(
            "/v1/runs", {"request_id": lost_request, "run": lost_run}
        )
        # Establish persistence without ever reading the creation response.
        lost = session.wait(lambda: get_instance("lost-response"))
        connection.close()
        retried = run(request=lost_request, name="lost-response")
        assert retried.stdout == "works\n" and identity(lost) in retried.stderr
        session.command("rm", "lost-response")
        checks.append("lost_named_creation_response_does_not_create_another_attempt")

        concurrent_request = str(uuid.uuid4())
        generated = f"cell-{concurrent_request}"
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(
                executor.map(
                    lambda _: session.execute(
                        "run",
                        "--request-id",
                        concurrent_request,
                        "--memory-mib",
                        128,
                        "--writable-mib",
                        64,
                        "hello",
                    ),
                    range(2),
                )
            )
        concurrent = session.inspect(generated)
        assert all(
            value.stdout == "works\n" and identity(concurrent) in value.stderr
            for value in results
        )
        assert len(json.loads(session.command("ps", "--json"))) == 2
        session.command("rm", generated)
        checks += [
            "concurrent_cli_retries_share_one_instance_and_vm_attempt",
            "generated_names_are_stable_for_creation_request_retries",
        ]

        session.command("rm", "original")
        session.command("image", "prune", "--all", "--json")
        assert json.loads(session.command("image", "ls", "--json")) == []
        assert not (root / "images" / original["spec"]["image"]).exists()
        repeated = run("-d")
        assert repeated.stdout == "original\n" and identity(original) in repeated.stderr
        unavailable = run(expected=1)
        assert (
            identity(original) in unavailable.stderr
            and "instance was removed" in unavailable.stderr
        ), unavailable.stderr
        historical = post(
            "/v1/runs",
            {"request_id": request_id, "run": original["creation_input"]["run"]},
        )
        assert (
            historical["instance"]["id"] == original["id"]
            and historical["instance"]["observed"]["kind"] == "removed"
        )
        assert historical["instance"]["creation_input"] == original["creation_input"]
        assert json.loads(session.command("ps", "--json")) == []
        failed_retry = run(
            "--entrypoint",
            "/missing-application",
            "-d",
            request=failed_request,
            name="failed-launch",
            expected=1,
        )
        assert identity(failure) in failed_retry.stderr
        failed_history = post(
            "/v1/runs",
            {"request_id": failed_request, "run": failure["creation_input"]["run"]},
        )
        assert (
            failed_history["operation"]["state"]["kind"] == "failed"
            and failed_history["instance"]["id"] == failure["id"]
        )
        checks.append("failed_request_retry_stays_failed_after_image_eviction")
        checks += [
            "removed_cli_request_replays_without_image_alias_or_artifacts",
            "removed_attached_retry_reports_unavailable_logs_without_rerunning",
        ]

        session.command("image", "import", args.other_archive, "--name", "hello")
        selected = json.loads(session.command("image", "inspect", "hello"))
        other_manifest = selected["preparation"]["state"]["image"]["manifest"]
        assert other_manifest != original["creation_input"]["manifest"]
        repeated = run("-d")
        assert repeated.stdout == "original\n" and identity(original) in repeated.stderr
        assert json.loads(session.command("ps", "--json")) == []
        replacement = run(request=str(uuid.uuid4()))
        assert replacement.stdout == "1001\n1002\n/workspace\n", replacement
        newer = session.inspect("original")
        assert (
            newer["id"] != original["id"]
            and newer["creation_input"]["manifest"] == other_manifest
        )
        assert newer["spec"]["process"]["user"] == "1001:1002"
        repeated = run("-d")
        assert (
            identity(original) in repeated.stderr
            and identity(newer) not in repeated.stderr
        )
        assert session.inspect("original")["id"] == newer["id"]
        assert get_instance(original["id"])["observed"]["kind"] == "removed"
        evidence["replacement"] = newer
        checks += [
            "image_alias_reuse_does_not_change_original_request",
            "fresh_request_uses_current_image_defaults",
            "instance_name_reuse_does_not_redirect_old_creation_retry",
        ]
        session.command("rm", "original")
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        assert (
            list((root / "attempts").iterdir()) == []
            and list((root / "instances").iterdir()) == []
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
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "evidence": evidence,
            "host_kernel": os.uname().release,
            "cell_sha256": digest(session.cell),
            "archive_sha256": digest(args.archive),
            "other_archive_sha256": digest(args.other_archive),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm instance and builder termination before removal",
                file=sys.stderr,
            )
    print(
        "PASS: named CLI request retries, launch conflicts, concurrent creation, eviction, and name reuse"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
