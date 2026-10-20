#!/usr/bin/env python3
"""Run missing registry images through durable creation, offline policy, and recovery."""

import argparse
import copy
import hashlib
import json
import shutil
import sqlite3
import sys
import threading
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import CONTROLLER_SCHEMA_VERSION, digest
from node_observer import NodeObserver
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-ar-", default_dir="/var/tmp"))
    registry = RegistryFixture(
        REPO / "fixtures/oci/hello", REPO / "fixtures/oci/nonroot"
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
    reference = f"{registry.authority}/test/app:latest"
    checks, timings = [], {}
    clean = False
    observer = NodeObserver(session)

    def request(method, path, body=None, status=200):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                None if body is None else json.dumps(body),
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            data = response.read()
            assert response.status in (
                status if isinstance(status, tuple) else (status,)
            ), (response.status, data)
            return json.loads(data)
        finally:
            connection.close()

    def body(name, source=reference, identity=None):
        return {
            "request_id": identity or str(uuid.uuid4()),
            "run": {
                "name": name,
                "image": source,
                "argv": [],
                "entrypoint": None,
                "environment": {},
                "working_directory": None,
                "user": None,
                "stop_signal": None,
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 64},
            },
        }

    def get(identity):
        return request("GET", f"/v1/runs/{identity}")

    def created(identity):
        result = get(identity)
        if "instance" in result:
            return result
        assert result["state"]["kind"] == "pending", result
        return None

    def pull_ready(identity):
        result = request("GET", f"/v1/image-pulls/{identity}")
        if result["state"]["kind"] == "ready":
            return result
        assert result["state"]["kind"] != "failed", result
        return None

    def cli_run(name, source=reference, identity=None, expected=0, *extra):
        command = ["run", "--name", name, "--memory-mib", 128, "--writable-mib", 64]
        if identity:
            command += ["--request-id", identity]
        return session.execute(*command, *extra, source, expected=expected)

    def remove_all():
        for instance in json.loads(session.command("ps", "--json")):
            session.command("stop", instance["id"])
            session.command("rm", instance["id"])

    def prune():
        identity = str(uuid.uuid4())
        deadline = time.monotonic() + 30
        while True:
            result = request(
                "POST",
                "/v1/cache/prunes",
                {"request_id": identity, "all": True},
                status=(200, 503),
            )
            if "error" not in result:
                break
            assert "cache accounting is busy" in result["error"], result
            assert time.monotonic() < deadline
            time.sleep(0.05)
        while result["state"]["kind"] == "running":
            assert time.monotonic() < deadline
            time.sleep(0.05)
            result = request("GET", f"/v1/cache/prunes/{identity}")
        assert result["state"]["kind"] == "complete", result
        return result

    def arm(name):
        (faults / f"{name}.reached").unlink(missing_ok=True)
        (faults / name).touch(mode=0o600)

    def reached(name):
        return session.wait(
            lambda: json.loads((faults / f"{name}.reached").read_text()), timeout=20
        )

    try:
        with sqlite3.connect(root / "controller.db") as connection:
            connection.executescript(
                "CREATE TABLE instances(id TEXT PRIMARY KEY,name TEXT UNIQUE,creation_request TEXT UNIQUE NOT NULL,record TEXT NOT NULL); CREATE TABLE operations(id TEXT PRIMARY KEY,request TEXT UNIQUE NOT NULL,record TEXT NOT NULL); PRAGMA user_version=2;"
            )
        session.start()
        with sqlite3.connect(root / "controller.db") as connection:
            assert connection.execute("PRAGMA user_version").fetchone() == (
                CONTROLLER_SCHEMA_VERSION,
            )
        checks.append("controller_schema_two_upgrades_before_accepting_parent_requests")

        identity = str(uuid.uuid4())
        started = time.monotonic()
        result = cli_run("cold", identity=identity)
        timings["cold_run_seconds"] = time.monotonic() - started
        assert result.stdout == "works\n"
        original = get(identity)
        assert (
            json.loads(session.command("inspect", "--request", identity))["instance"][
                "id"
            ]
            == original["instance"]["id"]
        )
        assert original["instance"]["creation_input"]["manifest"] == registry.primary
        assert original["instance"]["spec"]["argv"] == ["/bin/echo", "works"]
        with sqlite3.connect(root / "controller.db") as connection:
            intent = json.loads(
                connection.execute(
                    "SELECT record FROM run_intents WHERE request=?", (identity,)
                ).fetchone()[0]
            )
            assert (
                intent["state"]["kind"] == "created"
                and intent["state"]["instance"] == original["instance"]["id"]
            )
            assert connection.execute(
                "SELECT name FROM run_intents WHERE request=?", (identity,)
            ).fetchone() == (None,)
        child = request("GET", f"/v1/image-pulls/{intent['source']['pull_request']}")
        assert child["selection"]["manifest"] == registry.primary
        assert "resolving" in result.stderr and "preparing" in result.stderr
        assert (
            "booting microVM" in result.stderr and "creation complete" in result.stderr
        )
        checks.append(
            "one_cli_run_acquires_prepares_and_executes_missing_image_without_manual_pull"
        )
        checks.append(
            "parent_child_selection_and_creation_are_durable_without_fake_instances"
        )
        before = len(registry.records)
        assert (
            cli_run("offline", reference, None, 0, "--pull", "never").stdout
            == "works\n"
        )
        assert len(registry.records) == before
        rejected = cli_run("cold", reference, identity, 1, "--pull", "never")
        assert "different creation input" in rejected.stderr
        missing = cli_run(
            "offline-missing",
            f"{registry.authority}/test/app:missing",
            None,
            1,
            "--pull",
            "never",
        )
        assert "not cached" in missing.stderr and "never" in missing.stderr
        assert len(registry.records) == before
        checks.append(
            "offline_policy_uses_cached_image_and_rejects_missing_source_without_registry_access"
        )
        checks.append("pull_policy_participates_in_creation_request_identity")
        before = len(registry.records)
        invalid = body("bad name", f"{registry.authority}/test/app:missing")
        request("POST", "/v1/runs", invalid, status=422)
        invalid = body("invalid-resources", f"{registry.authority}/test/app:missing")
        invalid["run"]["resources"]["vcpus"] = 0
        request("POST", "/v1/runs", invalid, status=422)
        invalid = body("invalid-user", f"{registry.authority}/test/app:missing")
        invalid["run"]["user"] = "bad/user"
        request("POST", "/v1/runs", invalid, status=422)
        assert len(registry.records) == before
        checks.append("invalid_launch_input_fails_before_network_side_effects")
        remove_all()
        prune()
        before = len(registry.records)
        session.stop_daemon()
        session.start()
        retry = request("POST", "/v1/runs", body("cold", identity=identity))
        assert retry["instance"]["id"] == original["instance"]["id"]
        assert retry["operation"]["id"] == original["operation"]["id"]
        assert retry["instance"]["observed"]["kind"] == "removed"
        assert len(registry.records) == before
        checks.append(
            "cold_creation_retry_survives_restart_eviction_and_removal_without_reacquisition"
        )

        # Both parents must be waiting for this genuinely uncached source
        # together. Hold registry replies until both workers have arrived.
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        concurrent = [body("concurrent-one"), body("concurrent-two")]
        pending = []
        before = len(registry.records)
        registry.manifest_gate = threading.Event()
        try:
            for candidate in concurrent:
                accepted = request("POST", "/v1/runs", candidate)
                assert accepted["state"]["kind"] == "pending"
                pending.append(accepted)
            session.wait(
                lambda: (
                    sum(
                        entry["path"].endswith("/manifests/latest")
                        and bool(entry["auth"])
                        for entry in registry.records[before:]
                    )
                    >= 2
                )
            )
            assert all(
                get(candidate["request_id"])["state"]["kind"] == "pending"
                for candidate in concurrent
            )
            assert json.loads(session.command("ps", "--json")) == []
            assert (
                json.loads(session.command("image", "usage", "--json"))["used_bytes"]
                == 0
            )
        finally:
            registry.manifest_gate.set()
            registry.manifest_gate = None
        completed = [
            session.wait(
                lambda candidate=candidate: created(candidate["request_id"]), timeout=60
            )
            for candidate in concurrent
        ]
        children = [
            request(
                "GET",
                f"/v1/image-pulls/{accepted['source']['pull_request']}",
            )
            for accepted in pending
        ]
        assert children[0]["preparation"] == children[1]["preparation"]
        assert completed[0]["instance"]["id"] != completed[1]["instance"]["id"]
        assert (
            completed[0]["instance"]["spec"]["image"]
            == completed[1]["instance"]["spec"]["image"]
        )
        preparation = request(
            "GET", f"/v1/image-preparations/{children[0]['preparation']}"
        )
        assert preparation["state"]["kind"] == "ready"
        for candidate, result in zip(concurrent, completed, strict=True):
            assert result["instance"]["creation_input"]["manifest"] == registry.primary
            name = candidate["run"]["name"]
            session.wait(
                lambda name=name: session.inspect(name)["observed"]["kind"] == "stopped"
            )
            assert session.command("logs", name) == "works\n"
            assert (
                request("POST", "/v1/runs", candidate)["instance"]["id"]
                == result["instance"]["id"]
            )
        checks.append(
            "two_uncached_run_requests_overlap_and_share_one_preparation_without_merging_instances"
        )
        remove_all()
        prune()

        registry.manifest_gate = threading.Event()
        cancelled = body("cancelled", f"{registry.authority}/test/app:index")
        waiting = request("POST", "/v1/runs", cancelled)
        assert waiting["state"]["kind"] == "pending"
        child = waiting["source"]["pull_request"]
        assert (
            json.loads(
                session.command("inspect", "--request", cancelled["request_id"])
            )["source"]
            == waiting["source"]
        )
        session.wait(
            lambda: any(
                entry["path"].endswith("/manifests/index") and entry["auth"]
                for entry in registry.records
            )
        )
        assert (
            session.command("cancel", cancelled["request_id"]).strip()
            == cancelled["request_id"]
        )
        assert (
            session.command("cancel", cancelled["request_id"]).strip()
            == cancelled["request_id"]
        )
        assert get(cancelled["request_id"])["state"]["kind"] == "cancelled"
        assert (
            json.loads(
                session.command("inspect", "--request", cancelled["request_id"])
            )["state"]["kind"]
            == "cancelled"
        )
        assert request("POST", "/v1/runs", cancelled)["state"]["kind"] == "cancelled"
        registry.manifest_gate.set()
        registry.manifest_gate = None
        session.wait(lambda: pull_ready(child), timeout=60)
        assert json.loads(session.command("ps", "--json")) == []
        replacement_id = str(uuid.uuid4())
        assert (
            cli_run(
                "cancelled",
                f"{registry.authority}/test/app:index",
                replacement_id,
                0,
                "--pull",
                "never",
            ).stdout
            == "works\n"
        )
        assert (
            "already created instance"
            in session.execute("cancel", replacement_id, expected=1).stderr
        )
        checks.append(
            "cancellation_prevents_application_launch_and_releases_name_while_child_can_finish"
        )
        remove_all()
        prune()

        registry.mode = "corrupt"
        failed = body("failed")
        request("POST", "/v1/runs", failed)
        failure = session.wait(
            lambda: (
                value
                if (value := get(failed["request_id"]))["state"]["kind"] == "failed"
                else None
            ),
            timeout=20,
        )
        child = request("GET", f"/v1/image-pulls/{failure['source']['pull_request']}")
        assert child["state"]["kind"] == "failed", child
        assert child["state"]["category"] == "invalid_input", child
        assert "checksum mismatch" in child["state"]["reason"], child
        assert failure["state"]["reason"] == (
            f"image acquisition [{child['state']['category']}]: {child['state']['reason']}"
        ), failure
        assert (
            json.loads(session.command("inspect", "--request", failed["request_id"]))[
                "state"
            ]
            == failure["state"]
        )
        assert json.loads(session.command("ps", "--json")) == []
        registry.mode = "normal"
        before = len(registry.records)
        assert request("POST", "/v1/runs", failed)["state"] == failure["state"]
        assert len(registry.records) == before
        assert cli_run("failed").stdout == "works\n"
        checks.append(
            "acquisition_failure_is_terminal_and_a_new_request_can_reuse_the_name"
        )
        checks.append(
            "request_inspection_exposes_pending_cancelled_failed_and_created_results"
        )
        remove_all()
        prune()

        if args.faults:
            pending = body("accepted")
            checkpoint = f"run_accepted-{pending['request_id']}"
            arm(checkpoint)
            accepted = request("POST", "/v1/runs", pending)
            reached(checkpoint)
            child_id = accepted["source"]["pull_request"]
            request("GET", f"/v1/image-pulls/{child_id}", status=404)
            prune()
            session.crash_daemon()
            session.start()
            assert request("POST", "/v1/runs", pending)["source"] == accepted["source"]
            request("GET", f"/v1/image-pulls/{child_id}", status=404)
            (faults / checkpoint).unlink()
            session.wait(lambda: created(pending["request_id"]), timeout=60)
            assert (
                cli_run("accepted", reference, pending["request_id"]).stdout
                == "works\n"
            )
            checks.append(
                "accepted_parent_and_child_identity_survive_restart_before_first_registry_side_effect"
            )
            remove_all()
            prune()

            pending = body("child-conflict")
            checkpoint = f"run_accepted-{pending['request_id']}"
            arm(checkpoint)
            accepted = request("POST", "/v1/runs", pending)
            reached(checkpoint)
            session.command(
                "pull",
                f"{registry.authority}/test/app:index",
                "--request-id",
                accepted["source"]["pull_request"],
                "--json",
            )
            (faults / checkpoint).unlink()
            failed_child = session.wait(
                lambda: (
                    value
                    if (value := get(pending["request_id"]))["state"]["kind"]
                    == "failed"
                    else None
                )
            )
            assert "different reference" in failed_child["state"]["reason"]
            assert json.loads(session.command("ps", "--json")) == []
            checks.append(
                "parent_refuses_child_request_id_bound_to_a_different_registry_reference"
            )
            prune()

            arm("builder_preparation")
            data = (REPO / "fixtures/oci/hello.oci.tar").read_bytes()
            archive = hashlib.sha256(data).hexdigest()
            connection = UnixHTTP(session.socket_path)
            try:
                connection.request("PUT", f"/v1/artifacts/{archive}", data)
                response = connection.getresponse()
                uploaded = json.loads(response.read())
                assert response.status == 200
            finally:
                connection.close()
            imported = request(
                "POST",
                "/v1/image-imports",
                {
                    "request_id": str(uuid.uuid4()),
                    "archive": f"sha256:{archive}",
                    "name": "local-building",
                    "reference": None,
                },
            )
            request("POST", f"/v1/transfers/{uploaded['transfer']}/release", {})
            reached("builder_preparation")
            local = body("local-waiter", "local-building")
            local["run"]["pull_policy"] = "never"
            before = len(registry.records)
            accepted = request("POST", "/v1/runs", local)
            assert accepted["source"] == {
                "kind": "preparation",
                "preparation": imported["id"],
            }
            prune()
            (faults / "builder_preparation").unlink()
            session.wait(lambda: created(local["request_id"]), timeout=60)
            assert (
                cli_run(
                    "local-waiter",
                    "local-building",
                    local["request_id"],
                    0,
                    "--pull",
                    "never",
                ).stdout
                == "works\n"
            )
            assert len(registry.records) == before
            checks.append(
                "offline_run_waits_for_selected_local_preparation_without_registry_resolution"
            )
            remove_all()
            prune()

            for checkpoint in ("pull_resolved", "pull_transferred", "pull_archived"):
                registry.selected = registry.primary
                arm(checkpoint)
                pending = body(f"recover-{checkpoint}")
                connection = session.send("/v1/runs", pending)
                details = reached(checkpoint)
                connection.close()
                waiting = get(pending["request_id"])
                assert waiting["source"]["pull_request"] == details["request_id"]
                assert json.loads(session.command("ps", "--json")) == []
                assert (
                    request("POST", "/v1/runs", pending)["source"] == waiting["source"]
                )
                changed = copy.deepcopy(pending)
                changed["run"]["resources"]["memory_mib"] = 256
                request("POST", "/v1/runs", changed, status=409)
                conflict = copy.deepcopy(pending)
                conflict["request_id"] = str(uuid.uuid4())
                request("POST", "/v1/runs", conflict, status=409)
                prune()
                session.crash_daemon()
                registry.selected = registry.other
                (faults / checkpoint).unlink()
                before = len(registry.records)
                session.start()
                completed = session.wait(
                    lambda pending=pending: created(pending["request_id"]), timeout=60
                )
                assert (
                    completed["instance"]["creation_input"]["manifest"]
                    == registry.primary
                )
                assert not any(
                    entry["path"].endswith("/manifests/latest")
                    for entry in registry.records[before:]
                )
                assert (
                    cli_run(
                        pending["run"]["name"], reference, pending["request_id"]
                    ).stdout
                    == "works\n"
                )
                assert (
                    request("POST", "/v1/runs", pending)["instance"]["id"]
                    == completed["instance"]["id"]
                )
                checks.append(
                    f"cold_{checkpoint}_lost_response_restart_prune_and_tag_move_keep_one_creation"
                )
                remove_all()
                prune()

            registry.selected = registry.primary
            pending = body("handoff")
            checkpoint = f"run_prepared-{pending['request_id']}"
            arm(checkpoint)
            request("POST", "/v1/runs", pending)
            reached(checkpoint)
            waiting = get(pending["request_id"])
            assert waiting["state"]["kind"] == "pending"
            child = request(
                "GET", f"/v1/image-pulls/{waiting['source']['pull_request']}"
            )
            assert child["state"]["kind"] == "ready"
            original_prepared = child["preparation"]
            registry.selected = registry.other
            replacement = json.loads(session.command("pull", reference, "--json"))
            assert replacement["selection"]["manifest"] == registry.other
            assert (
                session.health() and json.loads(session.command("ps", "--json")) == []
            )
            arm("prune_planned")
            collecting = request(
                "POST",
                "/v1/cache/prunes",
                {"request_id": str(uuid.uuid4()), "all": True},
            )
            reached("prune_planned")
            session.crash_daemon()
            (faults / "prune_planned").unlink()
            session.start()
            assert (
                request(
                    "GET", f"/v1/cache/prunes/{collecting['request']['request_id']}"
                )["state"]["kind"]
                == "complete"
            )
            original_result = request(
                "GET", f"/v1/image-preparations/{original_prepared}"
            )
            assert original_result["availability"] == "available"
            assert original_result["state"]["image"]["manifest"] == registry.primary
            request("GET", "/v1/image-catalog/" + reference, status=404)
            (faults / checkpoint).unlink()
            completed = session.wait(lambda: created(pending["request_id"]), timeout=30)
            assert (
                completed["instance"]["creation_input"]["manifest"] == registry.primary
            )
            assert (
                cli_run("handoff", reference, pending["request_id"]).stdout == "works\n"
            )
            assert (
                "already created instance"
                in session.execute("cancel", pending["request_id"], expected=1).stderr
            )
            checks.append(
                "ready_child_remains_pinned_across_alias_replacement_and_interrupted_prune_until_parent_commit"
            )
            remove_all()
            prune()

        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        with sqlite3.connect(root / "controller.db") as connection:
            assert connection.execute(
                "SELECT COUNT(*) FROM run_intents WHERE name IS NOT NULL"
            ).fetchone() == (0,)
        checks.append(
            "completed_cancelled_and_failed_parent_requests_release_cache_and_name_reservations"
        )
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                remove_all()
        except Exception:  # noqa: BLE001 - retain cleanup failure evidence
            clean = False
            traceback.print_exc()
        finally:
            session.stop_daemon()
            registry.close()
        cleanup_error = None
        observed = []
        try:
            observed = observer.stop()
            if any(process(record) for record in observed):
                raise RuntimeError(
                    "recorded acquisition, builder, or application process remains live"
                )
        except Exception:  # noqa: BLE001 - preserve failed cleanup evidence
            clean = False
            cleanup_error = traceback.format_exc()
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "timings_seconds": timings,
            "cell_sha256": digest(session.cell),
            "fault_injection": args.faults,
            "driver_sha256": digest(Path(__file__)),
            "observer_sha256": digest(REPO / "scripts/node_observer.py"),
            "assets_sha256": digest(args.assets),
            "observed_processes": observed,
            "cleanup_error": cleanup_error,
            "state_root": None if clean else str(root),
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm VM termination before removal",
                file=sys.stderr,
            )
    print(
        f"PASS: {len(checks)} automatic acquisition, offline policy, cancellation, and creation-recovery checks"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report acceptance failure
        traceback.print_exc()
        sys.exit(1)
