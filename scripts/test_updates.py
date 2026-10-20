#!/usr/bin/env python3
"""Exercise immutable service updates, pinned rollback, drain, and exclusive volumes."""

import argparse
import http.client
import json
import shutil
import sqlite3
import subprocess
import sys
import threading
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
SERVER = 'echo "release=$VALUE"; echo once >> /tmp/starts; ' + PROGRAM.replace(
    "echo served > /tmp/www/data", 'printf "%s\\n" "$VALUE" > /tmp/www/data'
)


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
    root = Path(scratch.mkdtemp(prefix="cell-updates-", default_dir="/var/tmp"))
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
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, identities, clients = [], {}, []
    clean = False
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

    def definition(
        name,
        value,
        port,
        *,
        image=None,
        missing=False,
        volume=None,
        strategy="rolling",
        include_update=True,
        drain=15000,
    ):
        path = root / f"{name}.toml"
        program = SERVER
        if volume:
            program = 'echo "$VALUE" >> /data/history; ' + program
        text = (
            f'name = "{name}"\nkind = "service"\nimage = "{image or registry.authority + "/test/app:latest"}"\n'
            f'entrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(program)}]\n'
            f'publish = ["{port}:8080"]\nuser = "0:0"\negress = "none"\nrestart = "never"\n'
            f'[environment]\nVALUE = "{value}"\n'
            '[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n'
            '[readiness]\nkind = "http"\nport = 8080\n'
            f'path = "{"/absent" if missing else "/data"}"\ninterval_ms = 100\ntimeout_ms = 100\n'
        )
        if include_update:
            text += f'[update]\nstrategy = "{strategy}"\nready_timeout_ms = {10000 if missing else 30000}\ndrain_timeout_ms = {drain}\n'
        if volume:
            text += f'[[mounts]]\nvolume = "{volume}"\ntarget = "/data"\n'
        path.write_text(text)
        return path

    def deploy(path, *argv):
        return json.loads(session.command("deploy", path, "--json", *argv))

    def phase(name, wanted):
        value = inspect(name)
        if (value["workload"]["replicas"][0].get("rollout") or {}).get("phase", {}).get(
            "kind"
        ) == wanted:
            return value
        return None

    def blocked_phase(name):
        value = inspect(name)
        rollout = value["workload"]["replicas"][0].get("rollout") or {}
        return value if rollout.get("phase", {}).get("blocked") else None

    def pause(name):
        flag = faults / name
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.touch()
        return flag

    def unready_http(name):
        value = inspect(name)
        status = (value.get("candidate") or {}).get("observed", {}).get(
            "readiness"
        ) or {}
        if status.get("last_result") == {"kind": "http_status", "code": 404}:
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

    def stream(port):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        assert response.status == 200 and response.read(5) == b"tick\n"
        clients.extend([response, connection])
        return response, connection

    def close_stream(pair):
        for client in pair:
            client.close()
            clients.remove(client)

    try:
        session.start()
        if args.older:
            port = unused_port()
            legacy = deploy(definition("legacy", "old", port, include_update=False))
            session.wait(lambda: fetch(port) == b"old\n")
            remember()
            session.stop_daemon()
            session.cell = current
            session.start()
            assert (
                inspect("legacy")["instance"]["attempt"]
                == legacy["instance"]["attempt"]
            )
            if legacy["workload"].get("managed_publications") and not legacy[
                "publication"
            ].get("route_fencing_version"):
                deploy(definition("legacy", "new", port), "-d")
                blocked = session.wait(lambda: blocked_phase("legacy"))
                assert (
                    "publisher predates"
                    in blocked["workload"]["replicas"][0]["rollout"]["phase"]["blocked"]
                )
                assert blocked.get("candidate") is None
                assert fetch(port) == b"old\n"
            elif legacy["workload"].get("managed_publications"):
                deploy(definition("legacy", "new", port))
                session.wait(lambda: fetch(port) == b"new\n")
            else:
                assert (
                    "legacy service publications"
                    in session.execute(
                        "deploy", definition("legacy", "new", port), expected=1
                    ).stderr
                )
                assert fetch(port) == b"old\n"
            session.command("workload", "rm", "legacy")
            checked(
                "actual_previous_service_survives_upgrade_and_replacement_respects_its_publication_capability"
            )
        else:
            session.stop_daemon()
            session.cell = current
            session.start()

        port = unused_port()
        initial_request = str(uuid.uuid4())
        first = deploy(definition("web", "v1", port), "--request-id", initial_request)
        remember()
        session.wait(lambda: fetch(port) == b"v1\n")
        original = first["instance"]
        old_snapshot = json.loads(
            (root / "attempts" / original["attempt"] / "status.json").read_bytes()
        )
        publisher = first["publication"]["process"]
        held = stream(port)
        request = str(uuid.uuid4())
        accepted = deploy(definition("web", "v2", port), "-d", "--request-id", request)
        selected = accepted["submission"]
        assert accepted["workload"]["revision"] == selected["revision"]
        assert (
            accepted["workload"]["replicas"][0]["revision"] == first["revision"]["id"]
        )
        session.wait(lambda: fetch(port) == b"v2\n", timeout=40)
        during = session.wait(lambda: phase("web", "draining"))
        assert during["instance"]["id"] != original["id"]
        assert process(old_snapshot["vmm"]["process"])
        assert len(json.loads(session.command("ps", "--json"))) == 2
        assert held[0].read(5) == b"tick\n"
        remember()
        session.crash_daemon()
        assert fetch(port) == b"v2\n" and held[0].read(5) == b"tick\n"
        session.start()
        assert inspect("web")["publication"]["process"] == publisher
        close_stream(held)
        changed = session.wait(lambda: phase("web", "succeeded"), timeout=30)
        assert changed["workload"]["revision"] == selected["revision"]
        assert not process(old_snapshot["supervisor"]) and not process(
            old_snapshot["vmm"]["process"]
        )
        assert not (root / "instances" / original["id"]).exists()
        checked(
            "rolling_update_switches_ready_traffic_keeps_old_stream_and_vm_until_drain_and_recovers_after_controller_loss"
        )

        repeated = deploy(root / "web.toml", "--request-id", request)
        assert (
            repeated["submission"] == selected
            and repeated["instance"]["id"] == changed["instance"]["id"]
        )
        receipt = deploy(definition("web", "v1", port), "--request-id", initial_request)
        assert receipt["submission"]["revision"] == first["revision"]["id"]
        assert receipt["workload"]["revision"] == selected["revision"]
        assert fetch(port) == b"v2\n"
        checked(
            "lost_response_retries_and_old_deploy_receipts_preserve_selection_without_reapplying_historical_input"
        )

        failed_path = definition("web", "broken", port, missing=True)
        deploy(failed_path, "-d")
        session.wait(lambda: unready_http("web"), timeout=15)
        remember()
        assert fetch(port) == b"v2\n"
        assert (
            "rollout failed"
            in session.execute("deploy", failed_path, expected=1).stderr
        )
        failed = session.wait(lambda: phase("web", "failed"), timeout=30)
        assert (
            failed["workload"]["replicas"][0]["revision"]
            == changed["workload"]["replicas"][0]["revision"]
        )
        assert (
            failed["workload"]["revision"]
            != failed["workload"]["replicas"][0]["revision"]
        )
        assert failed["instance"]["id"] == changed["instance"]["id"]
        assert failed["candidate"]["observed"]["kind"] == "removed"
        assert failed["instance"]["attempt"] == changed["instance"]["attempt"]
        assert "release=broken" in session.command("logs", failed["candidate"]["id"])
        assert fetch(port) == b"v2\n"
        remember()
        checked(
            "failed_candidate_readiness_removes_only_candidate_and_preserves_healthy_serving_attempt"
        )

        registry.selected = registry.other
        session.command("pull", registry.authority + "/test/app:latest")
        session.command("image", "prune", "--all", "--json")
        requests_before = len(registry.records)
        rollback_request = str(uuid.uuid4())
        rolled = json.loads(
            session.command(
                "workload",
                "rollback",
                "web",
                first["revision"]["id"],
                "--request-id",
                rollback_request,
                "--json",
            )
        )
        remember()
        session.wait(lambda: fetch(port) == b"v1\n")
        assert rolled["workload"]["revision"] == first["revision"]["id"]
        assert (
            rolled["workload"]["replicas"][0]["run_request"]
            != first["workload"]["replicas"][0]["run_request"]
        )
        assert rolled["instance"]["spec"]["image"] == original["spec"]["image"]
        assert rolled["instance"]["id"] not in (
            original["id"],
            changed["instance"]["id"],
        )
        assert (
            session.command(
                "exec", rolled["instance"]["id"], "--", "/bin/cat", "/tmp/starts"
            )
            == "once\n"
        )
        assert len(registry.records) == requests_before
        assert (
            json.loads(
                session.command(
                    "workload",
                    "rollback",
                    "web",
                    first["revision"]["id"],
                    "--request-id",
                    rollback_request,
                    "--json",
                )
            )["instance"]["id"]
            == rolled["instance"]["id"]
        )
        revisions = json.loads(
            session.command("workload", "revisions", "web", "--json")
        )
        assert len(revisions) == 3
        checked(
            "explicit_rollback_after_tag_refresh_and_prune_uses_original_pinned_image_and_new_private_instance_without_registry_access"
        )

        registry.selected = registry.primary
        session.command("pull", registry.authority + "/test/app:latest")
        if args.faults:
            flag = pause("rollout_capacity")
            deploy(definition("web", "capacity", port), "-d")
            capacity = session.wait(lambda: blocked_phase("web"))
            assert capacity.get("candidate") is None and fetch(port) == b"v1\n"
            selected_capacity = capacity["workload"]["replicas"][0]["rollout"][
                "selection"
            ]
            session.crash_daemon()
            session.start()
            assert (
                inspect("web")["workload"]["replicas"][0]["rollout"]["selection"]
                == selected_capacity
            )
            assert len(json.loads(session.command("ps", "--json"))) == 1
            flag.unlink()
            session.wait(lambda: phase("web", "succeeded"), timeout=40)
            assert fetch(port) == b"capacity\n"
            remember()
            checked(
                "replacement_capacity_wait_is_visible_persists_across_recovery_and_allocates_one_candidate_after_release"
            )

            registry.manifest_gate = threading.Event()
            registry.index = registry.add_manifest(
                {
                    "schemaVersion": 2,
                    "mediaType": "application/vnd.oci.image.index.v1+json",
                    "manifests": [
                        {
                            "mediaType": registry.manifests[registry.other],
                            "digest": registry.other,
                            "size": len(registry.blobs[registry.other]),
                            "platform": {"os": "linux", "architecture": "amd64"},
                        }
                    ],
                }
            )
            deploy(
                definition(
                    "web",
                    "parent-gated",
                    port,
                    image=registry.authority + "/test/app:index",
                ),
                "-d",
            )
            session.wait(lambda: inspect("web").get("acquisition") is not None)
            flag = pause("rollout_before_create")
            registry.manifest_gate.set()
            prepared = session.wait(
                lambda: (
                    value
                    if (value := inspect("web"))["source"]["state"]["kind"] == "ready"
                    else None
                ),
                timeout=30,
            )
            assert prepared.get("candidate") is None
            pinned = prepared["source"]
            assert fetch(port) == b"capacity\n"
            session.command("image", "prune", "--all", "--json")
            session.crash_daemon()
            session.start()
            assert inspect("web").get("candidate") is None
            assert inspect("web")["source"] == pinned
            flag.unlink()
            session.wait(lambda: phase("web", "succeeded"), timeout=40)
            assert fetch(port) == b"parent-gated\n"
            assert (
                inspect("web")["instance"]["spec"]["image"] != original["spec"]["image"]
            )
            remember()
            registry.manifest_gate = None
            checked(
                "completed_acquisition_cannot_bypass_parent_creation_gate_and_prepared_selection_survives_prune_and_controller_loss"
            )

            # Pin a revision that never gets a VM, cancel its launch, then use
            # that exact selection after the registry alias changes.
            flag = pause("rollout_before_create")
            uncreated_request = str(uuid.uuid4())
            uncreated_path = definition("web", "pinned-before-vm", port)
            uncreated = deploy(uncreated_path, "-d", "--request-id", uncreated_request)
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=30)
            selected_source = session.wait(
                lambda: (
                    value
                    if (value := inspect("web"))["source"]["state"]["kind"] == "ready"
                    else None
                ),
                timeout=30,
            )
            assert selected_source.get("candidate") is None
            original_launch = selected_source["workload"]["replicas"][0]["rollout"][
                "selection"
            ]["run_request"]
            pinned_source = selected_source["source"]
            session.command("stop", selected_source["instance"]["id"])
            session.wait(lambda: phase("web", "failed"), timeout=30)
            flag.unlink()
            assert inspect("web").get("candidate") is None
            assert inspect("web")["source"] == pinned_source
            session.command("start", selected_source["instance"]["id"])
            session.wait(lambda: fetch(port) is not None)
            registry.selected = registry.other
            session.command("pull", registry.authority + "/test/app:latest")
            session.command("image", "prune", "--all", "--json")
            session.crash_daemon()
            session.start()
            assert inspect("web")["source"] == pinned_source
            replay = deploy(uncreated_path, "-d", "--request-id", uncreated_request)
            assert (
                replay["submission"] == uncreated["submission"]
                and replay.get("candidate") is None
            )
            requests_before = len(registry.records)
            pinned_rollback = json.loads(
                session.command(
                    "workload", "rollback", "web", pinned_source["revision"], "--json"
                )
            )
            assert (
                pinned_rollback["instance"]["spec"]["image"]
                == pinned_source["state"]["resolved"]["image"]
            )
            assert (
                pinned_rollback["instance"]["creation_input"]["manifest"]
                == pinned_source["state"]["manifest"]
            )
            assert (
                pinned_rollback["workload"]["replicas"][0]["run_request"]
                != original_launch
            )
            assert len(registry.records) == requests_before
            assert fetch(port) == b"pinned-before-vm\n"
            checked(
                "revision_pin_survives_cancelled_first_launch_alias_change_prune_and_restart_then_rollback_without_original_vm"
            )

            for index, checkpoint in enumerate(
                (
                    "rollout_accepted",
                    "rollout_created",
                    "rollout_ready",
                    "rollout_promoted",
                    "rollout_retiring",
                )
            ):
                flag = pause(checkpoint)
                value = f"checkpoint-{index}"
                accepted = deploy(definition("web", value, port, drain=0), "-d")
                session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
                before = inspect("web")
                remember()
                session.crash_daemon()
                session.start()
                after = inspect("web")
                assert (
                    after["workload"]["replicas"][0]["rollout"]["selection"]
                    == before["workload"]["replicas"][0]["rollout"]["selection"]
                )
                if before.get("candidate"):
                    assert (
                        after["candidate"]["attempt"] == before["candidate"]["attempt"]
                    )
                flag.unlink()
                session.wait(lambda: phase("web", "succeeded"), timeout=40)
                session.wait(lambda: fetch(port) == (value + "\n").encode())
                assert len(json.loads(session.command("ps", "--json"))) == 1
                remember()
                flag.with_suffix(".reached").unlink()
            checked(
                "all_five_rollout_boundaries_recover_without_duplicate_candidate_or_lost_serving_selection"
            )

            flag = pause("rollout_ready")
            accepted = deploy(definition("web", "cancelled", port), "-d")
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
            before = inspect("web")
            remember()
            session.command("stop", before["instance"]["id"])
            session.wait(lambda: phase("web", "failed"), timeout=30)
            flag.unlink()
            assert fetch(port) is None
            session.crash_daemon()
            session.start()
            assert inspect("web")["instance"]["observed"]["kind"] == "stopped"
            session.command("start", before["instance"]["id"])
            session.wait(lambda: fetch(port) is not None)
            remember()
            checked(
                "manual_stop_during_candidate_readiness_cancels_update_and_remains_stopped_across_recovery"
            )
        held = stream(port)
        deploy(definition("web", "forced-drain", port, drain=100), "-d")
        session.wait(lambda: phase("web", "succeeded"), timeout=40)
        # EOF is required; forced retirement can interrupt application output.
        held[0].read()
        close_stream(held)
        assert fetch(port) == b"forced-drain\n"
        remember()
        checked(
            "bounded_drain_deadline_terminates_old_execution_and_streams_without_rebinding_service_port"
        )
        if args.faults:
            flag = pause("rollout_created")
            deploy(definition("web", "removed-candidate", port), "-d")
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
            before = inspect("web")
            remember()
            removed = api(
                f"/v1/workloads/{first['workload']['id']}/remove",
                {"request_id": str(uuid.uuid4())},
            )
            assert removed["instance"]["desired"] == "stopped"
            assert removed["candidate"]["desired"] == "stopped"
            session.crash_daemon()
            session.start()
            flag.unlink()
        session.command("workload", "rm", first["workload"]["id"])
        if args.faults:
            deleted = inspect(first["workload"]["id"])
            assert deleted["instance"]["observed"]["kind"] == "removed"
            assert deleted["candidate"]["observed"]["kind"] == "removed"
            checked(
                "removal_atomically_stops_serving_and_candidate_instances_and_finishes_both_after_controller_loss"
            )

        session.command("volume", "create", "data", "--size", "32MiB")
        port = unused_port()
        stateful = deploy(definition("writer", "one", port, volume="data"))
        remember()
        initial_snapshot = json.loads(
            (
                root / "attempts" / stateful["instance"]["attempt"] / "status.json"
            ).read_bytes()
        )
        assert (
            "exclusive volumes require"
            in session.execute(
                "deploy", definition("writer", "two", port, volume="data"), expected=1
            ).stderr
        )
        assert fetch(port) == b"one\n"
        if args.faults:
            flag = pause("rollout_before_create")
        accepted = deploy(
            definition(
                "writer", "two", port, volume="data", strategy="stop-before-start"
            ),
            "-d",
        )
        if args.faults:
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=30)
            assert inspect("writer").get("candidate") is None
            assert not process(initial_snapshot["supervisor"]) and not process(
                initial_snapshot["vmm"]["process"]
            )
            session.crash_daemon()
            session.start()
            assert inspect("writer").get("candidate") is None
            flag.unlink()
        stateful_changed = session.wait(
            lambda: phase("writer", "succeeded"), timeout=40
        )
        remember()
        assert not process(initial_snapshot["supervisor"]) and not process(
            initial_snapshot["vmm"]["process"]
        )
        assert (
            session.command(
                "exec",
                stateful_changed["instance"]["id"],
                "--",
                "/bin/cat",
                "/data/history",
            )
            == "one\ntwo\n"
        )
        assert (
            stateful_changed["instance"]["spec"]["mounts"]
            == stateful["instance"]["spec"]["mounts"]
        )
        failed_path = definition(
            "writer",
            "broken",
            port,
            volume="data",
            strategy="stop-before-start",
            missing=True,
        )
        deploy(failed_path, "-d")
        session.wait(lambda: unready_http("writer"), timeout=15)
        remember()
        assert (
            "rollout failed"
            in session.execute("deploy", failed_path, expected=1).stderr
        )
        failed_stateful = session.wait(lambda: phase("writer", "failed"), timeout=30)
        assert failed_stateful["instance"]["observed"]["kind"] == "stopped"
        assert failed_stateful["candidate"]["observed"]["kind"] == "removed"
        assert (
            "declarative workload"
            in session.execute("volume", "rm", "data", expected=1).stderr
        )
        rolled = json.loads(
            session.command(
                "workload", "rollback", "writer", stateful["revision"]["id"], "--json"
            )
        )
        remember()
        assert (
            session.command(
                "exec", rolled["instance"]["id"], "--", "/bin/cat", "/data/history"
            )
            == "one\ntwo\nbroken\none\n"
        )
        stateless = deploy(
            definition("writer", "stateless", port, strategy="stop-before-start")
        )
        session.command("scale", "writer", "--replicas", "2", "--json")
        session.wait(lambda: len(inspect("writer")["publication"]["targets"]) == 2)
        before = inspect("writer")
        assert before["workload"]["revision"] == stateless["revision"]["id"]
        assert all(
            not entry["instance"]["spec"].get("mounts", [])
            for entry in before["replicas"]
        )
        rejected_request = str(uuid.uuid4())
        rejected = session.execute(
            "workload",
            "rollback",
            "writer",
            stateful["revision"]["id"],
            "--request-id",
            rejected_request,
            "-d",
            expected=1,
        )
        assert "exclusive volumes cannot be shared across replicas" in rejected.stderr
        assert inspect("writer")["workload"] == before["workload"]
        assert {
            entry["instance"]["attempt"] for entry in inspect("writer")["replicas"]
        } == {entry["instance"]["attempt"] for entry in before["replicas"]}
        with sqlite3.connect(root / "controller.db") as connection:
            assert (
                connection.execute(
                    "SELECT COUNT(*) FROM workload_requests WHERE request=?",
                    (rejected_request,),
                ).fetchone()[0]
                == 0
            )
        session.command("scale", "writer", "--replicas", "1", "--json")
        single = json.loads(
            session.command(
                "workload",
                "rollback",
                "writer",
                stateful["revision"]["id"],
                "--request-id",
                rejected_request,
                "--json",
            )
        )
        assert (
            single["instance"]["spec"]["mounts"]
            == stateful["instance"]["spec"]["mounts"]
        )
        assert single["workload"]["desired_replicas"] == 1
        assert (
            session.command(
                "exec", single["instance"]["id"], "--", "/bin/cat", "/data/history"
            )
            == "one\ntwo\nbroken\none\none\n"
        )
        remember()
        checked(
            "rollback_to_exclusive_volume_rejects_count_two_without_mutation_then_same_request_succeeds_after_scale_down_and_retains_data"
        )
        session.command("workload", "rm", "writer")
        session.command("volume", "rm", "data")
        checked(
            "stateful_updates_require_explicit_stop_before_start_and_rollback_retains_same_volume_identity_and_committed_data"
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
            checked("actual_previous_controller_rejects_revision_transition_schema")
        assert json.loads(session.command("workload", "ls", "--json")) == []
        assert json.loads(session.command("ps", "--json")) == []
        remember()
        session.wait(lambda: all(not process(record) for record in identities.values()))
        checked("all_workload_instances_publishers_and_observed_processes_are_removed")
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
            if session.daemon is None or session.daemon.poll() is not None:
                session.cell = current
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
        f"{'PASS' if clean else 'FAIL'}: {len(checks)} update checks through real CLI and KVM"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
