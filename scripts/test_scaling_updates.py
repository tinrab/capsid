#!/usr/bin/env python3
"""Prove multi-replica readiness, updates, count changes, and pinned rollback through KVM."""

import argparse
import http.client
import json
import shutil
import sys
import traceback
import uuid
from collections import Counter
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
PROGRAM = (
    'if [ "$AUTO_READY" = 1 ]; then mkdir -p /tmp/www; echo ready > /tmp/www/ready; fi; '
    + PROGRAM
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-scale-updates-", default_dir="/var/tmp"))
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
    checks, identities, clients = [], {}, {}
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "program_driver_sha256": digest(REPO / "scripts/test_scaling.py"),
        "guest_assets": json.loads(args.assets.read_bytes()),
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def remember():
        remember_execution(root, identities)

    def inspect():
        remember()
        return json.loads(session.command("workload", "inspect", "web"))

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

    def observe():
        value = inspect()
        assert len(inflight(value)) <= 1, "multiple simultaneous replacement candidates"
        return value

    def definition(count, release, automatic=True, timeout=60000):
        path = root / f"web-{release}-{count}.toml"
        path.write_text(
            f'name="web"\nkind="service"\nreplicas={count}\nimage="{registry.authority}/test/app:latest"\n'
            f'entrypoint="/bin/sh"\ncommand=["-c",{json.dumps(PROGRAM)}]\n'
            f'publish=["{port}:8080"]\negress="none"\nuser="0:0"\nrestart="never"\n'
            f'[environment]\nVALUE="{release}"\nAUTO_READY="{int(automatic)}"\n'
            '[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n'
            '[readiness]\nkind="http"\nport=8080\npath="/ready"\ninterval_ms=100\ntimeout_ms=100\n'
            f"[update]\nready_timeout_ms={timeout}\ndrain_timeout_ms=30000\n"
        )
        return path

    def deploy(path, *options):
        return json.loads(session.command("deploy", path, "--json", *options))

    def scale(count, *options):
        return json.loads(
            session.command(
                "scale", "web", "--replicas", str(count), "--json", *options
            )
        )

    def healthy(instance):
        return (
            instance
            and instance["observed"]["kind"] == "running"
            and instance["observed"].get("application_ready")
        )

    def converged(count, revision=None):
        value = observe()
        if (
            len(active(value)) != count
            or len(value["replicas"]) != count
            or inflight(value)
        ):
            return None
        if not all(healthy(entry["instance"]) for entry in value["replicas"]):
            return None
        if revision and not all(
            entry["replica"]["revision"] == revision
            and entry["replica"]["generation"]
            == value["workload"]["template_generation"]
            for entry in value["replicas"]
        ):
            return None
        return value if len(value["publication"]["targets"]) == count else None

    def missing_candidate():
        value = observe()
        for entry in inflight(value):
            candidate = entry["candidate"]
            status = candidate and candidate["observed"].get("readiness")
            if status and status["last_result"] == {"kind": "http_status", "code": 404}:
                return value, entry
        return None

    def permit(instance):
        session.command(
            "exec", instance["id"], "--", "/bin/sh", "-c", "echo ready > /tmp/www/ready"
        )

    def payload(instance):
        return session.command(
            "exec", instance["id"], "--", "/bin/cat", "/tmp/www/data"
        ).encode()

    def close_stream(boot):
        connection, response = clients.pop(boot)
        response.close()
        connection.close()

    def entry_boot(entry):
        return payload(entry["instance"]).splitlines()[1]

    try:
        session.start()
        port = unused_port()
        initial_request = str(uuid.uuid4())
        first_path = definition(3, "v1")
        deploy(first_path, "--request-id", initial_request)
        first = session.wait(lambda: converged(3), timeout=40)
        original_revision = first["workload"]["revision"]
        original_image = first["replicas"][0]["instance"]["spec"]["image"]
        original_ids = {entry["instance"]["id"] for entry in first["replicas"]}
        publisher = first["publication"]["process"]
        original_payloads = {payload(entry["instance"]) for entry in first["replicas"]}
        counts = Counter(fetch(port) for _ in range(12))
        assert set(counts) == original_payloads and set(counts.values()) == {4}
        checked(
            "three_ready_replicas_have_distinct_vms_and_balanced_application_traffic"
        )

        unready = first["replicas"][1]["instance"]
        excluded = payload(unready)
        session.command(
            "exec", unready["id"], "--", "/bin/busybox", "rm", "/tmp/www/ready"
        )
        session.wait(lambda: len(observe()["publication"]["targets"]) == 2)
        assert excluded not in {fetch(port) for _ in range(8)}
        assert session.inspect(unready["id"])["observed"]["kind"] == "running"
        permit(unready)
        session.wait(lambda: converged(3), timeout=10)
        assert {
            entry["instance"]["id"] for entry in observe()["replicas"]
        } == original_ids
        checked(
            "one_replica_readiness_loss_withdraws_only_its_route_without_replacing_any_vm"
        )

        for _ in range(3):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            connection.request("GET", "/cgi-bin/stream")
            response = connection.getresponse()
            assert response.status == 200 and response.readline() == b"v1\n"
            boot = response.readline().strip()
            assert response.readline() == b"tick\n" and boot not in clients
            clients[boot] = (connection, response)
        update_request = str(uuid.uuid4())
        accepted = deploy(
            definition(3, "v2", False), "-d", "--request-id", update_request
        )
        selected = accepted["submission"]
        value, updating = session.wait(missing_candidate, timeout=40)
        first_slot = updating["replica"]["id"]
        first_candidate = updating["candidate"]
        first_old_boot = entry_boot(updating)
        assert {entry["instance"]["id"] for entry in active(value)} == original_ids
        assert len(json.loads(session.command("ps", "--json"))) == 4
        assert len(value["publication"]["targets"]) == 3
        assert all(fetch(port).startswith(b"v1\n") for _ in range(6))
        checked("unready_update_candidate_preserves_all_three_healthy_serving_replicas")

        scale(4, "-d")

        def new_initial():
            value = observe()
            new = [
                entry
                for entry in active(value)
                if entry["replica"]["id"]
                not in {entry["replica"]["id"] for entry in first["replicas"]}
            ]
            return (
                (value, new[0])
                if len(new) == 1
                and new[0]["instance"]
                and new[0]["instance"]["observed"]["kind"] == "running"
                else None
            )

        grown, added = session.wait(new_initial, timeout=40)
        assert (
            grown["workload"]["template_generation"] == selected["template_generation"]
        )
        assert inflight(grown)[0]["candidate"]["id"] == first_candidate["id"]
        assert len(grown["publication"]["targets"]) == 3
        permit(added["instance"])
        session.wait(lambda: len(observe()["publication"]["targets"]) == 4)
        checked(
            "scale_up_during_candidate_start_keeps_its_identity_and_adds_current_template_without_restarting_old_replicas"
        )

        permit(first_candidate)

        def first_draining():
            value = observe()
            entry = next(
                entry for entry in active(value) if entry["replica"]["id"] == first_slot
            )
            return (
                value
                if entry["replica"]["rollout"]["phase"]["kind"] == "draining"
                else None
            )

        draining = session.wait(first_draining)
        assert len(draining["publication"]["targets"]) == 4
        assert clients[first_old_boot][1].readline() == b"tick\n"
        shrunk = scale(2, "-d")
        assert (
            shrunk["workload"]["template_generation"] == selected["template_generation"]
        )
        retired = [
            entry
            for entry in shrunk["replicas"]
            if entry["replica"]["state"]["kind"] == "retiring"
        ]
        assert {entry["replica"]["id"] for entry in retired} == {
            first_slot,
            added["replica"]["id"],
        }
        assert len(active(shrunk)) == 2
        session.wait(lambda: len(observe()["publication"]["targets"]) == 2)
        assert clients[first_old_boot][1].readline() == b"tick\n"

        def retirement_draining():
            value = observe()
            entry = next(
                entry
                for entry in value["replicas"]
                if entry["replica"]["id"] == first_slot
            )
            return (
                value
                if entry["replica"]["state"].get("phase", {}).get("kind") == "draining"
                else None
            )

        before = session.wait(retirement_draining)
        before_retired = next(
            entry["replica"]
            for entry in before["replicas"]
            if entry["replica"]["id"] == first_slot
        )
        session.crash_daemon()
        assert clients[first_old_boot][1].readline() == b"tick\n"
        session.start()
        after = observe()
        assert (
            next(
                entry["replica"]
                for entry in after["replicas"]
                if entry["replica"]["id"] == first_slot
            )
            == before_retired
        )
        assert after["workload"]["generation"] == before["workload"]["generation"]
        assert {entry["replica"]["id"] for entry in active(after)} == {
            entry["replica"]["id"] for entry in active(before)
        }
        assert after["publication"]["process"] == publisher
        close_stream(first_old_boot)
        checked(
            "scale_down_during_drain_retires_promoted_pair_and_extra_replica_preserving_healthy_siblings_and_recovers_after_controller_loss"
        )

        # The remaining two old slots update one at a time. Their held streams
        # prevent cleanup, so each transition is observed rather than sampled.
        for _ in range(2):
            value, entry = session.wait(missing_candidate, timeout=40)
            old_boot = entry_boot(entry)
            permit(entry["candidate"])
            slot = entry["replica"]["id"]

            def next_draining():
                value = observe()
                current = next(
                    entry for entry in active(value) if entry["replica"]["id"] == slot
                )
                return (
                    value
                    if current["replica"]["rollout"]["phase"]["kind"] == "draining"
                    else None
                )

            session.wait(next_draining)
            assert clients[old_boot][1].readline() == b"tick\n"
            close_stream(old_boot)
        updated = session.wait(lambda: converged(2, selected["revision"]), timeout=40)
        assert not clients
        assert updated["publication"]["process"] == publisher
        assert not original_ids & {
            entry["instance"]["id"] for entry in updated["replicas"]
        }
        assert {fetch(port).splitlines()[0] for _ in range(8)} == {b"v2"}
        replay = deploy(root / "web-v2-3.toml", "--request-id", update_request)
        assert (
            replay["submission"] == selected
            and replay["workload"]["desired_replicas"] == 2
        )
        assert {entry["instance"]["id"] for entry in replay["replicas"]} == {
            entry["instance"]["id"] for entry in updated["replicas"]
        }
        checked(
            "remaining_replicas_update_serially_and_drain_each_owned_old_attempt_before_cleanup"
        )

        healthy_ids = {entry["instance"]["id"] for entry in updated["replicas"]}
        failed = deploy(definition(2, "broken", False, timeout=10000), "-d")

        def all_failed():
            value = observe()
            return (
                value
                if len(active(value)) == 2
                and all(
                    entry["replica"].get("rollout", {}).get("phase", {}).get("kind")
                    == "failed"
                    for entry in active(value)
                )
                else None
            )

        failures = session.wait(all_failed, timeout=60)
        assert failures["workload"]["revision"] == failed["submission"]["revision"]
        assert {entry["instance"]["id"] for entry in active(failures)} == healthy_ids
        assert len(failures["publication"]["targets"]) == 2
        assert {fetch(port).splitlines()[0] for _ in range(8)} == {b"v2"}
        failed_requests = {
            entry["replica"]["id"]: entry["replica"]["rollout"]["selection"][
                "run_request"
            ]
            for entry in active(failures)
        }
        scale(3, "-d")
        session.wait(
            lambda: (
                len(active(observe())) == 3
                and all(entry["instance"] for entry in active(observe()))
            ),
            timeout=40,
        )
        session.crash_daemon()
        session.start()
        grown = observe()
        for entry in active(grown):
            if entry["replica"]["id"] in failed_requests:
                assert (
                    entry["replica"]["rollout"]["selection"]["run_request"]
                    == failed_requests[entry["replica"]["id"]]
                )
                assert entry["replica"]["rollout"]["phase"]["kind"] == "failed"
        scale(2, "-d")
        session.wait(lambda: len(observe()["replicas"]) == 2)
        assert {entry["instance"]["id"] for entry in active(observe())} == healthy_ids
        checked(
            "failed_template_preserves_healthy_capacity_and_count_changes_and_recovery_never_retry_its_failed_slots"
        )

        registry.selected = registry.other
        session.command("image", "prune", "--all", "--json")
        requests_before = len(registry.records)
        rollback_request = str(uuid.uuid4())
        rolled = json.loads(
            session.command(
                "workload",
                "rollback",
                "web",
                original_revision,
                "--request-id",
                rollback_request,
                "--json",
            )
        )
        rolled = session.wait(lambda: converged(2, original_revision), timeout=40)
        rollback_selection = rolled["workload"]["template_generation"]
        assert rolled["workload"]["desired_replicas"] == 2
        assert all(
            entry["instance"]["spec"]["image"] == original_image
            for entry in rolled["replicas"]
        )
        rolled_ids = {entry["instance"]["id"] for entry in rolled["replicas"]}
        assert not rolled_ids & (original_ids | healthy_ids)
        assert len(registry.records) == requests_before
        assert rolled["publication"]["process"] == publisher
        assert {fetch(port).splitlines()[0] for _ in range(8)} == {b"v1"}
        checked(
            "rollback_of_original_three_replica_revision_preserves_current_count_two_and_pinned_image_after_tag_move_and_prune"
        )

        repeated = json.loads(
            session.command("workload", "rollback", "web", original_revision, "--json")
        )
        repeated = session.wait(lambda: converged(2, original_revision), timeout=40)
        repeated_ids = {entry["instance"]["id"] for entry in repeated["replicas"]}
        assert repeated["workload"]["template_generation"] > rollback_selection
        assert not repeated_ids & rolled_ids
        replay = json.loads(
            session.command(
                "workload",
                "rollback",
                "web",
                original_revision,
                "--request-id",
                rollback_request,
                "--json",
            )
        )
        assert replay["submission"]["replicas"] == 2
        assert replay["submission"]["template_generation"] == rollback_selection
        assert {entry["instance"]["id"] for entry in replay["replicas"]} == repeated_ids
        assert (
            replay["workload"]["template_generation"]
            == repeated["workload"]["template_generation"]
        )
        assert len(registry.records) == requests_before
        checked(
            "explicit_same_revision_rollback_creates_fresh_vms_and_old_receipt_cannot_repeat_or_undo_it"
        )

        remember()
        session.command("workload", "rm", "web")
        session.wait(
            lambda: all(not process(record) for record in identities.values()),
            timeout=20,
        )
        assert json.loads(session.command("ps", "--json")) == []
        checked(
            "all_observed_publishers_builders_and_replica_attempts_terminate_on_removal"
        )
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        for connection, response in clients.values():
            response.close()
            connection.close()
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
    print(f"PASS: {len(checks)} multi-replica update checks through real CLI and KVM")
    return 0


if __name__ == "__main__":
    sys.exit(main())
