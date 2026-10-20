#!/usr/bin/env python3
"""Prove explicit rollback identity, draining, and exclusive storage across controller loss."""

import argparse
import http.client
import json
import shutil
import sqlite3
import sys
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites
from test_updates import SERVER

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
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-rollback-", default_dir="/var/tmp"))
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
    checks, identities, clients = [], {}, []
    clean = False
    report = {
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "program_driver_sha256": digest(REPO / "scripts/test_updates.py"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "faults_injected": True,
        "rollback_boundaries": [],
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def remember():
        paths = [
            *(root / "attempts").glob("*/status.json"),
            *(root / "publishers").glob("*/status.json"),
            *(root / "preparations").glob("*/status.json"),
        ]
        for path in paths:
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

    def inspect(name):
        remember()
        return json.loads(session.command("workload", "inspect", name))

    def rollout(value):
        return value["workload"]["replicas"][0].get("rollout") or {}

    def phase(name, kind):
        value = inspect(name)
        return value if rollout(value).get("phase", {}).get("kind") == kind else None

    def definition(name, release, port, volume=None):
        program = (
            'echo "$VALUE" >> /data/history; /bin/busybox sync; ' if volume else ""
        ) + SERVER
        text = (
            f'name="{name}"\nkind="service"\nimage="{registry.authority}/test/app:latest"\n'
            f'entrypoint="/bin/sh"\ncommand=["-c",{json.dumps(program)}]\n'
            f'publish=["{port}:8080"]\nuser="0:0"\negress="none"\nrestart="never"\n'
            f'[environment]\nVALUE="{release}"\n'
            '[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n'
            '[readiness]\nkind="http"\nport=8080\npath="/data"\ninterval_ms=100\ntimeout_ms=100\n'
            f'[update]\nstrategy="{"stop-before-start" if volume else "rolling"}"\n'
            "ready_timeout_ms=30000\ndrain_timeout_ms=30000\n"
        )
        if volume:
            text += f'[[mounts]]\nvolume="{volume}"\ntarget="/data"\n'
        path = root / f"{name}-{release}.toml"
        path.write_text(text)
        return path

    def deploy(path):
        return json.loads(session.command("deploy", path, "--json"))

    def rollback(name, revision, request, detached=True):
        return json.loads(
            session.command(
                "workload",
                "rollback",
                name,
                revision,
                "--request-id",
                request,
                "--json",
                *(["-d"] if detached else []),
            )
        )

    def pause(checkpoint):
        flag = faults / checkpoint
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.touch()
        return flag

    def snapshot(instance):
        return json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )

    def one_creation(request):
        with sqlite3.connect(
            f"file:{root / 'controller.db'}?mode=ro", uri=True
        ) as connection:
            # Creation receipts, unlike ps, retain evidence of removed duplicates.
            return connection.execute(
                "SELECT COUNT(*) FROM instances WHERE creation_request=?", (request,)
            ).fetchone()[0]

    try:
        session.start()
        port = unused_port()
        first = deploy(definition("web", "one", port))
        second = deploy(definition("web", "two", port))
        revisions = [
            (first["revision"]["id"], b"one\n"),
            (second["revision"]["id"], b"two\n"),
        ]
        publisher = inspect("web")["publication"]["process"]
        registry.selected = registry.other
        session.command("pull", registry.authority + "/test/app:latest")
        session.command("image", "prune", "--all", "--json")
        acquisitions = len(registry.records)

        for index, checkpoint in enumerate(
            (
                "rollout_accepted",
                "rollout_created",
                "rollout_ready",
                "rollout_promoted",
                "rollout_retiring",
            )
        ):
            revision, body = revisions[index % 2]
            previous = inspect("web")["instance"]
            previous_snapshot = snapshot(previous)
            request = str(uuid.uuid4())
            flag = pause(checkpoint)
            if index == 0:
                # Discard an accepted response before killing the controller.
                connection = session.send(
                    "/v1/workloads/web/rollback",
                    {"request_id": request, "revision": revision},
                )
                session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=45)
                connection.close()
            else:
                rollback("web", revision, request)
                session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=45)
            before = inspect("web")
            selection = rollout(before)
            assert selection["selection"]["revision"] == revision
            assert selection["previous_instance"] == previous["id"]
            if checkpoint in ("rollout_accepted", "rollout_created", "rollout_ready"):
                assert fetch(port) == revisions[(index + 1) % 2][1]
            session.crash_daemon()
            session.start()
            after = inspect("web")
            assert rollout(after) == selection
            assert after["publication"]["process"] == publisher
            if before.get("candidate"):
                assert after["candidate"]["id"] == before["candidate"]["id"]
                assert after["candidate"]["attempt"] == before["candidate"]["attempt"]
            replay = rollback("web", revision, request)
            assert replay["submission"]["revision"] == revision
            assert rollout(replay) == selection
            flag.unlink()
            completed = session.wait(lambda: phase("web", "succeeded"), timeout=45)
            session.wait(lambda: fetch(port) == body)
            assert completed["instance"]["id"] != previous["id"]
            assert (
                completed["instance"]["spec"]["image"]
                == first["instance"]["spec"]["image"]
            )
            assert (
                session.command(
                    "exec", completed["instance"]["id"], "--", "/bin/cat", "/tmp/starts"
                )
                == "once\n"
            )
            assert not process(previous_snapshot["supervisor"]) and not process(
                previous_snapshot["vmm"]["process"]
            )
            assert one_creation(selection["selection"]["run_request"]) == 1
            assert len(registry.records) == acquisitions
            report["rollback_boundaries"].append(
                {
                    "checkpoint": checkpoint,
                    "request": request,
                    "rollout": selection,
                    "instance": completed["instance"]["id"],
                }
            )
            checked(
                f"rollback_at_{checkpoint}_recovers_one_pinned_candidate_and_replays_original_receipt"
            )

        previous = inspect("web")["instance"]
        previous_snapshot = snapshot(previous)
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        clients.extend([response, connection])
        assert response.status == 200 and response.read(5) == b"tick\n"
        request = str(uuid.uuid4())
        selected = rollback("web", second["revision"]["id"], request)["submission"]
        draining = session.wait(lambda: phase("web", "draining"), timeout=45)
        deadline = rollout(draining)["phase"]["deadline"]
        assert fetch(port) == b"two\n" and process(previous_snapshot["vmm"]["process"])
        session.crash_daemon()
        assert response.read(5) == b"tick\n" and fetch(port) == b"two\n"
        session.start()
        assert rollout(inspect("web"))["phase"]["deadline"] == deadline
        assert (
            rollback("web", second["revision"]["id"], request)["submission"] == selected
        )
        for client in clients:
            client.close()
        clients.clear()
        final = session.wait(lambda: phase("web", "succeeded"), timeout=40)
        assert not process(previous_snapshot["vmm"]["process"])
        # A receipt for an earlier generation cannot revert this completed rollback.
        historical = report["rollback_boundaries"][0]
        replay = rollback("web", first["revision"]["id"], historical["request"])
        assert replay["instance"]["id"] == final["instance"]["id"]
        assert replay["workload"]["generation"] == final["workload"]["generation"]
        assert fetch(port) == b"two\n"
        checked(
            "rollback_drain_keeps_stream_vm_and_deadline_across_controller_loss_and_old_receipt_cannot_revert_new_generation"
        )
        session.command("workload", "rm", "web")

        session.command("volume", "create", "data", "--size", "32MiB")
        port = unused_port()
        writer = deploy(definition("writer", "one", port, "data"))
        changed = deploy(definition("writer", "two", port, "data"))
        previous_snapshot = snapshot(changed["instance"])
        flag = pause("rollout_before_create")
        request = str(uuid.uuid4())
        selected = rollback("writer", writer["revision"]["id"], request)["submission"]
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
        before = inspect("writer")
        assert before.get("candidate") is None
        assert not process(previous_snapshot["supervisor"]) and not process(
            previous_snapshot["vmm"]["process"]
        )
        session.crash_daemon()
        session.start()
        assert inspect("writer").get("candidate") is None
        assert (
            rollback("writer", writer["revision"]["id"], request)["submission"]
            == selected
        )
        flag.unlink()
        final = session.wait(lambda: phase("writer", "succeeded"), timeout=45)
        assert (
            final["instance"]["spec"]["mounts"] == writer["instance"]["spec"]["mounts"]
        )
        assert (
            session.command(
                "exec", final["instance"]["id"], "--", "/bin/cat", "/data/history"
            )
            == "one\ntwo\none\n"
        )
        assert one_creation(rollout(final)["selection"]["run_request"]) == 1
        checked(
            "stateful_rollback_confirms_previous_vm_termination_before_creation_and_preserves_volume_identity_data_and_receipt_after_crash"
        )
        session.command("workload", "rm", "writer")
        session.command("volume", "rm", "data")

        port = unused_port()
        original = deploy(definition("cancelled", "one", port))
        deploy(definition("cancelled", "two", port))
        flag = pause("rollout_accepted")
        request = str(uuid.uuid4())
        rollback("cancelled", original["revision"]["id"], request)
        session.wait(lambda: flag.with_suffix(".reached").exists())
        pending = rollout(inspect("cancelled"))["selection"]["run_request"]
        assert one_creation(pending) == 0
        session.command("workload", "rm", "cancelled")
        session.crash_daemon()
        session.start()
        flag.unlink()
        replacement = deploy(definition("cancelled", "replacement", port))
        assert replacement["workload"]["id"] != original["workload"]["id"]
        replay = rollback("cancelled", original["revision"]["id"], request)
        assert replay["workload"]["id"] == original["workload"]["id"]
        assert replay["workload"]["state"] == {"kind": "removed"}
        assert one_creation(pending) == 0
        assert inspect("cancelled")["instance"]["id"] == replacement["instance"]["id"]
        assert fetch(port) == b"replacement\n"
        checked(
            "removal_cancels_uncreated_rollback_across_crash_and_replay_cannot_target_reused_service_name"
        )
        session.command("workload", "rm", "cancelled")
        assert json.loads(session.command("ps", "--json")) == []
        assert json.loads(session.command("workload", "ls", "--json")) == []
        session.wait(lambda: all(not process(record) for record in identities.values()))
        checked(
            "all_owned_instances_publishers_builders_and_observed_processes_are_removed"
        )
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
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
