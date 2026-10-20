#!/usr/bin/env python3
"""Prove bounded parallel builders, shared conversion, and restart adoption with KVM."""

import argparse
import fcntl
import json
import shutil
import sys
import tarfile
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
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
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-builders-", default_dir="/var/tmp"))
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, records, evidence = [], {}, {}
    observer = NodeObserver(session)
    report = {
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "assets_sha256": digest(args.assets),
        "archive_sha256": digest(args.archive),
        "other_archive_sha256": digest(args.other_archive),
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "observer.py").write_bytes(
        (REPO / "scripts/node_observer.py").read_bytes()
    )

    def remember():
        for path in [
            *(root / "preparations").glob("*/status.json"),
            *(root / "attempts").glob("*/status.json"),
        ]:
            value = json.loads(path.read_bytes())
            owned = [value["supervisor"]]
            if value.get("vmm", {}).get("kind") == "running":
                owned.append(value["vmm"]["process"])
            for record in owned:
                records[(record["pid"], record["start_ticks"])] = record
        if session.daemon is not None and session.daemon.poll() is None:
            pid = session.daemon.pid
            ticks = int(
                Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
            )
            records[(pid, ticks)] = {"pid": pid, "start_ticks": ticks}

    def wait(predicate, timeout=20):
        def observed():
            remember()
            return predicate()

        return session.wait(observed, timeout=timeout)

    def checked(name):
        checks.append(name)
        print("PASS:", name, flush=True)

    def arm(name):
        (faults / name).touch(mode=0o600)
        (faults / f"{name}.reached").unlink(missing_ok=True)

    def reached(name):
        return wait(lambda: json.loads((faults / f"{name}.reached").read_bytes()))

    def release(name):
        (faults / name).unlink()

    def image(name):
        return json.loads(session.command("image", "inspect", name))["preparation"]

    def ready(name, timeout=20):
        return wait(
            lambda: (
                job
                if (job := image(name))["state"]["kind"] == "ready"
                and job["cleanup"] == "resources_removed"
                else None
            ),
            timeout,
        )

    def upload(path):
        assert path.stat().st_size < 16 * 1024 * 1024, "use small OCI fixtures"
        checksum = digest(path)
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request("PUT", f"/v1/artifacts/{checksum}", path.read_bytes())
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200, body
        finally:
            connection.close()
        return f"sha256:{checksum}"

    def submit(name, archive, request=None):
        body = {
            "request_id": request or str(uuid.uuid4()),
            "name": name,
            "archive": archive,
            "reference": None,
        }
        connection = session.send("/v1/image-imports", body)
        try:
            response = connection.getresponse()
            payload = response.read()
            assert response.status == 200, payload
            return json.loads(payload)
        finally:
            connection.close()

    def repack(source, name, offset=1):
        target = root / name
        with tarfile.open(source) as old, tarfile.open(target, "w") as new:
            for member in old.getmembers():
                member.mtime += offset
                new.addfile(
                    member, old.extractfile(member) if member.isfile() else None
                )
        assert digest(source) != digest(target)
        return target

    try:
        session.start()
        archive = upload(args.archive)
        other = upload(args.other_archive)
        variant = upload(repack(args.archive, "variant.tar"))
        other_variant = upload(repack(args.other_archive, "other-variant.tar"))
        arm("builder_preparation")
        request = str(uuid.uuid4())
        first = submit("first", archive, request)
        reached("builder_preparation")
        hold_first = f"builder_resolved-{first['attempt']}"
        arm(hold_first)
        release("builder_preparation")
        reached(hold_first)
        first_status = json.loads(
            (root / "preparations" / first["id"] / "status.json").read_bytes()
        )
        assert first_status["vmm"]["kind"] == "running" and process(
            first_status["vmm"]["process"]
        )
        assert submit("first", archive, request)["id"] == first["id"]
        alias = submit("alias", archive)
        assert (alias["id"], alias["attempt"]) == (first["id"], first["attempt"])
        checked("concurrent_import_alias_and_request_replay_share_one_builder_attempt")

        unrelated = submit("other", other)
        other_ready = ready("other", timeout=12)
        assert process(first_status["supervisor"]) and process(
            first_status["vmm"]["process"]
        )
        assert image("first")["state"]["kind"] == "preparing"
        assert (
            other_ready["resolution"]["manifest"]
            != image("first")["resolution"]["manifest"]
        )
        checked("unrelated_image_completes_while_first_builder_vm_is_paused")

        arm("builder_preparation")
        shared = submit("shared", variant)
        reached("builder_preparation")
        hold_shared = f"builder_publication-{shared['attempt']}"
        arm(hold_shared)
        release("builder_preparation")
        reached(hold_shared)
        queued = submit("queued", other_variant)
        assert image("queued")["state"]["kind"] == "queued"
        assert not (root / "preparations" / queued["id"] / "status.json").exists()
        checked("third_distinct_upload_waits_at_the_default_two_builder_limit")

        shared_status = json.loads(
            (root / "preparations" / shared["id"] / "status.json").read_bytes()
        )
        key = shared_status["resolution"]["conversion"]
        evidence["conversion_key"] = key
        evidence["jobs"] = [first, unrelated, shared, queued]
        release(hold_first)
        wait(lambda: image("first")["resolution"] == shared_status["resolution"])
        with (root / "conversions" / key.removeprefix("sha256:") / "owner.lock").open(
            "rb"
        ) as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                raise AssertionError(
                    "publication did not retain its exclusive conversion lock"
                )
        assert image("first")["state"]["kind"] == "preparing"
        checked(
            "different_transport_archives_of_one_manifest_share_exclusive_materialization"
        )

        remember()
        session.crash_daemon()
        session.daemon_args = ("--builder-concurrency", "1")
        session.start()
        assert process(first_status["supervisor"]) and process(
            shared_status["supervisor"]
        )
        assert image("first")["attempt"] == first["attempt"]
        assert image("shared")["attempt"] == shared["attempt"]
        assert image("queued")["state"]["kind"] == "queued"
        release(hold_shared)
        first_ready, shared_ready = ready("first"), ready("shared")
        ready("queued")
        assert first_ready["state"]["cache_hit"] is True
        assert shared_ready["state"]["cache_hit"] is False
        assert (
            first_ready["state"]["image"]["id"] == shared_ready["state"]["image"]["id"]
        )
        checked(
            "controller_restart_with_lower_limit_adopts_work_and_resumes_the_queue_without_duplicate_conversion"
        )
        assert (
            session.command(
                "run",
                "--name",
                "converted",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "alias",
            )
            == "works\n"
        )
        session.command("rm", "converted")
        checked("shared_prepared_image_runs_in_a_real_application_vm")
        session.stop_daemon()
        try:
            for record in observer.stop():
                records[(record["pid"], record["start_ticks"])] = record
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.daemon_args = ("--builder-concurrency", "4")
        session.start()
        arm("builder_preparation")
        burst = [
            submit(
                f"burst-{index}",
                upload(repack(args.archive, f"burst-{index}.tar", index + 2)),
            )
            for index in range(5)
        ]
        wait(
            lambda: all(
                image(f"burst-{index}")["state"]["kind"] == "preparing"
                for index in range(4)
            )
        )
        for job in burst[:4]:
            snapshot = json.loads(
                (root / "preparations" / job["id"] / "status.json").read_bytes()
            )
            assert process(snapshot["supervisor"])
        assert image("burst-4")["state"]["kind"] == "queued"
        assert not (root / "preparations" / burst[4]["id"] / "status.json").exists()
        evidence["four_builder_admission"] = burst
        release("builder_preparation")
        for index in range(5):
            assert ready(f"burst-{index}")["state"]["cache_hit"] is True
        checked("configured_four_builder_limit_admits_four_and_queues_the_fifth")
        for value in ("0", "5"):
            result = session.execute(
                "daemon", "--builder-concurrency", value, expected=2
            )
            assert "1..=4" in result.stderr
        checked("invalid_builder_limits_are_rejected_at_the_cli_boundary")
        report["result"] = "diagnostic_pass"
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        for path in faults.iterdir():
            if not path.name.endswith(".reached"):
                path.unlink()
        try:
            if session.daemon is None or session.daemon.poll() is not None:
                session.start()
            wait(
                lambda: all(
                    entry["preparation"]["cleanup"] == "resources_removed"
                    for entry in json.loads(session.command("image", "ls", "--json"))
                ),
                timeout=40,
            )
            for instance in json.loads(session.command("ps", "--json")):
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])
            remember()
            for path in (root / "preparations").glob("*/status.json"):
                shutil.copyfile(
                    path, args.report_dir / f"{path.parent.name}.status.json"
                )
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        if any(process(record) for record in records.values()):
            report["cleanup_error"] = "recorded builder or VMM remains alive"
            report["result"] = "failed"
        report["observed_processes"] = list(records.values())
        report["state_root"] = (
            None if report["result"] == "diagnostic_pass" else str(root)
        )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if report["state_root"] is None:
            shutil.rmtree(root)
    return 0 if report["result"] == "diagnostic_pass" else 1


if __name__ == "__main__":
    sys.exit(main())
