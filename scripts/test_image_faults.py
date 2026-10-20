#!/usr/bin/env python3
"""Exercise image preparation recovery and controller responsiveness with real KVM.

Requires the explicit fault-injection host build. Checkpoints are absent in normal builds.
"""

import argparse
import json
import os
import shutil
import signal
import sys
import tarfile
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument(
        "--other-archive", type=Path, default=REPO / "fixtures/oci/nonroot.oci.tar"
    )
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-image-fault-", default_dir="/var/tmp"))
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    checks, timings, evidence = [], {}, []
    identities = {}
    clean = False
    cleanup_error = None
    transfers = {}

    def remember():
        for path in list((root / "attempts").glob("*/status.json")) + list(
            (root / "preparations").glob("*/status.json")
        ):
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

    def arm(name):
        (faults / name).touch(mode=0o600)
        (faults / f"{name}.reached").unlink(missing_ok=True)

    def reached(name):
        value = session.wait(
            lambda: json.loads((faults / f"{name}.reached").read_text()), timeout=30
        )
        remember()
        return value

    def release(name):
        (faults / name).unlink()

    def post(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            value = response.read()
            assert response.status == 200, value
            return json.loads(value)
        finally:
            connection.close()

    def image(name):
        remember()
        return json.loads(session.command("image", "inspect", name))["preparation"]

    def finished(name, kind):
        return session.wait(
            lambda: (
                value
                if (value := image(name))["state"]["kind"] == kind
                and value["cleanup"] == "resources_removed"
                else None
            ),
            timeout=45,
        )

    def timed(name, action, limit=2):
        started = time.monotonic()
        value = action()
        timings[name] = time.monotonic() - started
        assert timings[name] < limit, (name, timings[name])
        return value

    def upload(path):
        archive_digest = digest(path)
        assert path.stat().st_size < 16 * 1024 * 1024, (
            "this test expects small fixtures"
        )
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                "PUT", f"/v1/artifacts/{archive_digest}", path.read_bytes()
            )
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200, body
            transfers[archive_digest] = json.loads(body)["transfer"]
        finally:
            connection.close()
        return archive_digest

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "seed",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        seed = session.wait(
            lambda: (
                value
                if (value := session.inspect("seed"))["observed"].get(
                    "application_ready"
                )
                else None
            )
        )
        archive_digest = upload(args.archive)

        arm("builder_preparation")
        arm("builder_resolved")
        arm("builder_publication")
        arm("builder_ready")
        request = {
            "request_id": str(uuid.uuid4()),
            "archive": f"sha256:{archive_digest}",
            "name": "hello",
            "reference": None,
        }
        # Closing the connection discards the response, not the durable operation.
        connection = session.send("/v1/image-imports", request)
        marker = reached("builder_preparation")
        connection.close()
        before = image("hello")
        assert process(marker["process"])
        alias = post(
            "/v1/image-imports",
            dict(request, request_id=str(uuid.uuid4()), name="alias"),
        )
        assert alias["id"] == before["id"] and alias["attempt"] == before["attempt"]
        assert post("/v1/image-imports", request)["id"] == before["id"]
        timed("ps_during_conversion", lambda: session.command("ps", "--json"))
        timed("inspect_during_conversion", lambda: session.inspect("seed"))
        assert "CELL_APP_READY" in timed(
            "logs_during_conversion", lambda: session.command("logs", "seed")
        )
        timed(
            "stop_during_conversion", lambda: session.command("stop", "seed"), limit=5
        )
        session.command("rm", "seed")
        post(f"/v1/transfers/{transfers[archive_digest]}/release", {})
        session.command("image", "prune", "--all", "--json")
        assert (root / "artifacts" / archive_digest).is_file()
        checks.append(
            "prune_protects_pending_preparation_source_without_transfer_receipt"
        )
        checks += [
            "lost_import_response_keeps_one_operation",
            "concurrent_aliases_share_one_builder",
            "lifecycle_responsive_during_preparation",
        ]
        session.crash_daemon()
        session.start()
        assert image("hello")["attempt"] == before["attempt"]
        assert process(marker["process"])
        release("builder_preparation")
        resolved = reached("builder_resolved")
        status_path = root / "preparations" / before["id"] / "status.json"
        status = json.loads(status_path.read_text())
        assert status["vmm"]["kind"] == "running" and status["resolution"][
            "manifest"
        ].startswith("sha256:")
        assert resolved["process"] == marker["process"]
        session.crash_daemon()
        session.start()
        session.wait(lambda: image("hello")["resolution"] == status["resolution"])
        assert process(resolved["process"]) and process(status["vmm"]["process"])
        release("builder_resolved")
        checks.append(
            "resolved_digest_is_durable_before_materialization_and_survives_restart"
        )
        publication = reached("builder_publication")
        assert publication["process"] == marker["process"]
        status = json.loads(
            (root / "preparations" / before["id"] / "status.json").read_text()
        )
        assert (
            status["vmm"]["kind"] == "exited"
            and status["state"]["stage"] == "publishing"
        )
        session.crash_daemon()
        session.start()
        assert process(publication["process"])
        assert post("/v1/image-imports", request)["id"] == before["id"]
        release("builder_publication")
        reached("builder_ready")
        durable = json.loads(status_path.read_text())
        assert durable["state"]["kind"] == "ready"
        durable_image = root / "images" / durable["state"]["image"]["id"]
        assert image("hello")["state"]["kind"] == "preparing"
        session.command("image", "prune", "--all", "--json")
        assert durable_image.is_dir()
        release("builder_ready")
        checks.append(
            "prune_protects_durable_builder_result_before_catalog_observation"
        )
        ready = finished("hello", "ready")
        assert ready["id"] == before["id"] and ready["attempt"] == before["attempt"]
        evidence.append(ready)
        manifest = json.loads(
            (
                root / "images" / ready["state"]["image"]["id"] / "prepared.json"
            ).read_text()
        )
        assert manifest["application"]["size_bytes"] == 32 * 1024 * 1024
        checks += [
            "daemon_restart_during_preparation_keeps_same_helper",
            "daemon_restart_before_publication_keeps_same_result",
            "small_image_disk_compacted_to_32_mib",
        ]

        # Force a cache-hit result to become Ready after prune captures its roots.
        arm("builder_resolved")
        arm("builder_ready")
        race_archive = root / "race.oci.tar"
        race_archive.write_bytes(args.archive.read_bytes() + bytes(10_240))
        race_digest = upload(race_archive)
        race_request = dict(
            request,
            request_id=str(uuid.uuid4()),
            name="racing-cache-hit",
            archive=f"sha256:{race_digest}",
        )
        post("/v1/image-imports", race_request)
        post(f"/v1/transfers/{transfers[race_digest]}/release", {})
        reached("builder_resolved")
        arm("prune_collecting")
        prune_id = str(uuid.uuid4())
        post("/v1/cache/prunes", {"request_id": prune_id, "all": True})
        reached("prune_collecting")
        release("builder_resolved")
        reached("builder_ready")
        assert image("racing-cache-hit")["state"]["kind"] == "preparing"
        release("prune_collecting")

        def prune_finished():
            connection = UnixHTTP(session.socket_path)
            try:
                connection.request("GET", f"/v1/cache/prunes/{prune_id}")
                response = connection.getresponse()
                value = json.loads(response.read())
                assert value["state"]["kind"] != "failed", value
                return value if value["state"]["kind"] == "complete" else None
            finally:
                connection.close()

        session.wait(prune_finished)
        assert (root / "images" / ready["state"]["image"]["id"]).is_dir()
        release("builder_ready")
        raced = finished("racing-cache-hit", "ready")
        assert raced["state"]["cache_hit"] is True
        checks.append(
            "prune_refreshes_snapshot_after_concurrent_cache_hit_releases_conversion_lock"
        )

        # Disk hashing and formatting belong to the supervisor, while control stays available.
        arm("supervisor_preparation")
        spec = dict(
            seed["spec"],
            name="paused",
            image=ready["state"]["image"]["id"],
            argv=["/bin/echo", "must-not-run"],
        )
        creation = timed(
            "create_before_disk_preparation",
            lambda: post(
                "/v1/instances", {"request_id": str(uuid.uuid4()), "spec": spec}
            ),
        )
        paused = reached("supervisor_preparation")
        timed("ps_during_instance_preparation", lambda: session.command("ps", "--json"))
        timed("inspect_during_instance_preparation", lambda: session.inspect("paused"))
        timed(
            "stop_intent_during_instance_preparation",
            lambda: post(
                f"/v1/instances/{creation['instance']['id']}/stop",
                {"request_id": str(uuid.uuid4())},
            ),
        )
        release("supervisor_preparation")
        stopped = session.wait(
            lambda: (
                value
                if (value := session.inspect("paused"))["observed"]["kind"] == "stopped"
                else None
            ),
            timeout=30,
        )
        snapshot = json.loads(
            (root / "attempts" / paused["attempt"] / "status.json").read_text()
        )
        assert (
            snapshot["vmm"] == {"kind": "exited", "code": None}
            and stopped["observed"]["outcome"] is None
        )
        assert session.command("logs", "paused") == ""
        session.command("rm", "paused")
        checks.append("stop_during_disk_preparation_prevents_application_launch")

        application = (
            root
            / "images"
            / ready["state"]["image"]["id"]
            / manifest["application"]["path"]
        )
        application.chmod(0o600)
        original = None
        try:
            with application.open("r+b") as disk:
                original = disk.read(1)
                disk.seek(0)
                disk.write(bytes([original[0] ^ 1]))
                disk.flush()
                os.fsync(disk.fileno())
            corrupt_spec = dict(
                spec,
                name="corrupt",
                process=dict(
                    spec.get("process", {}),
                    readiness={
                        "kind": "http",
                        "port": 8080,
                        "path": "/",
                        "interval_ms": 100,
                        "timeout_ms": 100,
                        "success_threshold": 1,
                        "failure_threshold": 1,
                    },
                ),
            )
            creation = timed(
                "readiness_admission_defers_checksum_work",
                lambda: post(
                    "/v1/instances",
                    {"request_id": str(uuid.uuid4()), "spec": corrupt_spec},
                ),
            )
            failed = session.wait(
                lambda: (
                    value
                    if (value := session.inspect("corrupt"))["observed"]["kind"]
                    == "failed"
                    else None
                ),
                timeout=30,
            )
            assert (
                failed["observed"]["stage"] == "preparation"
                and "checksum mismatch" in failed["observed"]["reason"]
            )
            snapshot = json.loads(
                (
                    root / "attempts" / creation["instance"]["attempt"] / "status.json"
                ).read_text()
            )
            assert snapshot["vmm"] == {"kind": "exited", "code": None}
            session.command("rm", "corrupt")
        finally:
            if original is not None:
                with application.open("r+b") as disk:
                    disk.write(original)
                    disk.flush()
                    os.fsync(disk.fileno())
            application.chmod(0o444)
        checks.append("supervisor_rejects_corrupt_disk_before_vmm_creation")

        # Losing a builder after shutdown cannot publish or boot a partial output.
        arm("builder_publication")
        upload(args.archive)
        failed_request = dict(
            request, request_id=str(uuid.uuid4()), name="interrupted", reference="hello"
        )
        failed_job = post("/v1/image-imports", failed_request)
        marker = reached("builder_publication")
        assert process(marker["process"])
        os.kill(marker["process"]["pid"], signal.SIGKILL)
        session.wait(lambda: not process(marker["process"]))
        release("builder_publication")
        failed = finished("interrupted", "failed")
        assert failed["id"] == failed_job["id"]
        assert post("/v1/image-imports", failed_request)["id"] == failed_job["id"]
        retry = post(
            "/v1/image-imports", dict(failed_request, request_id=str(uuid.uuid4()))
        )
        assert (
            retry["id"] != failed_job["id"]
            and retry["attempt"] != failed_job["attempt"]
        )
        evidence += [failed, finished("interrupted", "ready")]
        assert evidence[-1]["state"]["cache_hit"] is True
        assert evidence[-1]["state"]["image"]["id"] == ready["state"]["image"]["id"]
        assert (
            session.command(
                "run",
                "--name",
                "recovered",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "interrupted",
            )
            == "works\n"
        )
        session.command("rm", "recovered")
        assert not list((root / "attempts").iterdir()) and not list(
            (root / "instances").iterdir()
        )
        checks += [
            "interrupted_publication_never_becomes_ready",
            "failed_request_retry_preserves_original_failure",
            "explicit_new_request_recovers_with_fresh_attempt",
        ]

        # A valid cached manifest never excuses corrupt bytes in a new transport.
        corrupt = root / "corrupt.oci.tar"
        payload = bytearray(args.archive.read_bytes())
        with tarfile.open(args.archive) as archive:
            member = next(
                member
                for member in archive
                if member.isfile()
                and payload[member.offset_data : member.offset_data + 2] == b"\x1f\x8b"
            )
        payload[member.offset_data + 20] ^= 1
        corrupt.write_bytes(payload)
        bad_request = dict(
            request,
            request_id=str(uuid.uuid4()),
            name="bad-source",
            archive=f"sha256:{upload(corrupt)}",
        )
        post("/v1/image-imports", bad_request)
        bad = finished("bad-source", "failed")
        assert (
            "blob size or digest mismatch" in bad["state"]["reason"]
            and bad["resolution"] is None
        ), bad
        assert image("hello")["state"]["image"]["id"] == ready["state"]["image"]["id"]
        evidence.append(bad)
        checks.append("cached_conversion_does_not_bypass_source_digest_validation")

        # A completed canonical result survives loss before operation publication.
        other = upload(args.other_archive)
        arm("builder_cached")
        cached_request = dict(
            request,
            request_id=str(uuid.uuid4()),
            name="committed",
            archive=f"sha256:{other}",
        )
        committed = post("/v1/image-imports", cached_request)
        marker = reached("builder_cached")
        status = json.loads(
            (root / "preparations" / committed["id"] / "status.json").read_text()
        )
        assert status["vmm"]["kind"] == "exited" and process(marker["process"])
        key = status["resolution"]["conversion"].split(":", 1)[1]
        canonical = json.loads((root / "conversions" / key / "ready.json").read_text())
        post(f"/v1/transfers/{transfers[other]}/release", {})
        session.command("image", "prune", "--all", "--json")
        assert (root / "images" / canonical["id"]).is_dir()
        assert (root / "artifacts" / other).is_file()
        checks.append("prune_protects_unpublished_canonical_result_and_writer_lease")
        os.kill(marker["process"]["pid"], signal.SIGKILL)
        session.wait(lambda: not process(marker["process"]))
        release("builder_cached")
        failed = finished("committed", "failed")
        assert post("/v1/image-imports", cached_request)["id"] == failed["id"]
        post("/v1/image-imports", dict(cached_request, request_id=str(uuid.uuid4())))
        recovered = finished("committed", "ready")
        assert (
            recovered["id"] != committed["id"]
            and recovered["state"]["cache_hit"] is True
        )
        assert recovered["state"]["image"]["id"] == canonical["id"]
        evidence += [failed, recovered]
        checks.append(
            "canonical_commit_survives_owner_loss_before_operation_publication"
        )
        clean = True
    finally:
        # Release paused owners so cleanup can converge even when an assertion fails.
        for flag in faults.iterdir():
            if flag.suffix != ".reached":
                flag.unlink(missing_ok=True)
        try:
            remember()
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
            for directory in (root / "preparations").glob("*"):
                destination = args.report_dir / directory.name
                destination.mkdir(mode=0o700)
                for name in ("status.json", "serial.json"):
                    if (directory / name).exists():
                        shutil.copyfile(directory / name, destination / name)
        except Exception as error:
            clean = False
            cleanup_error = str(error)
        finally:
            session.stop_daemon()
        if any(process(record) for record in identities.values()):
            clean = False
            cleanup_error = "recorded helper or VMM processes are still live"
        report = {
            "schema_version": 1,
            "result": ("diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass")
            if clean
            else "failed",
            "checks": checks,
            "timings_seconds": timings,
            "evidence": evidence,
            "host_kernel": os.uname().release,
            "cell_sha256": digest(session.cell),
            "driver_sha256": digest(Path(__file__)),
            "observed_processes": list(identities.values()),
            "state_root": None if clean else str(root),
            "cleanup_error": cleanup_error,
        }
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        else:
            print(
                f"state retained at {root}; confirm helpers and VMMs stopped before removal",
                file=sys.stderr,
            )
    print(
        f"{'PASS' if clean else 'FAIL'}: image preparation recovery, bounded control latency, and cleanup"
    )
    return 0 if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
