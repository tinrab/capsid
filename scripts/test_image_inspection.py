#!/usr/bin/env python3
"""Exercise image inspection across preparation, cache damage, registry aliases, and eviction."""

import argparse
import json
import shutil
import sys
import threading
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--fault-checkpoints", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-image-inspect-", default_dir="/var/tmp"))
    fixture = RegistryFixture(REPO / "fixtures/oci/hello")
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=(
            "--builder-concurrency",
            "1",
            "--registry-http-loopback",
            fixture.authority,
        ),
    )
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    checks, records, evidence = [], {}, {}
    report = {
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "assets_sha256": digest(args.assets),
        "fault_checkpoints": args.fault_checkpoints,
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())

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

    def wait(predicate, timeout=30):
        def observed():
            remember()
            return predicate()

        return session.wait(observed, timeout=timeout)

    def checked(name):
        checks.append(name)
        print("PASS:", name, flush=True)

    def inspect(name):
        return json.loads(session.command("image", "inspect", name))

    def ready(name):
        return wait(
            lambda: (
                value
                if (value := inspect(name))["preparation"]["state"]["kind"] == "ready"
                and value["preparation"]["cleanup"] == "resources_removed"
                else None
            )
        )

    def post(path, body):
        connection = session.send(path, body)
        try:
            response = connection.getresponse()
            payload = response.read()
            assert response.status == 200, payload
            return json.loads(payload)
        finally:
            connection.close()

    def submit(name, archive, reference=None):
        checksum = digest(archive)
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request("PUT", f"/v1/artifacts/{checksum}", archive.read_bytes())
            response = connection.getresponse()
            payload = response.read()
            assert response.status == 200, payload
            transfer = json.loads(payload)["transfer"]
        finally:
            connection.close()
        job = post(
            "/v1/image-imports",
            {
                "request_id": str(uuid.uuid4()),
                "name": name,
                "archive": f"sha256:{checksum}",
                "reference": reference,
            },
        )
        post(f"/v1/transfers/{transfer}/release", {})
        return job

    def read_count():
        return int(
            dict(
                line.split(": ")
                for line in Path(f"/proc/{session.daemon.pid}/io")
                .read_text()
                .splitlines()
            )["rchar"]
        )

    stop_observer = threading.Event()

    def observe_commands():
        while not stop_observer.wait(0.02):
            try:
                remember()
            except (FileNotFoundError, ProcessLookupError):
                pass
            except Exception:
                report["observer_error"] = traceback.format_exc()
                return

    observer = threading.Thread(target=observe_commands, daemon=True)
    observer.start()
    try:
        session.start()
        if args.fault_checkpoints:
            (faults / "builder_preparation").touch(mode=0o600)
        first = submit("hello", REPO / "fixtures/oci/hello.oci.tar", "hello")
        if args.fault_checkpoints:
            wait(lambda: (faults / "builder_preparation.reached").exists())
            preparing = inspect("hello")
            submit("waiting", REPO / "fixtures/oci/nonroot.oci.tar")
            queued = inspect("waiting")
            for value in (preparing, queued):
                assert (
                    value["target_platform"] == "linux/amd64"
                    and value["platform"] is None
                )
                assert value["cache"]["prepared"]["state"] == "no_result"
                assert value["cache"]["source_archive"]["state"] == "present"
            assert preparing["preparation"]["state"]["kind"] == "preparing"
            assert queued["preparation"]["state"]["kind"] == "queued"
            checked(
                "queued_and_preparing_images_show_target_platform_without_claiming_resolution"
            )
            (faults / "builder_preparation").unlink()
        value = ready("hello")
        if args.fault_checkpoints:
            ready("waiting")
        assert value["source_reference"] == "hello"
        assert value["platform"] == value["target_platform"] == "linux/amd64"
        assert value["preparation"]["id"] == first["id"]
        assert value["preparation"]["resolution"]["manifest"] == fixture.primary
        assert value["cache"]["prepared"]["state"] == "present"
        evidence["ready"] = value
        checked(
            "ready_inspection_preserves_existing_fields_and_reports_resolved_platform_and_reference"
        )

        prepared_id = value["preparation"]["state"]["image"]["id"]
        directory = root / "images" / prepared_id
        manifest_path = directory / "prepared.json"
        manifest = json.loads(manifest_path.read_bytes())
        paths = [
            root / "artifacts" / first["request"]["archive"].split(":", 1)[1],
            manifest_path,
            *(
                directory / manifest[name]["path"]
                for name in ("kernel", "runtime", "application")
            ),
        ]
        inodes = {}
        for path in paths:
            stat = path.stat()
            inodes[(stat.st_dev, stat.st_ino)] = stat.st_size
        expected = {
            "bytes": sum(inodes.values()),
            "charged_bytes": sum(
                (size + 4095) // 4096 * 4096 for size in inodes.values()
            ),
            "objects": len(inodes),
        }
        assert value["cache"]["footprint"] == expected
        alias = submit("alias", REPO / "fixtures/oci/hello.oci.tar", "hello")
        assert (
            alias["id"] == first["id"] and inspect("alias")["cache"] == value["cache"]
        )
        checked("per_image_cache_footprint_matches_actual_inodes_and_shared_aliases")

        before = read_count()
        assert inspect("hello")["cache"]["prepared"]["state"] == "present"
        consumed = read_count() - before
        assert consumed < 1024 * 1024, consumed
        evidence["inspection_controller_rchar"] = consumed
        evidence["application_disk_bytes"] = manifest["application"]["size_bytes"]
        checked("inspection_reads_bounded_metadata_instead_of_the_application_disk")
        assert (
            session.command(
                "run",
                "--name",
                "inspected",
                "--memory-mib",
                128,
                "--writable-mib",
                32,
                "hello",
            )
            == "works\n"
        )
        session.command("rm", "inspected")
        checked("inspected_prepared_image_executes_in_a_real_vm")

        application = directory / manifest["application"]["path"]
        saved = root / "saved-application"
        application.rename(saved)
        try:
            missing = inspect("hello")
            assert missing["preparation"]["state"]["kind"] == "ready"
            assert missing["cache"]["prepared"]["state"] == "unavailable"
            assert missing["cache"]["footprint"] is None
        finally:
            saved.rename(application)
        checked(
            "missing_cached_artifact_preserves_history_and_reports_incomplete_usage"
        )

        application.rename(saved)
        application.symlink_to(saved)
        try:
            invalid = inspect("hello")
            assert invalid["cache"]["prepared"]["state"] == "unavailable"
            assert "not a regular file" in invalid["cache"]["prepared"]["reason"]
            assert invalid["cache"]["footprint"] is None
        finally:
            application.unlink()
            saved.rename(application)
        checked("cache_inspection_refuses_artifact_symlinks")

        saved_manifest = root / "saved-manifest"
        manifest_path.rename(saved_manifest)
        manifest_path.write_bytes(b" " * (1024 * 1024))
        try:
            before = read_count()
            invalid = inspect("hello")
            consumed = read_count() - before
            assert "exceeds 64 KiB" in invalid["cache"]["prepared"]["reason"]
            assert invalid["cache"]["footprint"] is None and consumed < 512 * 1024
            evidence["oversized_metadata_controller_rchar"] = consumed
        finally:
            manifest_path.unlink()
            saved_manifest.rename(manifest_path)
        checked(
            "oversized_prepared_metadata_is_bounded_and_does_not_break_catalog_inspection"
        )

        for reference in (
            f"{fixture.authority}/test/app:latest",
            f"{fixture.authority}/test/app@{fixture.primary}",
        ):
            session.command("pull", reference)
            registry_image = ready(reference)
            assert registry_image["source_reference"] == reference
            assert registry_image["preparation"]["state"]["image"]["id"] == prepared_id
        checked("registry_tag_and_digest_aliases_report_their_own_source_references")
        remember()
        session.crash_daemon()
        session.start()
        restarted = inspect("hello")
        assert (
            restarted["preparation"]["id"] == first["id"]
            and restarted["cache"] == value["cache"]
        )
        checked(
            "inspection_survives_controller_restart_without_changing_image_identity"
        )
        assert inspect(first["id"])["preparation"]["id"] == first["id"]
        shadow = submit(first["id"], REPO / "fixtures/oci/nonroot.oci.tar")
        assert ready(first["id"])["preparation"]["id"] == shadow["id"] != first["id"]
        checked(
            "preparation_id_lookup_works_and_an_exact_catalog_alias_takes_precedence"
        )
        bad_archive = root / "invalid.oci.tar"
        bad_archive.write_bytes(b"not an OCI archive\n")
        submit("invalid-source", bad_archive)
        failed = wait(
            lambda: (
                value
                if (value := inspect("invalid-source"))["preparation"]["state"]["kind"]
                == "failed"
                and value["preparation"]["cleanup"] == "resources_removed"
                else None
            )
        )
        assert failed["platform"] is None and failed["target_platform"] == "linux/amd64"
        assert failed["cache"]["prepared"]["state"] == "no_result"
        assert failed["cache"]["source_archive"]["state"] == "present"
        assert failed["preparation"]["state"]["reason"]
        checked(
            "failed_preparation_retains_source_and_diagnostic_without_claiming_platform_resolution"
        )
        session.command("image", "prune", "--all", "--json")
        session.execute("image", "inspect", "hello", expected=1)
        evicted = inspect(first["id"])
        assert evicted["preparation"]["availability"] == "evicted"
        assert evicted["preparation"]["state"]["kind"] == "ready"
        assert evicted["cache"]["source_archive"]["state"] == "missing"
        assert evicted["cache"]["prepared"]["state"] == "missing"
        assert evicted["cache"]["footprint"] == {
            "bytes": 0,
            "charged_bytes": 0,
            "objects": 0,
        }
        assert (
            evicted["platform"] == "linux/amd64"
            and evicted["source_reference"] == "hello"
        )
        evidence["evicted"] = evicted
        checked(
            "eviction_reports_zero_present_usage_while_preserving_success_and_platform_history"
        )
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
                )
            )
            for instance in json.loads(session.command("ps", "--json")):
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])
            remember()
        except Exception:
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        fixture.close()
        stop_observer.set()
        observer.join(timeout=5)
        if observer.is_alive() or report.get("observer_error"):
            report["cleanup_error"] = report.get(
                "observer_error", "process observer did not stop"
            )
            report["result"] = "failed"
        if any(process(record) for record in records.values()):
            report["cleanup_error"] = (
                "recorded controller, builder, or VMM remains live"
            )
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
