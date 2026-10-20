#!/usr/bin/env python3
"""Prove typed image failures, legacy recovery, launch errors, and real application exit status."""

import argparse
import gzip
import hashlib
import io
import json
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import BUILDER_PREPARER, digest
from node_observer import NodeObserver
from registry_fixture import RegistryFixture
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def altered_layout(destination, *, architecture=None, broken_link=False):
    shutil.copytree(REPO / "fixtures/oci/hello", destination)

    def put(data):
        checksum = hashlib.sha256(data).hexdigest()
        (destination / "blobs/sha256" / checksum).write_bytes(data)
        return "sha256:" + checksum, len(data)

    index = json.loads((destination / "index.json").read_bytes())
    descriptor = index["manifests"][0]
    manifest = json.loads(
        (destination / "blobs/sha256" / descriptor["digest"].split(":")[1]).read_bytes()
    )
    config = json.loads(
        (
            destination / "blobs/sha256" / manifest["config"]["digest"].split(":")[1]
        ).read_bytes()
    )
    if architecture:
        config["architecture"] = descriptor["platform"]["architecture"] = architecture
    if broken_link:
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w") as archive:
            entry = tarfile.TarInfo("broken-hardlink")
            entry.type, entry.linkname = tarfile.LNKTYPE, "absent-hardlink-target"
            archive.addfile(entry)
        raw = stream.getvalue()
        checksum, length = put(gzip.compress(raw, mtime=0))
        manifest["layers"].append(
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": checksum,
                "size": length,
            }
        )
        config["rootfs"]["diff_ids"].append("sha256:" + hashlib.sha256(raw).hexdigest())
    manifest["config"]["digest"], manifest["config"]["size"] = put(encoded(config))
    descriptor["digest"], descriptor["size"] = put(encoded(manifest))
    (destination / "index.json").write_bytes(encoded(index))
    return destination


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--older-assets", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-image-diag-", default_dir="/var/tmp"))
    arm = altered_layout(root / "arm", architecture="arm64")
    link = altered_layout(root / "link", broken_link=True)
    invalid = root / "invalid.oci.tar"
    invalid.write_bytes(b"not an OCI archive\n")
    fixture = RegistryFixture(REPO / "fixtures/oci/hello", arm)
    sessions, checks, evidence = [], [], {}
    session = CliSession(
        args.cell,
        root,
        args.report_dir,
        args.diagnostic_unjailed,
        args.assets,
        daemon_args=("--registry-http-loopback", fixture.authority),
    )
    sessions.append((session, NodeObserver(session)))
    report = {
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "assets_sha256": digest(args.assets),
        "older_assets_sha256": digest(args.older_assets),
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "observer.py").write_bytes(
        (REPO / "scripts/node_observer.py").read_bytes()
    )

    def checked(name):
        checks.append(name)
        print("PASS:", name, flush=True)

    def image(name, selected=session):
        return json.loads(selected.command("image", "inspect", name))["preparation"]

    def failed_import(name, source, category, selected=session, request=None):
        arguments = ["image", "import", source, "--name", name]
        if request:
            arguments += ["--request-id", request]
        result = selected.execute(*arguments, expected=1)
        assert f"[{category}]" in result.stderr, result.stderr
        job = selected.wait(
            lambda: (
                value
                if (value := image(name, selected))["state"]["kind"] == "failed"
                and value["cleanup"] == "resources_removed"
                else None
            ),
            timeout=30,
        )
        assert job["state"]["category"] == category, job
        evidence[name] = job
        return job

    def failed_pull(tag, category):
        request = str(uuid.uuid4())
        reference = f"{fixture.authority}/test/app:{tag}"
        result = session.execute("pull", reference, "--request-id", request, expected=1)
        assert f"[{category}]" in result.stderr, result.stderr
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request("GET", f"/v1/image-pulls/{request}")
            response = connection.getresponse()
            payload = response.read()
            assert response.status == 200, payload
            job = json.loads(payload)
        finally:
            connection.close()
        assert job["state"]["category"] == category and job["preparation"] is None, job
        evidence["pull-" + tag + "-" + category] = job

    try:
        session.start()
        original_request = str(uuid.uuid4())
        original = failed_import(
            "invalid", invalid, "invalid_input", request=original_request
        )
        checked("malformed_local_image_has_typed_invalid_input_diagnostic")
        failed_import("arm", arm, "guest_incompatible")
        checked("unsupported_local_platform_is_distinct_from_malformed_input")
        converted = failed_import("broken-link", link, "conversion_failed")
        assert (
            converted["resolution"] is not None
            and "umoci" in converted["state"]["reason"]
        )
        checked("unpacker_failure_preserves_typed_conversion_category_and_tool_cause")
        failed_pull("absent", "content_unavailable")
        checked("registry_404_is_content_unavailable_without_starting_a_builder")
        fixture.selected = fixture.other
        failed_pull("latest", "guest_incompatible")
        fixture.selected = fixture.primary
        checked("unsupported_registry_platform_retains_compatibility_category")
        fixture.mode = "bad-header"
        failed_pull("latest", "invalid_input")
        fixture.mode = "normal"
        checked("registry_integrity_failure_is_distinct_from_unavailable_content")

        bad_bundle = root / "unsupported.json"
        metadata = json.loads(args.assets.read_bytes())
        metadata["schema_version"] = 999
        bad_bundle.write_bytes(encoded(metadata))
        result = subprocess.run(
            [
                str(session.cell),
                "--socket",
                str(root / "incompatible.sock"),
                "daemon",
                "--state-dir",
                str(root / "incompatible-node"),
                "--guest-assets",
                str(bad_bundle),
                "--diagnostic-unjailed",
            ],
            capture_output=True,
            text=True,
            timeout=20,
            env=session.environment,
        )
        assert result.returncode == 1 and "[guest_incompatible]" in result.stderr, (
            result
        )
        checked("incompatible_guest_bundle_has_typed_host_startup_diagnostic")

        session.command(
            "image", "import", REPO / "fixtures/oci/hello.oci.tar", "--name", "hello"
        )
        result = session.execute(
            "run",
            "--name",
            "missing",
            "--entrypoint",
            "/not-present",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "hello",
            expected=1,
        )
        assert "application launch failed" in result.stderr, result.stderr
        assert session.inspect("missing")["observed"]["stage"] == "application"
        session.command("stop", "missing")
        session.command("rm", "missing")
        checked(
            "application_launch_failure_reports_actual_stage_instead_of_an_exit_code"
        )
        result = session.execute(
            "run",
            "--name",
            "exit23",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "hello",
            "--",
            "-c",
            "exit 23",
            expected=23,
        )
        assert "launch failed" not in result.stderr
        assert session.inspect("exit23")["observed"]["outcome"] == {
            "kind": "code",
            "value": 23,
        }
        session.command("rm", "exit23")
        checked("ordinary_nonzero_application_exit_keeps_its_actual_code_and_outcome")

        session.stop_daemon()
        with sqlite3.connect(root / "images.db") as database:
            record = json.loads(
                database.execute(
                    "SELECT record FROM preparations WHERE id=?", [original["id"]]
                ).fetchone()[0]
            )
            record["state"].pop("category")
            database.execute(
                "UPDATE preparations SET record=? WHERE id=?",
                [json.dumps(record), original["id"]],
            )
        session.start()
        legacy = image("invalid")
        assert legacy["state"]["category"] == "unclassified"
        assert legacy["state"]["reason"] == original["state"]["reason"]
        checked(
            "older_records_without_category_remain_readable_without_guessing_a_cause"
        )
        replay = failed_import(
            "invalid", invalid, "unclassified", request=original_request
        )
        assert (replay["id"], replay["attempt"]) == (
            original["id"],
            original["attempt"],
        )
        checked("failure_reclassification_does_not_authorize_automatic_reexecution")
        session.stop_daemon()
        session.guest_assets = args.older_assets
        older = json.loads(args.older_assets.read_bytes())
        if older.get("preparer") == BUILDER_PREPARER:
            session.start()
            failed_import("legacy-builder", invalid, "unclassified")
            checked(
                "older_builder_text_failures_remain_unclassified_instead_of_being_guessed"
            )
        else:
            try:
                session.start()
            except RuntimeError:
                assert session.daemon.wait(timeout=5) == 1
                message = session.daemon_logs[-1].read_text()
                assert "[guest_incompatible]" in message, message
                evidence["older_recipe_rejection"] = {
                    "preparer": older.get("preparer"),
                    "diagnostic": message,
                }
            else:
                raise AssertionError("an incompatible recipe started the daemon")
            checked("older_materialization_recipe_requires_an_explicit_bundle_rebuild")
            session.guest_assets = args.assets
            session.start()

        quota_root, quota_report = root / "quota", args.report_dir / "quota"
        quota_root.mkdir(mode=0o700)
        quota_report.mkdir(mode=0o700)
        quota = CliSession(
            args.cell,
            quota_root,
            quota_report,
            args.diagnostic_unjailed,
            args.assets,
            cache_limit_mib=128,
        )
        sessions.append((quota, NodeObserver(quota)))
        quota.start()
        job = failed_import(
            "quota",
            REPO / "fixtures/oci/hello.oci.tar",
            "resource_limit",
            selected=quota,
        )
        serial = json.loads(
            (quota_root / "preparations" / job["id"] / "serial.json").read_bytes()
        )
        assert b"CELL_BUILDER_COMMITTED" in bytes(serial["bytes"])
        checked(
            "publication_quota_failure_is_a_resource_limit_after_real_builder_completion"
        )
        report["result"] = "diagnostic_pass"
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        identities = {}
        for selected, observer in sessions:
            try:
                if selected.daemon is not None and selected.daemon.poll() is None:
                    selected.wait(
                        lambda: all(
                            entry["preparation"]["cleanup"] == "resources_removed"
                            for entry in json.loads(
                                selected.command("image", "ls", "--json")
                            )
                        ),
                        timeout=40,
                    )
                    for instance in json.loads(selected.command("ps", "--json")):
                        selected.command("stop", instance["id"])
                        selected.command("rm", instance["id"])
            except Exception:
                report["cleanup_error"] = traceback.format_exc()
                report["result"] = "failed"
            try:
                selected.stop_daemon()
            except Exception:
                report["cleanup_error"] = traceback.format_exc()
                report["result"] = "failed"
            try:
                for record in observer.stop():
                    identities[(record["pid"], record["start_ticks"])] = record
            except Exception:
                report["cleanup_error"] = traceback.format_exc()
                report["result"] = "failed"
        fixture.close()
        if any(process(record) for record in identities.values()):
            report["cleanup_error"] = (
                "recorded controller, supervisor, or VMM remains live"
            )
            report["result"] = "failed"
        report["observed_processes"] = list(identities.values())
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
