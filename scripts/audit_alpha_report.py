#!/usr/bin/env python3
"""Verify an alpha archive and its recorded acceptance evidence without running VMs."""

import argparse
import hashlib
import json
import tarfile
from pathlib import Path

from release_bundle import digest, state_versions

REPO = Path(__file__).resolve().parent.parent
ACCEPTED = {"pass", "diagnostic_pass", "diagnostic_partial"}
REQUIRED_REPORTS = {
    "acceptance-ssh",
    "portable",
    "jobs",
    "upgrade",
    "compatibility",
    "node-networking-current",
    "placement",
}
PERSISTENT_CHECKS = {
    "acceptance-ssh": {
        "named_volume_survives_auto_removed_writer_and_is_read_by_a_new_vm",
    },
    "jobs": {
        "finite_job_named_volume_result_survives_instance_removal_and_is_readable_by_another_job",
    },
    "volumes": {
        "competing_writable_and_read_only_attachments_are_rejected_before_vmm_creation",
        "stopped_references_block_deletion_and_management_copy_and_start_preserve_volume_data",
        "instance_removal_preserves_the_volume_for_a_replacement_instance",
        "sole_read_only_attachment_reads_committed_data_and_rejects_writes_even_as_guest_root",
        "creation_and_removal_tombstones_prevent_name_reuse_from_retargeting_old_requests",
        "explicit_numeric_volume_ownership_supports_converted_nonroot_images_across_restart",
        "eight_distinct_volumes_map_to_their_drives_and_cleanly_remount_read_only_after_shutdown",
    },
}


def audit(directory, verify_source=False, require_persistent_storage=False):
    summary = json.loads((directory / "summary.json").read_bytes())
    archive = REPO / summary["archive"]
    if digest(archive) != summary["archive_sha256"]:
        raise ValueError("candidate archive differs from the recorded SHA-256")
    with tarfile.open(archive, "r:gz") as stream:
        member = stream.getmember("release.json")
        if not member.isfile() or member.size > 65536:
            raise ValueError("invalid candidate manifest")
        manifest = json.load(stream.extractfile(member))
        files = manifest["files"]
        seen = set()
        for member in stream:
            if member.isdir():
                continue
            if not member.isfile():
                raise ValueError(f"nonregular candidate entry: {member.name}")
            if member.name in seen:
                raise ValueError(f"duplicate candidate entry: {member.name}")
            seen.add(member.name)
            if member.name == "release.json":
                continue
            record = files.get(member.name)
            if (
                record is None
                or member.size != record["size_bytes"]
                or member.mode != record["mode"]
            ):
                raise ValueError(
                    f"candidate entry differs from manifest: {member.name}"
                )
            with stream.extractfile(member) as payload:
                if (
                    hashlib.file_digest(payload, "sha256").hexdigest()
                    != record["sha256"]
                ):
                    raise ValueError(
                        f"candidate payload differs from manifest: {member.name}"
                    )
        if seen != set(files) | {"release.json"}:
            raise ValueError("candidate entries differ from manifest")
    if state_versions(manifest["state_versions"]) != summary["state_versions"]:
        raise ValueError("summary state formats differ from the candidate")
    expected_cell = manifest["files"]["bin/cell"]["sha256"]
    if expected_cell != summary["cell_sha256"]:
        raise ValueError("summary executable differs from the candidate")
    checks, deferred, names, reports = 0, set(), set(), {}
    for item in summary["reports"]:
        if item["name"] in names:
            raise ValueError(f"duplicate acceptance report: {item['name']}")
        names.add(item["name"])
        report = json.loads((REPO / item["report"]).read_bytes())
        reports[item["name"]] = report
        if report["result"] != item["result"] or report["result"] not in ACCEPTED:
            raise ValueError(f"failed or changed report: {item['name']}")
        if len(report.get("checks", [])) != item["checks"]:
            raise ValueError(f"changed check count: {item['name']}")
        if (
            report.get("archive_sha256", summary["archive_sha256"])
            != summary["archive_sha256"]
        ):
            raise ValueError(f"report identifies a different archive: {item['name']}")
        if report.get("cell_sha256") != expected_cell:
            raise ValueError(
                f"report identifies a different executable: {item['name']}"
            )
        if report.get("cleanup_error") or report.get("cleanup_errors"):
            raise ValueError(f"unverified cleanup: {item['name']}")
        removed = (
            report.get("state_removed") is True
            or report.get("scratch_removed") is True
            or ("state_root" in report and report["state_root"] is None)
        )
        if not removed or report.get("retained_state"):
            raise ValueError(f"acceptance state was not removed: {item['name']}")
        omitted = report.get("deferred_checks", [])
        if omitted != item["deferred"] or bool(omitted) != (
            report["result"] == "diagnostic_partial"
        ):
            raise ValueError(
                f"partial scope is not recorded consistently: {item['name']}"
            )
        checks += item["checks"]
        deferred.update(omitted)
    if checks != summary["checks"]:
        raise ValueError("summary check count differs from its reports")
    if not REQUIRED_REPORTS <= names:
        raise ValueError(f"missing alpha reports: {sorted(REQUIRED_REPORTS - names)}")
    if require_persistent_storage:
        storage = summary.get("storage_acceptance", {})
        if (
            deferred
            or storage.get("deferred") is not False
            or storage.get("filesystem_magic") not in {"ef53", "58465342", "9123683e"}
            or summary.get("work_removed") is not True
            or summary.get("retained_work")
        ):
            raise ValueError("persistent-storage acceptance is incomplete or deferred")
        for name, required in PERSISTENT_CHECKS.items():
            if name not in reports or not required <= set(reports[name]["checks"]):
                raise ValueError(f"missing persistent-storage checks: {name}")
    if verify_source:
        sources = json.loads((directory / "source-files.json").read_bytes())
        for name, expected in sources.items():
            if digest(REPO / name) != expected:
                raise ValueError(f"source differs from the recorded candidate: {name}")
    return {
        "result": "candidate_evidence_consistent",
        "archive_sha256": summary["archive_sha256"],
        "checks": checks,
        "deferred_checks": sorted(deferred),
        "candidate_status": summary["status"],
        "source_verified": verify_source,
        "persistent_storage_verified": require_persistent_storage,
        "runtime_checks_rerun": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--verify-source", action="store_true")
    parser.add_argument("--require-persistent-storage", action="store_true")
    args = parser.parse_args()
    try:
        print(
            json.dumps(
                audit(
                    args.report_dir, args.verify_source, args.require_persistent_storage
                ),
                indent=2,
            )
        )
    except (OSError, ValueError, KeyError, tarfile.TarError) as error:
        parser.exit(1, f"alpha evidence: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
