#!/usr/bin/env python3
"""Audit physical upload admission, its reproduced defect, and report scope."""

import argparse
import json
import sys
from pathlib import Path

from acceptance_process import process
from audit_scaling_reports import audit, digest

MIB = 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(directory):
    return json.loads((directory / "report.json").read_bytes())


def overlap(value):
    needed = value["upload_bytes"] + 512 * MIB
    return needed <= value["free_bytes"] < needed + value["application_pending_bytes"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "manifest",
        "qualification-dir",
        "shared-dir",
        "baseline-dir",
        "baseline-cell",
        "normal-cell",
        "cache-dir",
        "images-dir",
        "output",
    ):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    qualification = audit(manifest)
    included = {Path(item["directory"]).resolve() for item in manifest["reports"]}
    require(
        all(
            path.resolve() in included
            for path in (args.qualification_dir, args.shared_dir)
        ),
        "upload qualification is absent from the provenance manifest",
    )
    current, shared, baseline = (
        read(path)
        for path in (args.qualification_dir, args.shared_dir, args.baseline_dir)
    )
    require(
        baseline.get("result") == "reproduced"
        and baseline.get("baseline") is True
        and baseline.get("state_root") is None
        and not baseline.get("error")
        and not baseline.get("cleanup_error"),
        "baseline was not cleanly reproduced",
    )
    require(
        baseline["cell_sha256"] == digest(args.baseline_cell)
        and baseline["driver_sha256"] == digest(args.baseline_dir / "driver.py")
        and baseline["observer_sha256"] == digest(args.baseline_dir / "observer.py"),
        "baseline executable or source disagrees",
    )
    require(
        baseline["observed_processes"]
        and all(not process(item) for item in baseline["observed_processes"]),
        "baseline processes have not all ended",
    )
    require(
        baseline["cell_sha256"] != current["cell_sha256"] == shared["cell_sha256"],
        "baseline and corrected executable identities disagree",
    )
    for value in (baseline, current, shared):
        namespace = value["namespaces"]
        require(
            all(
                namespace["outer"][kind] != namespace["inner"][kind]
                for kind in ("mnt", "user")
            ),
            "fixture did not establish distinct user and mount namespaces",
        )
    for value in (baseline, current):
        require(
            overlap(value["evidence"]["overlap"]),
            "upload and VM promise overlap is not demonstrated",
        )
        require(
            value["evidence"]["overlap"]["owner"] in value["observed_processes"],
            "application owner is absent from recorded process evidence",
        )
    before, after = baseline["evidence"]["overlap"], current["evidence"]["overlap"]
    require(
        before["upload"]["staging"]
        and before["upload"]["staging"][0]["allocated_bytes"] < before["upload_bytes"],
        "baseline did not admit an unallocated upload",
    )
    require(
        after["response_status"] == 507
        and "disk capacity" in after["response"]["error"],
        "corrected admission did not reject before staging",
    )
    evidence = current["evidence"]
    builder = evidence["builder"]
    require(
        1024 * MIB <= builder["free_bytes"] < builder["promised_bytes"] + 1024 * MIB
        and "disk capacity" in builder["response"]["error"],
        "builder promise was ignored by upload admission",
    )
    pending = evidence["pending_upload"]
    require(
        pending["lease"]["staging"] == []
        and pending["marker"]["transfer"] == pending["transfer"]
        and pending["rejected_app"]["observed"]["stage"] == "admission"
        and "disk capacity" in pending["second_upload"]["error"],
        "unallocated upload did not fence both applications and other uploads",
    )
    timed = evidence["allocation_timeout"]
    require(
        current["allocation_timeout"] is True
        and 119 <= timed["elapsed_seconds"] <= 130
        and "deadline expired" in timed["response"]["error"],
        "whole-request production deadline was not demonstrated",
    )
    require(
        timed["retained_lease"]["staging"] == []
        and timed["retained_lease"]["record"]["transfer"] == pending["transfer"]
        and timed["rejected_app"]["observed"]["stage"] == "admission"
        and "disk capacity" in timed["second_upload"]["error"],
        "HTTP timeout released its still-running allocation promise",
    )
    require(
        "another daemon owns" in evidence["shutdown"]["competing_stderr"]
        and evidence["shutdown"]["lease_while_draining"]["record"]["transfer"]
        == pending["transfer"],
        "shutdown did not retain exclusive node ownership while allocation ran",
    )
    allocated = evidence["allocated_upload"]
    require(
        allocated["lease"]["staging"][0]["bytes"] == 512 * MIB
        and allocated["lease"]["staging"][0]["allocated_bytes"] >= 512 * MIB
        and 544 * MIB <= allocated["free_bytes"] < 768 * MIB
        and allocated["rejected_app"]["observed"]["stage"] == "admission"
        and allocated["small_app"]["observed"]["kind"] == "running",
        "allocated blocks were ignored or their future charge was counted twice",
    )
    require(
        evidence["after_shutdown"]["observed"]["kind"] == "running"
        and evidence["crash"]["fresh"]["observed"]["kind"] == "running",
        "confirmed controller termination did not permit fresh execution",
    )
    require(
        "checksum mismatch" in evidence["checksum_failure"]["error"],
        "checksum rejection is missing",
    )
    duplicate = evidence["duplicate"]
    require(
        duplicate["pin"]["staging"] == []
        and duplicate["free_bytes"] < 513 * MIB
        and duplicate["receipt"]["artifact"]
        == evidence["complete_upload"]["receipt"]["artifact"]
        and "checksum mismatch" in evidence["changed_duplicate"]["error"],
        "cached reception copied data or skipped incoming checksum validation",
    )
    require(
        shared["evidence"]["uncertain"]["upload_rejection"]["status"] == 507
        and shared["evidence"]["unreadable_budget"]["upload_rejection"]["status"]
        == 503,
        "unknown or unreadable builder ownership did not block uploads",
    )
    require(
        shared["product_collected_unknown_operation"] is False,
        "fixture teardown was confused with product collection of unknown work",
    )
    require(
        "preparation lifetime guard disappeared"
        in shared["evidence"]["unreadable_budget"]["cached_source_replay"],
        "known source request replay was blocked by unavailable resource ownership",
    )
    supplementary = []
    normal_hash = digest(args.normal_cell)
    for directory, expected in ((args.cache_dir, 12), (args.images_dir, 19)):
        value = read(directory)
        require(
            value.get("result") in ("pass", "diagnostic_pass")
            and len(value["checks"]) == expected
            and len(set(value["checks"])) == expected
            and value["cell_sha256"] == normal_hash,
            "supplementary regression did not pass with the qualified normal executable",
        )
        supplementary.append(
            {
                "directory": str(directory.resolve()),
                "checks": expected,
                "report_sha256": digest(directory / "report.json"),
                "archived_source_sha256": digest(directory / "driver.py"),
                "self_reported_driver_hash_available": "driver_sha256" in value,
                "full_process_ledger_available": "observed_processes" in value,
                "state_root_recorded": "state_root" in value,
            }
        )
    result = {
        "result": "pass",
        "qualification": qualification,
        "baseline_report_sha256": digest(args.baseline_dir / "report.json"),
        "baseline_ended_processes": len(baseline["observed_processes"]),
        "allocation_timeout_seconds": timed["elapsed_seconds"],
        "supplementary": supplementary,
        "functional_checks": qualification["checks"]
        + sum(item["checks"] for item in supplementary),
        "scope": "core reports bind drivers and ended recorded processes; supplementary legacy reports omit their own driver hash and complete process ledger",
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(
        f"PASS: upload/VM overlap, physical allocation, deadline ownership, and {qualification['checks']} audited core checks"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(f"upload admission audit: {error}", file=sys.stderr)
        sys.exit(1)
