#!/usr/bin/env python3
"""Audit diagnostic provenance, full process ledgers, and the real deadline's original VM."""

import argparse
import json
import sys
from pathlib import Path

from acceptance_process import process
from audit_scaling_reports import audit, digest

SCRIPTS = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--deadline-report", type=Path, required=True)
    parser.add_argument("--deadline-cell", type=Path, required=True)
    parser.add_argument("--deadline-assets", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    ordinary = audit(json.loads(args.manifest.read_bytes()))
    deadline_path = args.deadline_report / "report.json"
    report = json.loads(deadline_path.read_bytes())
    if (
        report["result"] != "diagnostic_pass"
        or len(report["checks"]) != 6
        or len(set(report["checks"])) != 6
        or report["state_root"] is not None
        or report.get("cleanup_error")
        or report.get("error")
        or not 175 <= report["elapsed_seconds"] <= 230
        or report["cell_sha256"] != digest(args.deadline_cell)
        or report["driver_sha256"] != digest(SCRIPTS / "test_builder_timeout.py")
        or report["guest_assets"] != json.loads(args.deadline_assets.read_bytes())
        or report["archive_sha256"]
        != digest(SCRIPTS.parent / "fixtures/oci/hello.oci.tar")
    ):
        raise ValueError("deadline outcome, timing, or input provenance does not match")
    before, failed, fresh = report["status_before"], report["failed"], report["fresh"]
    if (
        before["host_boot_id"]
        != Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        or before["vmm"]["kind"] != "running"
        or failed["state"]["kind"] != "failed"
        or failed["state"]["category"] != "deadline_exceeded"
        or failed["cleanup"] != "resources_removed"
        or (failed["id"], failed["attempt"])
        != (report["original"]["id"], report["original"]["attempt"])
        or fresh["id"] == failed["id"]
        or fresh["attempt"] == failed["attempt"]
        or fresh["state"]["kind"] != "ready"
    ):
        raise ValueError(
            "deadline identity, failure category, or explicit recovery does not match"
        )
    recorded = [before["supervisor"], before["vmm"]["process"]]
    if any(process(record) for record in recorded):
        raise ValueError("original deadline supervisor or VMM remains alive")
    result = {
        "result": "diagnostic_pass",
        "checks": ordinary["checks"] + 6,
        "full_ledger_audit": ordinary,
        "deadline": {
            "report_sha256": digest(deadline_path),
            "cell_sha256": report["cell_sha256"],
            "driver_sha256": report["driver_sha256"],
            "assets_sha256": digest(args.deadline_assets),
            "elapsed_seconds": report["elapsed_seconds"],
            "original_ended_processes": recorded,
            "scope": "original deadline supervisor and VMM; the legacy driver has no full process ledger",
        },
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(
        f"PASS: {result['checks']} checks; {ordinary['unique_ended_processes']} full-ledger identities and both original deadline processes ended"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"diagnostic audit: {error}", file=sys.stderr)
        sys.exit(1)
