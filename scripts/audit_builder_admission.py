#!/usr/bin/env python3
"""Audit shared admission proof, its reproduced baseline, and regression provenance."""

import argparse
import json
import sys
from pathlib import Path

from acceptance_process import process
from audit_scaling_reports import audit, digest


def overlap(evidence):
    free = evidence["free_bytes"]
    needed = (evidence["candidate_writable_mib"] + 512) * 1024 * 1024
    return 0 < needed <= free < needed + evidence["builder_reservation_bytes"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--qualification-dir", type=Path, required=True)
    parser.add_argument("--baseline-dir", type=Path, required=True)
    parser.add_argument("--baseline-cell", type=Path, required=True)
    parser.add_argument("--copy-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    qualification = audit(manifest)
    if args.qualification_dir.resolve() not in {
        Path(item["directory"]).resolve() for item in manifest["reports"]
    }:
        raise ValueError(
            "shared-admission report is absent from the provenance manifest"
        )
    current = json.loads((args.qualification_dir / "report.json").read_bytes())
    baseline = json.loads((args.baseline_dir / "report.json").read_bytes())
    for report in (current, baseline):
        namespaces = report["namespaces"]
        if any(
            namespaces["outer"][kind] == namespaces["inner"][kind]
            for kind in ("mnt", "user")
        ):
            raise ValueError(
                "fixture did not establish distinct user and mount namespaces"
            )
    if (
        baseline.get("result") != "reproduced"
        or not baseline.get("baseline")
        or baseline.get("state_root") is not None
        or baseline.get("error")
        or baseline.get("cleanup_error")
        or baseline.get("cell_sha256") != digest(args.baseline_cell)
        or baseline.get("driver_sha256") != digest(args.baseline_dir / "driver.py")
        or baseline.get("observer_sha256") != digest(args.baseline_dir / "observer.py")
        or len(baseline.get("checks", [])) != 1
    ):
        raise ValueError(
            "baseline was not reproduced with the recorded executable and driver"
        )
    if not baseline.get("observed_processes") or any(
        process(item) for item in baseline["observed_processes"]
    ):
        raise ValueError("baseline cleanup lacks ended process evidence")
    if (
        baseline["cell_sha256"] == current["cell_sha256"]
        or not overlap(baseline["evidence"])
        or not overlap(current["evidence"])
    ):
        raise ValueError(
            "baseline and current reports do not straddle a real reserved-disk overlap"
        )
    before = baseline["evidence"]["candidate_outcome"]["observed"]
    after = current["evidence"]["candidate_outcome"]["observed"]
    native = baseline["evidence"]["candidate_supervisor"]
    if (
        native["attempt"] != baseline["evidence"]["candidate_outcome"]["attempt"]
        or native["vmm"]["kind"] != "not_started"
        or not baseline["evidence"]["candidate_backing_absent"]
        or native["supervisor"] not in baseline["observed_processes"]
    ):
        raise ValueError(
            "baseline does not prove supervisor creation before disk allocation"
        )
    if (
        before["kind"] != "pending"
        or after["kind"] != "failed"
        or after["stage"] != "admission"
    ):
        raise ValueError(
            "baseline admission and current rejection are not demonstrated"
        )
    evidence = current["evidence"]
    for kind in ("disk_waiter", "memory_waiter"):
        queued, ready = evidence[kind]["queued"], evidence[kind]["ready"]
        if (
            queued["state"]["kind"] != "queued"
            or ready["state"]["kind"] != "ready"
            or (queued["id"], queued["attempt"]) != (ready["id"], ready["attempt"])
        ):
            raise ValueError(
                "queued work did not preserve its attempt through release of application capacity"
            )
    for key in ("memory_rejection", "memory_after_restart", "disk_after_restart"):
        state = evidence[key]["observed"]
        if state["kind"] != "failed" or state["stage"] != "admission":
            raise ValueError("resource pressure did not reject application admission")
    unknown = evidence["uncertain"]
    if unknown["unknown"]["state"]["kind"] != "unknown" or unknown["unknown"][
        "cleanup"
    ] in ("termination_confirmed", "resources_removed"):
        raise ValueError("unknown builder lost its resource ownership")
    for key in ("disk_failure", "memory_failure"):
        state = unknown[key]["observed"]
        if state["kind"] != "failed" or state["stage"] != "admission":
            raise ValueError(
                "unknown builder did not retain both reservation dimensions"
            )
    invalid = evidence["unreadable_budget"]
    if "reservations are unavailable" not in invalid["failed"]["observed"]["reason"]:
        raise ValueError("unreadable ownership did not fail closed")
    if invalid["creation"]["operation"]["id"] != invalid["repeated"]["operation"]["id"]:
        raise ValueError("unavailable capacity changed replay identity")
    if current.get("product_collected_unknown_operation") is not False:
        raise ValueError(
            "fixture teardown was confused with product cleanup of unknown work"
        )
    copied = json.loads((args.copy_dir / "report.json").read_bytes())
    if (
        copied.get("result") != "diagnostic_pass"
        or copied.get("state_root") is not None
        or copied.get("error")
        or copied.get("cleanup_error")
        or len(copied.get("checks", [])) != 11
        or copied.get("cell_sha256") != current["cell_sha256"]
        or copied.get("probe_sha256") != current["probe_sha256"]
        or copied.get("driver_sha256") != digest(args.copy_dir / "driver.py")
        or copied.get("copy_driver_sha256") != digest(args.copy_dir / "copy_program.py")
    ):
        raise ValueError("stopped-copy regression provenance or cleanup disagrees")
    result = {
        "result": "pass",
        "qualification": qualification,
        "baseline_sha256": digest(args.baseline_dir / "report.json"),
        "baseline_ended_processes": len(baseline["observed_processes"]),
        "resource_admission_checks": len(current["checks"]),
        "stopped_copy": {
            "checks": len(copied["checks"]),
            "report_sha256": digest(args.copy_dir / "report.json"),
            "full_process_ledger_available": False,
        },
        "acceptance_checks": qualification["checks"] + len(copied["checks"]),
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(
        "PASS: baseline overlap, shared resource ownership, stable queued attempts, and recorded cleanup"
    )


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(f"admission audit: {error}", file=sys.stderr)
        sys.exit(1)
