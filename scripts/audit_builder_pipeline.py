#!/usr/bin/env python3
"""Audit both whole-preparation deadline reports and their process evidence."""

import argparse
import json
import os
import sys
from pathlib import Path

from audit_scaling_reports import audit, digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    qualification = audit(manifest)
    deadlines = {}
    for item in manifest["reports"]:
        directory = Path(item["directory"])
        report = json.loads((directory / "report.json").read_bytes())
        stage = report.get("checkpoint")
        if stage not in ("builder_publication", "builder_ready"):
            continue
        if stage in deadlines:
            raise ValueError("duplicate pipeline checkpoint qualification")
        evidence = report["evidence"]
        original, failed, fresh = (
            evidence[key] for key in ("original", "failed", "fresh")
        )
        before, after = evidence["snapshot_before"], evidence["snapshot_after"]
        guard, terminal = evidence["guard_before"], evidence["terminal_guard"]
        if (
            guard["schema_version"] != 1
            or guard["id"] != original["id"]
            or guard["attempt"] != original["attempt"]
            or guard["worker"] != before["supervisor"]
            or guard["owner"] == guard["worker"]
            or guard["host_boot_id"] != report["host_boot_id"]
            or guard["outcome"] is not None
            or {key: value for key, value in terminal.items() if key != "outcome"}
            != {key: value for key, value in guard.items() if key != "outcome"}
            or terminal["outcome"]["kind"] != "failed"
            or terminal["outcome"]["failure"]["category"] != "deadline_exceeded"
        ):
            raise ValueError("pipeline lifetime receipt identities or outcome disagree")
        if (
            report["host_boot_id"]
            != Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        ):
            raise ValueError(
                "boot-relative deadline audit requires its original host boot"
            )
        origin = guard["owner"]["start_ticks"] * 1000 / os.sysconf("SC_CLK_TCK")
        budget = guard["deadline_uptime_ms"] - origin
        if (
            not 299_000 <= budget <= 301_000
            or not 295 <= evidence["elapsed_seconds"] <= 340
        ):
            raise ValueError(
                "report did not exercise the full production 300-second budget"
            )
        expected = "ready" if stage == "builder_ready" else "preparing"
        if (
            before != after
            or before["state"]["kind"] != expected
            or before["vmm"]["kind"] != "exited"
        ):
            raise ValueError(
                "worker snapshot changed or did not reach the selected host checkpoint"
            )
        if (
            failed["id"] != original["id"]
            or failed["attempt"] != original["attempt"]
            or failed["state"]["kind"] != "failed"
            or failed["state"]["category"] != "deadline_exceeded"
            or failed["cleanup"] != "resources_removed"
            or fresh["id"] == original["id"]
            or fresh["attempt"] == original["attempt"]
            or fresh["state"]["kind"] != "ready"
            or fresh["state"]["cache_hit"] != (stage == "builder_ready")
        ):
            raise ValueError(
                "deadline outcome, cleanup, or fresh-request conversion evidence disagrees"
            )
        recorded = {
            (record["pid"], record["start_ticks"])
            for record in report["observed_processes"]
        }
        for record in (guard["owner"], guard["worker"], evidence["descendant"]):
            if (record["pid"], record["start_ticks"]) not in recorded:
                raise ValueError(
                    "pipeline authority, worker, or escaped descendant absent from ledger"
                )
        config = json.loads((directory / "firecracker.json").read_bytes())
        if (
            config["machine-config"]["mem_size_mib"] != 256
            or config["machine-config"]["vcpu_count"] != 1
        ):
            raise ValueError(
                "real builder configuration differs from the admitted profile"
            )
        deadlines[stage] = {
            "directory": str(directory),
            "elapsed_seconds": evidence["elapsed_seconds"],
            "budget_from_process_start_ms": budget,
            "firecracker_config_sha256": digest(directory / "firecracker.json"),
            "guard": guard["owner"],
            "worker": guard["worker"],
            "escaped_descendant": evidence["descendant"],
        }
    if set(deadlines) != {"builder_publication", "builder_ready"}:
        raise ValueError(
            "qualification needs both pre-publication and post-ready pipeline deadlines"
        )
    result = {"result": "pass", "qualification": qualification, "deadlines": deadlines}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(
        "PASS: both full pipeline deadlines, guard ownership, typed outcomes, and recorded process cleanup"
    )


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"pipeline audit: {error}", file=sys.stderr)
        sys.exit(1)
