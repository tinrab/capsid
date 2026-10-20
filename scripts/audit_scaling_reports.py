#!/usr/bin/env python3
"""Check report provenance, completed checks, cleanup, and actual recorded process death."""

import argparse
import hashlib
import json
import sys
from pathlib import Path

from acceptance_process import process


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def audit(manifest):
    if (
        not isinstance(manifest, dict)
        or set(manifest) != {"schema_version", "reports"}
        or type(manifest["schema_version"]) is not int
        or manifest["schema_version"] != 1
    ):
        raise ValueError("unsupported audit manifest")
    if not isinstance(manifest["reports"], list) or not manifest["reports"]:
        raise ValueError("audit needs at least one report")
    reports, identities, directories, contents, results = [], {}, set(), set(), set()
    hashes = {}

    def checked_hash(path):
        path = Path(path).resolve(strict=True)
        if path not in hashes:
            hashes[path] = digest(path)
        return hashes[path]

    for item in manifest["reports"]:
        required = {"directory", "driver", "binary", "checks"}
        if (
            not isinstance(item, dict)
            or not required <= set(item)
            or set(item) - required - {"auxiliary_drivers", "process_field"}
        ):
            raise ValueError("invalid report manifest entry")
        process_field = item.get("process_field", "observed_processes")
        if process_field not in ("observed_processes", "processes"):
            raise ValueError("invalid process evidence field")
        auxiliary = item.get("auxiliary_drivers", {})
        if not isinstance(auxiliary, dict):
            raise ValueError("invalid auxiliary driver manifest")
        directory = Path(item["directory"]).resolve(strict=True)
        report_path = directory / "report.json"
        report_digest = checked_hash(report_path)
        if directory in directories or report_digest in contents:
            raise ValueError(f"duplicate report: {directory}")
        directories.add(directory)
        contents.add(report_digest)
        report = json.loads(report_path.read_bytes())
        if not isinstance(report, dict) or report.get("result") not in {
            "pass",
            "diagnostic_pass",
        }:
            raise ValueError(f"report did not pass: {directory}")
        if (
            "state_root" not in report
            or report["state_root"] is not None
            or report.get("error")
            or report.get("cleanup_error")
            or report.get("transport_cleanup_error")
        ):
            raise ValueError(f"report retains state or a cleanup error: {directory}")
        expected = item["checks"]
        checks = report.get("checks")
        if (
            type(expected) is not int
            or expected < 1
            or not isinstance(checks, list)
            or len(checks) != expected
        ):
            raise ValueError(f"unexpected completed check count: {directory}")
        if not all(isinstance(check, str) and check for check in checks) or len(
            set(checks)
        ) != len(checks):
            raise ValueError(f"invalid or duplicated checks: {directory}")
        if report.get("cell_sha256") != checked_hash(item["binary"]):
            raise ValueError(f"executable hash mismatch: {directory}")
        if report.get("driver_sha256") != checked_hash(item["driver"]):
            raise ValueError(f"driver hash mismatch: {directory}")
        for field, path in auxiliary.items():
            if (
                not isinstance(field, str)
                or not field.endswith("_sha256")
                or report.get(field) != checked_hash(path)
            ):
                raise ValueError(
                    f"auxiliary driver hash mismatch: {directory}: {field}"
                )
        recorded = report.get(process_field)
        if not isinstance(recorded, list):
            raise ValueError(f"missing process evidence: {directory}")
        for record in recorded:
            if (
                not isinstance(record, dict)
                or type(record.get("pid")) is not int
                or type(record.get("start_ticks")) is not int
                or record["pid"] < 1
                or record["start_ticks"] < 1
            ):
                raise ValueError(f"invalid process identity: {directory}")
            key = record["pid"], record["start_ticks"]
            identities[key] = record
        results.add(report["result"])
        reports.append(
            {
                "directory": str(directory),
                "checks": expected,
                "binary_sha256": report["cell_sha256"],
                "driver_sha256": report["driver_sha256"],
                "report_sha256": report_digest,
                "result": report["result"],
            }
        )
    live = [record for record in identities.values() if process(record)]
    if live:
        raise ValueError(f"recorded processes are still live: {live}")
    return {
        "result": "diagnostic_pass" if "diagnostic_pass" in results else "pass",
        "checks": sum(report["checks"] for report in reports),
        "reports": reports,
        "unique_ended_processes": len(identities),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = audit(json.loads(args.manifest.read_bytes()))
    except (OSError, ValueError, TypeError, KeyError) as error:
        result = {"result": "failed", "error": str(error)}
    args.output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    if result["result"] == "failed":
        print(f"FAIL: {result['error']}", file=sys.stderr)
        return 1
    print(
        f"PASS: {len(result['reports'])} reports, {result['checks']} completed checks, {result['unique_ended_processes']} ended process identities"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
