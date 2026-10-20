#!/usr/bin/env python3
"""Check offline fixture builds, interrupted publication, and content validation.

Run inside nix develop after build_compat_fixtures.py --fetch. No KVM is needed.
The temporary output can be on a different filesystem from the source cache.
"""

import argparse
import json
import os
import subprocess
import sys
import traceback
from pathlib import Path

import scratch as test_scratch
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    checks = []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "builder_sha256": digest(REPO / "scripts/build_compat_fixtures.py"),
        "lock_sha256": digest(REPO / "compatibility.json"),
    }
    environment = dict(
        os.environ,
        HTTP_PROXY="http://127.0.0.1:1",
        HTTPS_PROXY="http://127.0.0.1:1",
        ALL_PROXY="http://127.0.0.1:1",
    )
    try:
        with test_scratch.TemporaryDirectory(prefix="cell-compat-recovery-") as scratch:
            output = Path(scratch) / "fixtures"
            report["cross_device_output"] = (
                os.stat(scratch).st_dev
                != os.stat(REPO / "fixtures/oci/compat-sources").st_dev
            )

            def build(expected=0):
                result = subprocess.run(
                    [
                        sys.executable,
                        str(REPO / "scripts/build_compat_fixtures.py"),
                        "--output",
                        str(output),
                        "--reader",
                        str(Path(scratch) / "no-network-reader"),
                    ],
                    capture_output=True,
                    text=True,
                    env=environment,
                    timeout=60,
                )
                assert result.returncode == expected, result.stderr
                return result

            first = build().stdout
            checks.append("offline_without_acquisition_reader")
            if report["cross_device_output"]:
                checks.append("verified_opaque_blob_copy_across_filesystems")
            assert build().stdout == first
            checks.append("identical_repeated_builds")
            receipt = output / "debian-glibc.json"
            original = receipt.read_bytes()
            receipt.unlink()
            assert build().stdout == first and receipt.read_bytes() == original
            checks.append("missing_receipt_recovered_after_layout_publication")
            stale = json.loads(original)
            stale["probe"]["sha256"] = "0" * 64
            receipt.write_text(json.dumps(stale))
            rejected = build(1)
            assert "fixture inputs changed" in rejected.stderr
            assert json.loads(receipt.read_bytes()) == stale
            checks.append("changed_probe_receipt_rejected_without_overwrite")
            receipt.write_bytes(original)
            index = output / "distroless-nonroot/index.json"
            original_index = index.read_bytes()
            damaged = json.loads(original_index)
            damaged["manifests"][0]["digest"] = "sha256:" + "0" * 64
            index.write_text(json.dumps(damaged))
            build(1)
            assert json.loads(index.read_bytes()) == damaged
            checks.append("damaged_layout_rejected_without_overwrite")
            index.write_bytes(original_index)
            assert build().stdout == first
            report["fixtures"] = [json.loads(line) for line in first.splitlines()]
        report["result"] = "pass"
    finally:
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    print(f"PASS: {len(checks)} offline fixture and publication checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
