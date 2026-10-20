#!/usr/bin/env python3
"""Build independent trusted guest bundles and compare every published byte."""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from guest_images import digest, make_disk

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--fresh-rust-targets", action="store_true")
    args = parser.parse_args()
    args.report_dir = args.report_dir.resolve()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    checks, products = [], {}
    report = {
        "result": "failed",
        "checks": checks,
        "products": products,
        "driver_sha256": digest(Path(__file__)),
        "fresh_rust_targets": args.fresh_rust_targets,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    try:
        disks = []
        for index in range(2):
            tree = args.report_dir / f"tree-{index}"
            (tree / "bin").mkdir(parents=True, mode=0o755)
            (tree / "bin").chmod(0o755)
            content = tree / "bin/message"
            content.write_bytes(b"reproducible-contents\n")
            content.chmod(0o751)
            os.utime(content, (100 + index, 200 + index))
            (tree / "message").symlink_to("bin/message")
            os.link(content, tree / "hardlink")
            disk = args.report_dir / f"disk-{index}.ext4"
            make_disk(disk, tree)
            assert disk.stat().st_blocks * 512 >= disk.stat().st_size
            disks.append(digest(disk))
            if index == 0:
                time.sleep(2)
        assert disks[0] == disks[1], disks
        products["minimal_disk_sha256"] = disks[0]
        checked(
            "identical_contents_modes_and_links_ignore_staging_paths_host_timestamps_and_wall_clock"
        )

        for kind, script, manifest_name in [
            ("fixture", "build_fixture.py", "prepared.json"),
            ("builder", "build_builder.py", "builder.json"),
        ]:
            manifests = []
            for index in range(2):
                output = args.report_dir / f"{kind}-{index}"
                assert not output.exists()
                environment = dict(
                    os.environ,
                    TZ="UTC" if index == 0 else "Pacific/Honolulu",
                    SOURCE_DATE_EPOCH=str(10 + index),
                    E2FSPROGS_FAKE_TIME=str(100 + index),
                    CARGO_INCREMENTAL="0",
                    CARGO_BUILD_JOBS="2",
                )
                if args.fresh_rust_targets:
                    target = args.report_dir / f"target-{kind}-{index}"
                    assert not target.exists()
                    environment["CARGO_TARGET_DIR"] = str(target)
                started = time.monotonic()
                with (args.report_dir / f"{kind}-{index}.log").open("wb") as log:
                    subprocess.run(
                        [
                            sys.executable,
                            str(REPO / "scripts" / script),
                            "--output",
                            str(output),
                        ],
                        cwd=REPO,
                        env=environment,
                        umask=0o022 if index == 0 else 0o077,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        check=True,
                        timeout=900,
                    )
                manifest = output / manifest_name
                data = json.loads(manifest.read_bytes())
                artifacts = (
                    data["artifacts"]
                    if kind == "builder"
                    else {
                        key: data[key] for key in ("kernel", "runtime", "application")
                    }
                )
                for artifact in artifacts.values():
                    path = output / artifact["path"]
                    assert path.stat().st_size == artifact["size_bytes"]
                    assert digest(path) == artifact["sha256"]
                manifests.append(manifest.read_bytes())
                products[f"{kind}-{index}"] = {
                    "manifest_sha256": digest(manifest),
                    "artifacts": artifacts,
                    "build_seconds": time.monotonic() - started,
                }
            assert manifests[0] == manifests[1], (
                f"{kind} manifests differ; compare their inputs and artifact hashes"
            )
            checked(
                f"{kind}_bundle_is_identical_across_independent_outputs_umasks_timezones_and_timestamp_environment"
            )
        report["result"] = "pass"
    finally:
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    print(f"PASS: {len(checks)} trusted guest reproducibility checks")
    return 0


if __name__ == "__main__":
    sys.exit(main())
