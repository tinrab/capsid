#!/usr/bin/env python3
"""Run the alpha drivers against one archive, including persistent-volume acceptance."""

import argparse
import concurrent.futures
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

from release_bundle import digest, state_versions, unpack
from test_alpha import ALPINE

REPO = Path(__file__).resolve().parent.parent


def prepared_fixture(package, destination):
    """Use the packaged kernel and agent with the existing trusted test app."""
    source = REPO / "fixtures/hello/prepared.json"
    prepared = json.loads(source.read_bytes())
    assets = package / "share/cell/guests/builder.json"
    bundle = json.loads(assets.read_bytes())
    destination.mkdir(mode=0o700)
    application = prepared["application"]
    path = source.parent / application["path"]
    if digest(path) != application["sha256"]:
        raise ValueError("trusted application fixture differs from its manifest")
    shutil.copyfile(path, destination / application["path"])
    for name, artifact in (("kernel", "vmlinux"), ("runtime", "runtime.ext4")):
        record = bundle["artifacts"][artifact]
        shutil.copyfile(assets.parent / record["path"], destination / record["path"])
        prepared[name] = record
    for field in (
        "architecture",
        "guest_protocol_version",
        "tcp_forwarding_version",
        "egress_version",
        "volume_mount_version",
        "readiness_version",
        "firecracker_version",
    ):
        prepared[field] = bundle[field]
    path = destination / "prepared.json"
    path.write_text(json.dumps(prepared, indent=2) + "\n")
    return path


def removed(report):
    return (
        report.get("state_removed") is True
        or report.get("scratch_removed") is True
        or ("state_root" in report and report["state_root"] is None)
    ) and not any(
        report.get(key) for key in ("cleanup_error", "cleanup_errors", "retained_state")
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--scratch-root", type=Path, default=Path("/var/tmp"))
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    archive = args.archive.resolve(strict=True)
    older = args.older.resolve(strict=True)
    selected = args.scratch_root.resolve(strict=True)
    if digest(archive) != args.sha256:
        parser.error("archive differs from the selected SHA-256")
    filesystem = subprocess.run(
        ["stat", "-f", "--format=%t", str(selected)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if filesystem not in {"ef53", "58465342", "9123683e"}:
        parser.error("persistent acceptance requires ext4, XFS, or Btrfs")
    if shutil.disk_usage(selected).free < 4 * 1024**3:
        parser.error("candidate acceptance requires 4 GiB of available headroom")
    report = args.report_dir.resolve()
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    work = Path(tempfile.mkdtemp(prefix="cc-", dir=selected))
    summary = {
        "schema_version": 1,
        "result": "failed",
        "status": "candidate_pending_operator_acceptance",
        "archive": str(archive),
        "archive_sha256": args.sha256,
        "size_bytes": archive.stat().st_size,
        "storage_acceptance": {
            "root": str(selected),
            "filesystem_magic": filesystem,
            "device": work.stat().st_dev,
            "deferred": False,
        },
        "scope": "Diagnostic execution on one physical host; persistent local storage; workers share one kernel and routing table.",
        "reports": [],
    }
    clean = False
    try:
        package = work / "package"
        manifest = unpack(archive, package)
        summary.update(
            version=manifest["version"].removeprefix("cell "),
            cell_sha256=manifest["files"]["bin/cell"]["sha256"],
            state_versions=state_versions(manifest["state_versions"]),
        )
        assets = package / "share/cell/guests/builder.json"
        prepared = prepared_fixture(package, work / "fixture")
        shutil.copyfile(prepared, report / "prepared.json")
        base = [sys.executable, "-B"]
        archive_input = ["--archive", str(archive)]
        local_input = [
            "--cell",
            str(package / "bin/cell"),
            "--assets",
            str(assets),
            "--diagnostic-unjailed",
        ]
        commands = {
            "acceptance-ssh": [
                *base,
                "scripts/test_alpha.py",
                *archive_input,
                "--sha256",
                args.sha256,
                "--scratch-root",
                str(selected),
            ],
            "jobs": [*base, "scripts/test_jobs.py", *local_input],
            "volumes": [
                *base,
                "scripts/test_volumes.py",
                *local_input,
                "--prepared",
                str(prepared),
            ],
            "portable": [
                *base,
                "scripts/test_release.py",
                *archive_input,
                "--reference",
                ALPINE,
            ],
            "upgrade": [
                *base,
                "scripts/test_install.py",
                *archive_input,
                "--older",
                str(older),
                "--upgrade-boundary",
                "controller_ready",
            ],
            "compatibility": [*base, "scripts/test_compatibility.py", *local_input],
            "node-networking-current": [
                *base,
                "scripts/test_remote_ingress.py",
                *archive_input,
                "--diagnostic-unjailed",
            ],
            "placement": [
                *base,
                "scripts/test_cluster_placement.py",
                *archive_input,
                "--diagnostic-unjailed",
            ],
        }
        environment = dict(
            os.environ,
            CELL_TEST_SCRATCH_ROOT=str(selected),
            PYTHONDONTWRITEBYTECODE="1",
            PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
            MKE2FS_CONFIG=str(package / "share/cell/mke2fs.conf"),
            SSL_CERT_FILE=str(package / "share/cell/ca-certificates.crt"),
        )

        def run(name):
            command = [*commands[name], "--report-dir", str(report / name)]
            (report / f"{name}-command.json").write_text(
                json.dumps(command, indent=2) + "\n"
            )
            print(f"START {name}", flush=True)
            started = time.monotonic()
            with (report / f"{name}.log").open("w") as stream:
                result = subprocess.run(
                    command,
                    cwd=REPO,
                    env=environment,
                    stdout=stream,
                    stderr=subprocess.STDOUT,
                )
            outcome = {
                "name": name,
                "exit": result.returncode,
                "seconds": time.monotonic() - started,
            }
            print(json.dumps(outcome), flush=True)
            return outcome

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            outcomes = list(pool.map(run, commands))
        (report / "outcomes.json").write_text(json.dumps(outcomes, indent=2) + "\n")
        for outcome in outcomes:
            name = outcome["name"]
            path = report / name / "report.json"
            item = json.loads(path.read_bytes())
            if (
                outcome["exit"]
                or item["result"] not in {"pass", "diagnostic_pass"}
                or item.get("deferred_checks")
                or not removed(item)
                or item["cell_sha256"] != summary["cell_sha256"]
            ):
                raise RuntimeError(
                    f"{name} failed or left acceptance incomplete; inspect {path}"
                )
            summary["reports"].append(
                {
                    "name": name,
                    "result": item["result"],
                    "checks": len(item["checks"]),
                    "deferred": [],
                    "report": str(path),
                }
            )
        summary["checks"] = sum(item["checks"] for item in summary["reports"])
        summary["result"] = "diagnostic_pass"
        clean = True
    except Exception:  # noqa: BLE001 - preserve candidate failure evidence and dependencies
        summary["error"] = traceback.format_exc()
        print(summary["error"], file=sys.stderr)
    finally:
        if clean:
            try:
                shutil.rmtree(work)
                summary["work_removed"] = True
            except OSError:
                clean = False
                summary["result"] = "failed"
                summary["cleanup_error"] = traceback.format_exc()
                summary["retained_work"] = str(work)
        else:
            summary["retained_work"] = str(work)
        (report / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return 0 if clean else 1


if __name__ == "__main__":
    raise SystemExit(main())
