#!/usr/bin/env python3
"""Probe shared-workspace prerequisites inside the pinned real-KVM guest."""

import argparse
import base64
import json
import shutil
import sys
from pathlib import Path

import scratch
from guest_images import digest
from smoke import prerequisites
from test_guest import Guest, finish, launch

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False)
    report = {
        "result": "failed",
        "scope": "guest kernel prerequisites only; no shared filesystem qualification",
        "diagnostic_unjailed": args.diagnostic_unjailed,
        "prepared_sha256": digest(args.prepared),
        "driver_sha256": digest(Path(__file__)),
        "cleanup": [],
    }
    guests = []
    work = Path(
        scratch.mkdtemp(prefix="capsid-workspace-kernel-", default_dir="/var/tmp")
    )
    try:
        guest = Guest(work, args.prepared, args.diagnostic_unjailed, guests)
        launch(guest, "workspace-kernel")
        result = guest.execute(
            [
                "/bin/sh",
                "-c",
                "cat /proc/filesystems; /bin/busybox uname -r; "
                "/bin/busybox ls -l /dev/fuse; "
                "if test -r /proc/config.gz; then "
                "/bin/busybox zcat /proc/config.gz | "
                "/bin/busybox grep -E 'CONFIG_(FUSE|NFS|NFSD|VSOCKETS|QUOTA|QFMT)'; fi",
            ]
        )
        report["probe"] = {
            "outcome": result["outcome"],
            "stdout": base64.b64decode(result["stdout"]).decode(),
            "stderr": base64.b64decode(result["stderr"]).decode(),
        }
        output = report["probe"]["stdout"]
        report["filesystems"] = {
            name: name in output.split() for name in ("fuse", "fuseblk", "nfs", "nfs4")
        }
        assert report["filesystems"]["fuse"], report["probe"]
        assert report["filesystems"]["nfs4"], report["probe"]
        guest.request({"kind": "stop", "grace_ms": 2000})
        finish(guest, {"kind": "code", "value": 0})
        report["result"] = "pass"
    except BaseException as error:
        report["error"] = str(error)
        raise
    finally:
        for guest in guests:
            try:
                forced = guest.process is not None and guest.process.poll() is None
                guest.close()
                shutil.copyfile(guest.log_path, args.report_dir / guest.log_path.name)
                report["cleanup"].append(
                    {"identity": guest.identity, "forced": forced, "stopped": True}
                )
                if forced:
                    report["result"] = "failed"
            except Exception as error:
                report["result"] = "failed"
                report["cleanup"].append({"stopped": False, "error": str(error)})
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if all(guest.confirmed_stopped for guest in guests):
            shutil.rmtree(work)
    print(json.dumps(report, indent=2))
    return 0 if report["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
