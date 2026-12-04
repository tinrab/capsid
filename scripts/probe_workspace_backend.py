#!/usr/bin/env python3
"""Probe shared-workspace prerequisites inside the pinned real-KVM guest."""

import base64
import json
import shutil
from pathlib import Path

import scratch
from acceptance_arguments import HELLO, suite_parser
from acceptance_report import Report
from guest_images import digest
from guest_vm import Guest, finish, launch
from host_prerequisites import block, prerequisites


def main():
    parser = suite_parser(__doc__, "diagnostic-unjailed", prepared=HELLO)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    args.report_dir.mkdir(parents=True, exist_ok=False)
    report = Report(
        args.report_dir,
        scope="guest kernel prerequisites only; no shared filesystem qualification",
        diagnostic_unjailed=args.diagnostic_unjailed,
        prepared_sha256=digest(args.prepared),
        cleanup=[],
    )
    guests = []
    work = Path(scratch.mkdtemp(prefix="capsid-ws-kernel-", default_dir="/var/tmp"))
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
        report.succeed()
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
                    report.fail()
            except Exception as error:
                report.fail()
                report["cleanup"].append({"stopped": False, "error": str(error)})
        report.save()
        if all(guest.confirmed_stopped for guest in guests):
            shutil.rmtree(work)
    print(json.dumps(report, indent=2))
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
