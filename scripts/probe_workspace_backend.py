#!/usr/bin/env python3
"""Probe shared-workspace prerequisites inside the pinned real-KVM guest."""

import base64
import json
import shutil

from acceptance_arguments import HELLO, suite_parser
from acceptance_suite import suite
from guest_images import digest
from guest_vm import Guest, finish, launch


def main():
    parser = suite_parser(__doc__, "diagnostic-unjailed", prepared=HELLO)
    args = parser.parse_args()
    with suite(
        args,
        "capsid-ws-kernel-",
        scope="guest kernel prerequisites only; no shared filesystem qualification",
        diagnostic_unjailed=args.diagnostic_unjailed,
        prepared_sha256=digest(args.prepared),
        cleanup=[],
    ) as report:
        report.defer(lambda: print(json.dumps(report, indent=2)))
        guests = []

        @report.defer
        def close_guests():
            for guest in guests:
                try:
                    forced = guest.process is not None and guest.process.poll() is None
                    guest.close()
                    shutil.copyfile(
                        guest.log_path, report.directory / guest.log_path.name
                    )
                    report["cleanup"].append(
                        {"identity": guest.identity, "forced": forced, "stopped": True}
                    )
                    if forced:
                        report.fail()
                except Exception as error:
                    report.fail()
                    report["cleanup"].append({"stopped": False, "error": str(error)})

        guest = Guest(report.root, args.prepared, args.diagnostic_unjailed, guests)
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


if __name__ == "__main__":
    main()
