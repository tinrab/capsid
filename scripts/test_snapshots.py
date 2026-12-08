#!/usr/bin/env python3
"""Start instances from boot snapshots in real Firecracker guests.

The first boot of a guest shape captures the booted guest before its program
launches; later instances with the same image, resources, network, and disk
source restore that snapshot instead of booting. This suite checks which
attempts captured or restored, that restored guests get their own clock,
randomness, and machine identity, and that a damaged snapshot falls back to a
boot.
"""

import json
import shutil
import sys
import time
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_process import terminal
from acceptance_report import Report
from cli_session import CliSession
from committed_image import commit
from host_prerequisites import block, prerequisites

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

PROBE = (
    "import json, os, time;"
    "machine = '/etc/machine-id';"
    "print(json.dumps({'random': os.urandom(8).hex(), 'time': time.time(),"
    " 'mark': os.environ.get('MARK', ''),"
    " 'state': open('/root/state').read().strip() if os.path.exists('/root/state') else '',"
    " 'machine': open(machine).read().strip() if os.path.exists(machine) else ''}))"
)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        return block(reason)
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="csn", default_dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    report = Report(output, capsid=session.capsid, image=args.image, runs={})

    def check(name, condition=True):
        assert condition, name
        report.checked(name)

    def run(name, *options, memory=256, source=None):
        started = time.monotonic()
        result = session.command(
            "run",
            "--name",
            name,
            "--memory-mib",
            memory,
            "--writable-mib",
            256,
            "--egress",
            "none",
            *options,
            *(source or [args.image, "--pull", "never"]),
            "--",
            "python3",
            "-c",
            PROBE,
            timeout=180,
        )
        seconds = time.monotonic() - started
        host_time = time.time()
        instance = session.inspect(name)
        attempt = instance["attempt"]
        timeline = json.loads(
            (root / "attempts" / attempt / "startup.json").read_text()
        )
        probe = json.loads(result.strip().splitlines()[-1])
        seen = {
            "seconds": round(seconds, 3),
            "snapshot": timeline.get("snapshot", {}),
            "random": probe["random"],
            "clock_skew": abs(host_time - probe["time"]),
            "mark": probe["mark"],
            "machine": probe["machine"],
            "state": probe["state"],
            "timeline": timeline,
        }
        report["runs"][name] = seen
        return seen

    def kind(seen):
        return seen["snapshot"].get("kind")

    try:
        session.start()
        session.command("pull", args.image, timeout=900)
        session.wait(lambda: terminal(root, ["preparations"]), timeout=60)

        first = run("first")
        check("the first boot of a guest shape captures it", kind(first) == "captured")
        second = run("second", "--env", "MARK=second")
        third = run("third")
        check(
            "later instances of that shape restore the snapshot",
            kind(second) == "restored" and kind(third) == "restored",
        )
        check(
            "a restored instance runs its own command and environment",
            second["mark"] == "second",
        )
        check(
            "restored guests do not share their random state",
            len({first["random"], second["random"], third["random"]}) == 3,
        )
        check(
            "a restored guest's clock follows the host",
            second["clock_skew"] < 2 and third["clock_skew"] < 2,
        )

        larger = run("larger", memory=512)
        check(
            "another memory size captures its own snapshot", kind(larger) == "captured"
        )
        snapshots = [path for path in (root / "snapshots").iterdir() if path.is_dir()]
        check("each guest shape keeps one snapshot", len(snapshots) == 2)
        usage = session.json("image", "usage")
        check(
            "image usage reports the boot snapshots",
            usage["snapshots"] == 2 and usage["snapshot_bytes"] > 768 * 1024 * 1024,
        )

        for path in snapshots:
            manifest = json.loads((path / "manifest.json").read_text())
            if manifest["memory_bytes"] == 256 * 1024 * 1024:
                (path / "memory").chmod(0o600)
                with (path / "memory").open("r+b") as memory:
                    memory.truncate(1024)
        damaged = run("damaged")
        check(
            "a damaged snapshot is refused and the instance boots instead",
            kind(damaged) == "restore_failed" and len(damaged["random"]) == 16,
        )

        session.command(
            "run",
            "-d",
            "--name",
            "source",
            "--memory-mib",
            256,
            "--writable-mib",
            256,
            "--egress",
            "none",
            args.image,
            "--pull",
            "never",
            "--",
            "sh",
            "-c",
            "echo prepared > /root/state; sleep 600",
            timeout=180,
        )
        session.wait(
            lambda: session.inspect("source")["observed"]["kind"] == "running", 120
        )
        # The source writes its state as it starts; commit once it has.
        session.wait(
            lambda: (
                session.execute(
                    "exec", "source", "--", "test", "-s", "/root/state", expected=None
                ).returncode
                == 0
            ),
            60,
        )
        commit(session, "source", "prepared")
        session.command("stop", "source", timeout=120)
        cold = run("committed-cold", source=["prepared"])
        warm = run("committed-warm", source=["prepared"])
        check(
            "a committed image's first start captures it and the next restores it",
            kind(cold) == "captured" and kind(warm) == "restored",
        )
        check(
            "sandboxes of a committed image see its files and get their own machine identity",
            cold["state"] == warm["state"] == "prepared"
            and cold["machine"]
            and warm["machine"]
            and cold["machine"] != warm["machine"],
        )
        report["restore_seconds"] = [
            seen["seconds"]
            for seen in report["runs"].values()
            if kind(seen) == "restored"
        ]
        report["boot_seconds"] = [
            seen["seconds"]
            for seen in report["runs"].values()
            if kind(seen) == "captured"
        ]

        for name in report["runs"]:
            session.command("rm", name, timeout=60)
        session.command("rm", "source", timeout=60)
        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        check("no instance outlives its run")
        report.succeed()
    finally:
        session.stop_daemon()
        report.save()
        if report.passed:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
