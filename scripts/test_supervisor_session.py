#!/usr/bin/env python3
"""Keep a stopped application VMM and its supervisor alive across daemon loss."""

import argparse
import json
import os
import shutil
import signal
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    root = Path(scratch.mkdtemp(prefix="cell-ss-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, args.diagnostic_unjailed)
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared_sha256": digest(args.prepared),
        "host_kernel": os.uname().release,
    }
    checks = report["checks"]
    frozen, clean = None, False
    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "session",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        instance = session.inspect("session")
        status_path = root / "attempts" / instance["attempt"] / "status.json"
        before = json.loads(status_path.read_bytes())
        report["before"] = before
        frozen = before["vmm"]["process"]
        assert process(frozen) and process(before["supervisor"])
        if args.diagnostic_unjailed:
            assert os.getsid(before["supervisor"]["pid"]) == before["supervisor"]["pid"]
            assert os.getsid(frozen["pid"]) == before["supervisor"]["pid"]
            assert os.getsid(frozen["pid"]) != os.getsid(session.daemon.pid)
        checks.append("supervisor_and_vmm_have_independent_session")
        os.kill(frozen["pid"], signal.SIGSTOP)
        session.wait(
            lambda: (
                Path(f"/proc/{frozen['pid']}/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[0]
                in ("T", "t")
            )
        )
        session.crash_daemon()
        session.start()
        assert process(frozen) and process(before["supervisor"])
        assert Path(f"/proc/{frozen['pid']}/stat").read_text().rsplit(")", 1)[
            1
        ].split()[0] in ("T", "t")
        checks.append("daemon_death_does_not_hang_up_supervisor_or_resume_stopped_vmm")
        os.kill(frozen["pid"], signal.SIGCONT)
        recovered = session.inspect("session")
        after = json.loads(status_path.read_bytes())
        assert (
            recovered["attempt"] == instance["attempt"]
            and after["vmm"] == before["vmm"]
            and after["supervisor"] == before["supervisor"]
        )
        assert (
            session.command("exec", "session", "--", "/bin/echo", "session-survived")
            == "session-survived\n"
        )
        checks.append("same_application_attempt_resumes_and_execs_after_daemon_restart")
        session.command("stop", "session")
        session.command("rm", "session")
        assert not process(frozen)
        session.wait(lambda: not process(before["supervisor"]))
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert (
            usage["used_bytes"] == 0
            and usage["reserved_bytes"] == 0
            and usage["leases"] == 0
        ), usage
        checks.append("normal_stop_removal_and_collection_release_all_owned_resources")
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        if not clean and frozen is not None and process(frozen):
            os.kill(frozen["pid"], signal.SIGCONT)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["state_root"] = str(root) if not clean else None
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm VM termination before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} stopped-VM supervisor session checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):
        traceback.print_exc()
        sys.exit(1)
