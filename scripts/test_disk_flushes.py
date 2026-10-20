#!/usr/bin/env python3
"""Observe guest cache negotiation and real Firecracker flushes after upload."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import traceback
from pathlib import Path

import scratch
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/faults/debug/cell")
    parser.add_argument(
        "--prepared", type=Path, default=REPO / "fixtures/hello/prepared.json"
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--expect-unsafe",
        action="store_true",
        help="negative control with an executable predating writeback configuration",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-flush-", default_dir="/var/tmp"))
    session = CliSession(args.cell, root, args.report_dir, args.diagnostic_unjailed)
    checks, clean, launch = [], False, None
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "prepared": json.loads(args.prepared.read_text()),
        "host_kernel": os.uname().release,
        "negative_control": args.expect_unsafe,
    }
    flag = root / "faults/supervisor_vmm_starting"
    flag.parent.mkdir(mode=0o700)
    flag.touch()
    try:
        session.start()
        launch = subprocess.Popen(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "run",
                "-d",
                "--name",
                "flush",
                "--prepared",
                str(args.prepared),
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        marker = flag.with_suffix(".reached")
        session.wait(marker.exists, timeout=30)
        attempt = json.loads(marker.read_bytes())["attempt"]
        vm = (
            root / "attempts" / attempt / "vm"
            if args.diagnostic_unjailed
            else root / "jails/firecracker" / attempt / "root"
        )
        config = vm / "config.json"
        boot = json.loads(config.read_bytes())
        private = next(d for d in boot["drives"] if d["drive_id"] == "private")
        assert private.get("cache_type", "Unsafe") == (
            "Unsafe" if args.expect_unsafe else "Writeback"
        )
        metrics = vm / "acceptance-metrics.jsonl"
        metrics.touch(mode=0o600)
        if not args.diagnostic_unjailed:
            os.chown(metrics, 65534, 65534)
        boot["metrics"] = {
            "metrics_path": str(metrics)
            if args.diagnostic_unjailed
            else "/acceptance-metrics.jsonl"
        }
        config.chmod(0o600)
        config.write_text(json.dumps(boot))
        config.chmod(0o444)
        flag.unlink()
        stdout, stderr = launch.communicate(timeout=60)
        assert launch.returncode == 0, (stdout, stderr)
        mode = session.command(
            "exec", "flush", "--", "cat", "/sys/block/vdc/queue/write_cache"
        ).strip()
        assert mode == ("write through" if args.expect_unsafe else "write back"), mode
        report["guest_cache_mode"] = mode
        checks.append("guest_negotiates_the_configured_block_cache_mode")

        def flush_metrics():
            connection = UnixHTTP(vm / "api.sock")
            try:
                connection.request(
                    "PUT",
                    "/actions",
                    json.dumps({"action_type": "FlushMetrics"}),
                    {"Content-Type": "application/json"},
                )
                response = connection.getresponse()
                assert response.status == 204, response.read()
            finally:
                connection.close()
            assert metrics.stat().st_size < 1024 * 1024
            rows = [json.loads(line) for line in metrics.read_text().splitlines()]
            return sum(row["block_private"]["flush_count"] for row in rows)

        before = flush_metrics()
        source = root / "payload"
        source.write_bytes(bytes(range(256)) * 4096)
        session.command("cp", source, "flush:/tmp/synced", "--json")
        after = flush_metrics()
        assert (after == before) if args.expect_unsafe else (after > before), (
            before,
            after,
        )
        report["private_flushes_before"] = before
        report["private_flushes_after"] = after
        shutil.copyfile(metrics, args.report_dir / "metrics.jsonl")
        checks.append(
            "upload_fsyncs_reach_firecracker_flush_requests"
            if not args.expect_unsafe
            else "unsafe_negative_control_exposes_no_guest_flush_requests"
        )
        output = root / "output"
        session.command("cp", "flush:/tmp/synced", output)
        assert digest(output) == digest(source)
        checks.append("uploaded_data_round_trips_after_the_flush_check")
        session.command("stop", "flush")
        session.command("rm", "flush")
        clean = True
        report["result"] = (
            "diagnostic_pass" if args.diagnostic_unjailed else "jailed_pass"
        )
    finally:
        flag.unlink(missing_ok=True)
        if launch is not None and launch.poll() is None:
            launch.terminate()
            launch.communicate(timeout=10)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["state_root"] = None if clean else str(root)
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm all VMMs stopped before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} real-VM block flush checks")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report any acceptance failure
        traceback.print_exc()
        sys.exit(1)
