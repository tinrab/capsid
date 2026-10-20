#!/usr/bin/env python3
"""Cold-run a pinned Python image and verify real public DNS, HTTP, and TLS."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_network import command
from cli_session import CliSession
from guest_images import digest
from internet_node import configure_node, run_node

REPO = Path(__file__).resolve().parent.parent
REFERENCE = "docker.io/library/python@sha256:2d9aefe2fef018a7eb2c13064c89c71929800fd2e5dccdbf52ea5da5bb8d929a"


def lab(args):
    root = Path(scratch.mkdtemp(prefix="cell-ew-", default_dir="/var/tmp"))
    configure_node(root)
    session = CliSession(
        args.cell, root, args.report_dir, True, args.assets, default_egress=None
    )
    probe = (REPO / "guest/netprobe.py").read_text()
    assert len(probe.encode()) < 4096
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "reference": args.reference,
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "probe_sha256": digest(REPO / "guest/netprobe.py"),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "real_internet_tested": True,
        "host_kernel": os.uname().release,
        "node_uplink": "slirp4netns",
    }
    checks, clean = report["checks"], False
    try:
        session.start()
        started = time.monotonic()
        process = subprocess.run(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "run",
                "-d",
                "--name",
                "net",
                "--request-id",
                str(uuid.uuid4()),
                "--memory-mib",
                "256",
                "--writable-mib",
                "64",
                "--entrypoint",
                "python3",
                args.reference,
                "--",
                "-u",
                "-c",
                "import time; time.sleep(3600)",
            ],
            capture_output=True,
            text=True,
            timeout=420,
            check=False,
            env=session.environment,
        )
        report["cold_run_seconds"] = time.monotonic() - started
        report["run_stderr"] = process.stderr
        assert process.returncode == 0, process.stderr
        instance = session.inspect("net")
        report["instance"] = instance
        assert instance["spec"]["egress"] == "public"
        checks.append(
            "one_default_run_acquires_prepares_and_launches_public_python_image"
        )
        report["first_probe"] = json.loads(
            session.command("exec", "net", "--", "python3", "-c", probe)
        )
        checks.extend(
            (
                "guest_resolves_real_public_dns",
                "guest_fetches_real_public_http",
                "guest_verifies_real_https_certificate_and_hostname",
                "guest_rejects_untrusted_certificate_chain",
            )
        )
        status_path = root / "attempts" / instance["attempt"] / "status.json"
        before = json.loads(status_path.read_bytes())
        lease = status_path.with_name("network.json").read_bytes()
        session.crash_daemon()
        session.start()
        report["recovered_probe"] = json.loads(
            session.command("exec", "net", "--", "python3", "-c", probe)
        )
        after = json.loads(status_path.read_bytes())
        assert (
            before["vmm"] == after["vmm"]
            and before["supervisor"] == after["supervisor"]
        )
        assert status_path.with_name("network.json").read_bytes() == lease
        checks.append("same_vm_and_network_resume_real_internet_after_daemon_restart")
        session.command(
            "exec",
            "net",
            "--",
            "python3",
            "-c",
            "open('/tmp/restart-marker','w').write('retained')",
        )
        session.command("stop", "net")
        session.command("start", "net")
        restarted = session.inspect("net")
        assert (
            restarted["id"] == instance["id"]
            and restarted["attempt"] != instance["attempt"]
        )
        assert restarted["spec"] == instance["spec"]
        assert (
            session.command(
                "exec",
                "net",
                "--",
                "python3",
                "-c",
                "print(open('/tmp/restart-marker').read())",
            )
            == "retained\n"
        )
        report["restarted_probe"] = json.loads(
            session.command("exec", "net", "--", "python3", "-c", probe)
        )
        report["restarted_instance"] = restarted
        checks.append(
            "explicit_start_reuses_private_data_and_recreates_working_public_dns_http_and_https"
        )
        isolated = "import json,socket\ns=socket.socket();s.settimeout(2)\ntry:\n s.connect(('1.1.1.1',443)); raise AssertionError('isolated guest connected to public internet')\nexcept OSError as e:\n print(json.dumps({'isolated':True,'errno':e.errno}))\n"
        started = time.monotonic()
        report["isolated"] = json.loads(
            session.command(
                "run",
                "--name",
                "isolated",
                "--egress",
                "none",
                "--pull",
                "never",
                "--memory-mib",
                "128",
                "--writable-mib",
                "64",
                "--entrypoint",
                "python3",
                args.reference,
                "--",
                "-c",
                isolated,
            )
        )
        report["warm_isolated_run_seconds"] = time.monotonic() - started
        inspect = session.inspect("isolated")
        config = json.loads(
            (root / "attempts" / inspect["attempt"] / "vm/config.json").read_bytes()
        )
        assert "network-interfaces" not in config and report["isolated"]["isolated"]
        checks.append("same_cached_image_with_none_has_no_nic_or_public_connection")
        session.command("rm", "isolated")
        session.command("stop", "net")
        session.command("rm", "net")
        assert not any(
            v["ifname"].startswith("ce")
            for v in json.loads(command("ip", "-json", "link", "show"))
        )
        tables = json.loads(command("nft", "-json", "list", "tables"))
        assert not any(
            v.get("table", {}).get("name", "").startswith("cell_")
            for v in tables["nftables"]
        )
        session.command("image", "prune", "--all", "--json")
        assert (
            json.loads(session.command("image", "usage", "--json"))["used_bytes"] == 0
        )
        checks.append("stop_removal_and_prune_release_node_network_and_cached_images")
        clean = True
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        finally:
            session.stop_daemon()
            report["result"] = "diagnostic_pass" if clean else "failed"
            report["state_root"] = None if clean else str(root)
            (args.report_dir / "report.json").write_text(
                json.dumps(report, indent=2) + "\n"
            )
            if clean:
                shutil.rmtree(root)
            else:
                print(
                    f"state retained at {root}; confirm VMM termination before removal",
                    file=sys.stderr,
                )
    print(f"PASS: {len(checks)} real-internet microVM checks")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, default=REPO / "target/debug/cell")
    parser.add_argument(
        "--assets", type=Path, default=REPO / "fixtures/builder/builder.json"
    )
    parser.add_argument("--reference", default=REFERENCE)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if "@sha256:" not in args.reference:
        parser.error("select an immutable public Python image")
    args.cell, args.assets, args.report_dir = (
        args.cell.resolve(),
        args.assets.resolve(),
        args.report_dir.resolve(),
    )
    if not args.inside:
        return run_node(
            Path(__file__).resolve(),
            [
                "--cell",
                str(args.cell),
                "--assets",
                str(args.assets),
                "--reference",
                args.reference,
                "--report-dir",
                str(args.report_dir),
            ],
            args.report_dir,
        )
    return lab(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - retain any acceptance failure
        traceback.print_exc()
        sys.exit(1)
