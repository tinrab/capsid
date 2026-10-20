#!/usr/bin/env python3
"""Run packaged microVM create/exec/stop/remove cycles and check owned resources."""

import argparse
import concurrent.futures
import json
import os
import shutil
import stat
import sys
import time
import traceback
from pathlib import Path

import scratch
from acceptance_process import children, process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--cycles", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.cycles <= 10000 or not 1 <= args.concurrency <= 16:
        parser.error("cycles must be 1..10000 and concurrency 1..16")
    if not os.access("/dev/kvm", os.R_OK | os.W_OK):
        parser.error("the current identity cannot open /dev/kvm")
    args.report_dir = args.report_dir.absolute()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-end-", default_dir="/var/tmp"))
    node, state = root / "node", root / "state"
    state.mkdir(mode=0o700)
    manifest = unpack(args.archive.resolve(), node)
    os.environ["PATH"] = str(node / "bin") + os.pathsep + os.environ["PATH"]
    os.environ["CELL_CONFIG_DIR"] = str(root / "client-config")
    assets = node / "share/cell/guests/builder.json"
    session = CliSession(node / "bin/cell", state, args.report_dir, True, assets)
    observer = NodeObserver(session)
    report = {
        "schema_version": 1,
        "result": "failed",
        "requested_cycles": args.cycles,
        "concurrency": args.concurrency,
        "completed_cycles": 0,
        "cycles": [],
        "samples": [],
        "checks": [],
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "session_driver_sha256": digest(REPO / "scripts/cli_session.py"),
        "host_kernel": os.uname().release,
        "host_cpu_count": os.cpu_count(),
        "release": manifest,
        "guest_assets": json.loads(assets.read_bytes()),
        "actual_separate_machine": False,
        "diagnostic_unjailed": True,
        "state_root": str(root),
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    identities = {}
    clean = False
    started = time.monotonic()

    def cycle(number):
        begin = time.monotonic()
        name = f"cycle-{number}"
        session.command(
            "run",
            "-d",
            "--name",
            name,
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "endurance",
            "--",
            "sleep",
            60,
        )

        def ready():
            value = session.inspect(name)
            if value["observed"]["kind"] in ("failed", "unknown", "stopped"):
                raise AssertionError(value)
            return value if value["observed"]["kind"] == "running" else None

        instance = session.wait(ready, timeout=30)
        attempt = state / "attempts" / instance["attempt"]
        snapshot = json.loads((attempt / "status.json").read_bytes())
        assert snapshot["vmm"]["kind"] == "running", snapshot
        owned = [snapshot["supervisor"], snapshot["vmm"]["process"]]
        assert all(process(record) for record in owned)
        expected = f"cycle-{number}\n"
        assert (
            session.command("exec", name, "--", "/bin/echo", f"cycle-{number}")
            == expected
        )
        session.command("stop", name)
        session.wait(lambda: all(not process(record) for record in owned), timeout=30)
        session.command("rm", name)
        assert (
            not attempt.exists() and not (state / "instances" / instance["id"]).exists()
        )
        return {
            "number": number,
            "instance": instance["id"],
            "attempt": instance["attempt"],
            "processes": owned,
            "seconds": time.monotonic() - begin,
        }

    def sample(completed):
        session.wait(lambda: children(session.daemon.pid) == [], timeout=30)
        assert json.loads(session.command("ps", "--json")) == []
        for directory in (
            "instances",
            "attempts",
            "jails/firecracker",
            "disk-leases/owners",
            "publishers",
        ):
            assert not list((state / directory).glob("*")), directory
        assert all(not process(record) for record in identities.values())
        usage = json.loads(session.command("image", "usage", "--json"))
        assert usage["reserved_bytes"] == 0 and usage["leases"] == 0, usage
        tombstones = list((state / "disk-leases").glob("*.json"))
        for path in tombstones:
            assert json.loads(path.read_bytes())["state"]["kind"] == "removed", path
        assert len(tombstones) == completed, (len(tombstones), completed)
        locks = list((state / "disk-leases").glob("*.lock"))
        assert len(locks) == completed
        sockets = sorted(
            str(path.relative_to(state))
            for path in state.rglob("*")
            if stat.S_ISSOCK(path.lstat().st_mode)
        )
        status = dict(
            line.split(":", 1)
            for line in Path(f"/proc/{session.daemon.pid}/status")
            .read_text()
            .splitlines()
        )
        value = {
            "completed_cycles": completed,
            "seconds": time.monotonic() - started,
            "controller_fds": len(
                list(Path(f"/proc/{session.daemon.pid}/fd").iterdir())
            ),
            "controller_threads": int(status["Threads"]),
            "controller_rss_kib": int(status["VmRSS"].split()[0]),
            "socket_paths": sockets,
            "image_usage": usage,
            "removed_disk_tombstones": len(tombstones),
            "stable_disk_lock_files": len(locks),
            "database_bytes": {
                path.name: path.stat().st_size for path in state.glob("*.db*")
            },
        }
        if report["samples"]:
            baseline = report["samples"][0]
            assert sockets == baseline["socket_paths"], value
            assert value["controller_fds"] <= baseline["controller_fds"] + 2, value
            assert usage["used_bytes"] == baseline["image_usage"]["used_bytes"], value
        report["samples"].append(value)

    def save():
        (args.report_dir / "progress.json").write_text(
            json.dumps(
                {
                    "completed_cycles": report["completed_cycles"],
                    "requested_cycles": args.cycles,
                    "elapsed_seconds": time.monotonic() - started,
                    "last_sample": report["samples"][-1] if report["samples"] else None,
                },
                indent=2,
            )
            + "\n"
        )

    try:
        session.start()
        session.command("image", "import", args.layout.resolve(), "--name", "endurance")
        report["image"] = json.loads(session.command("image", "inspect", "endurance"))
        report["layout_files"] = {
            str(path.relative_to(args.layout)): digest(path)
            for path in sorted(args.layout.rglob("*"))
            if path.is_file()
        }
        session.wait(
            lambda: all(
                not (path / "vm").exists() and not (path / "input").exists()
                for path in (state / "preparations").iterdir()
            ),
            timeout=30,
        )
        sample(0)
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=args.concurrency
        ) as pool:
            for offset in range(0, args.cycles, args.concurrency):
                batch = list(
                    pool.map(
                        cycle,
                        range(offset, min(offset + args.concurrency, args.cycles)),
                    )
                )
                report["cycles"].extend(batch)
                for item in batch:
                    for record in item["processes"]:
                        identities[record["pid"], record["start_ticks"]] = record
                report["completed_cycles"] += len(batch)
                sample(report["completed_cycles"])
                save()
                if (
                    offset == 0
                    or report["completed_cycles"] % 40 == 0
                    or report["completed_cycles"] == args.cycles
                ):
                    print(
                        f"PASS: {report['completed_cycles']}/{args.cycles} create/exec/stop/remove cycles",
                        flush=True,
                    )
        assert len({item["attempt"] for item in report["cycles"]}) == args.cycles
        assert len({item["instance"] for item in report["cycles"]}) == args.cycles
        assert len(identities) == 2 * args.cycles
        report["checks"] = [
            "each_cycle_created_a_distinct_instance_and_attempt",
            "each_cycle_executed_in_a_live_microvm",
            "each_stop_confirmed_supervisor_and_vmm_termination_before_removal",
            "every_batch_removed_private_disks_attempts_owners_and_descendant_processes",
            "socket_paths_and_controller_descriptors_remained_bounded",
            "immutable_cache_usage_remained_constant_without_reservations_or_leases",
            "disk_metadata_contains_only_exactly_one_removed_tombstone_and_lock_per_instance",
        ]
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        assert (
            usage["used_bytes"] == 0
            and usage["reserved_bytes"] == 0
            and usage["leases"] == 0
        ), usage
        report["checks"].append("final_prune_reclaimed_all_unused_image_content")
        clean = True
    except Exception:  # noqa: BLE001 - retain failed qualification state
        report["error"] = traceback.format_exc()
    finally:
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
            session.stop_daemon()
            observed = observer.stop()
            for record in observed:
                identities[record["pid"], record["start_ticks"]] = record
            assert all(not process(record) for record in identities.values())
        except Exception:  # noqa: BLE001 - cleanup failure must fail qualification
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        report.update(
            result="diagnostic_pass" if clean else "failed",
            observed_processes=list(identities.values()),
            seconds=time.monotonic() - started,
        )
        if clean:
            shutil.rmtree(root)
            report["state_root"] = None
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    if not clean:
        print(report.get("error", report.get("cleanup_error")), file=sys.stderr)
        print(f"state retained at {root}", file=sys.stderr)
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
