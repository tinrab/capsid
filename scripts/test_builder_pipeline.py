#!/usr/bin/env python3
"""Prove the full 300-second preparation deadline with a frozen host worker.

Run separately at builder_publication and builder_ready. Both use the real
production timeout, KVM, a controller restart, and a descendant in another
session. The controller is stopped when the deadline expires.
"""

import argparse
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from smoke import prerequisites

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument(
        "--archive", type=Path, default=REPO / "fixtures/oci/hello.oci.tar"
    )
    parser.add_argument(
        "--checkpoint", choices=("builder_publication", "builder_ready"), required=True
    )
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-pg-", default_dir="/var/tmp"))
    faults = root / "faults"
    faults.mkdir(mode=0o700)
    flag = faults / args.checkpoint
    original_path = os.environ["PATH"]
    native, sleep = shutil.which("mkfs.ext4"), shutil.which("sleep")
    assert native is not None and sleep is not None
    tools = root / "tools"
    tools.mkdir(mode=0o700)
    arm, descendant_path = root / "spawn-descendant", root / "descendant.json"
    helper = tools / "descendant.py"
    helper.write_text(
        "import json, subprocess\nfrom pathlib import Path\n"
        f"child = subprocess.Popen([{sleep!r}, '600'], start_new_session=True, "
        "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        "fields = Path(f'/proc/{child.pid}/stat').read_text().rsplit(')', 1)[1].split()\n"
        f"Path({str(descendant_path)!r}).write_text(json.dumps("
        "{'pid': child.pid, 'start_ticks': int(fields[19])}))\n"
    )
    wrapper = tools / "mkfs.ext4"
    wrapper.write_text(
        '#!/bin/sh\nset -eu\nfor target in "$@"; do :; done\n'
        'case "$target" in\n*/input.ext4)\n'
        f" if [ -f {shlex.quote(str(arm))} ]; then\n"
        f"  rm {shlex.quote(str(arm))}\n"
        f"  {shlex.quote(sys.executable)} {shlex.quote(str(helper))}\n"
        " fi\n;;\nesac\n"
        f'exec {shlex.quote(native)} "$@"\n'
    )
    wrapper.chmod(0o700)
    os.environ["PATH"] = str(tools) + os.pathsep + original_path
    session = CliSession(
        args.cell, root, args.report_dir, args.diagnostic_unjailed, args.assets
    )
    probe = root / "test-bin/disk-lease"
    shutil.copyfile(args.probe, probe)
    probe.chmod(0o700)
    observer = NodeObserver(session)
    checks, evidence, extra = [], {}, []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "checkpoint": args.checkpoint,
        "cell_sha256": digest(session.cell),
        "probe_sha256": digest(probe),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "assets_sha256": digest(args.assets),
        "guest_assets": json.loads(args.assets.read_bytes()),
        "prepared_sha256": digest(args.prepared),
        "archive_sha256": digest(args.archive),
        "formatter_sha256": digest(Path(native).resolve()),
        "host_boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "host_kernel": os.uname().release,
    }
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
        (wrapper, "formatter-wrapper.sh"),
        (helper, "descendant.py"),
    ]:
        (args.report_dir / name).write_bytes(source.read_bytes())
    client, guard, worker, descendant, directory = None, None, None, None, None

    def checked(label):
        checks.append(label)
        print("PASS:", label, flush=True)

    def image():
        return json.loads(session.command("image", "inspect", "deadline"))[
            "preparation"
        ]

    def read(name):
        return json.loads((directory / name).read_bytes())

    def kill(record):
        if record is not None:
            subprocess.run(
                [str(probe), "kill", str(record["pid"]), str(record["start_ticks"])],
                check=True,
                capture_output=True,
                timeout=5,
            )

    def measured(name, action):
        start = time.monotonic()
        value = action()
        seconds = time.monotonic() - start
        evidence.setdefault("responsiveness_seconds", {})[name] = seconds
        assert seconds < 5, (name, seconds)
        return value

    try:
        session.start()
        session.command(
            "run",
            "-d",
            "--name",
            "other",
            "--prepared",
            args.prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            64,
        )
        flag.touch(mode=0o600)
        arm.touch(mode=0o600)
        request = str(uuid.uuid4())
        started = time.monotonic()
        with (
            (args.report_dir / "import.stdout").open("wb") as stdout,
            (args.report_dir / "import.stderr").open("wb") as stderr,
        ):
            client = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "image",
                    "import",
                    str(args.archive),
                    "--name",
                    "deadline",
                    "--request-id",
                    request,
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=40)
        original = image()
        directory = root / "preparations" / original["id"]
        before, receipt = read("status.json"), read("guard.json")
        guard, worker = receipt["owner"], receipt["worker"]
        descendant = json.loads(descendant_path.read_bytes())
        extra.extend((guard, worker, descendant))
        assert worker == before["supervisor"] and worker != guard
        assert receipt["outcome"] is None and receipt["attempt"] == original["attempt"]
        assert before["vmm"]["kind"] == "exited", before
        assert process(guard) and process(worker) and process(descendant)
        assert os.getsid(worker["pid"]) == worker["pid"]
        assert os.getsid(descendant["pid"]) == descendant["pid"]
        assert (
            int(
                Path(f"/proc/{descendant['pid']}/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[1]
            )
            == guard["pid"]
        )
        assert before["state"]["kind"] == (
            "ready" if args.checkpoint == "builder_ready" else "preparing"
        )
        evidence.update(
            original=original,
            snapshot_before=before,
            guard_before=receipt,
            descendant=descendant,
            request_id=request,
        )
        (args.report_dir / "firecracker.json").write_bytes(
            (directory / "vm/config.json").read_bytes()
        )
        os.kill(worker["pid"], signal.SIGSTOP)
        session.wait(
            lambda: (
                Path(f"/proc/{worker['pid']}/stat")
                .read_text()
                .rsplit(")", 1)[1]
                .split()[0]
                in ("T", "t")
            )
        )
        flag.unlink()
        assert image()["state"]["kind"] == "preparing"
        checked(
            "frozen_host_worker_cannot_publish_success_before_whole_tree_termination"
        )
        client.terminate()
        client.wait(timeout=5)
        session.crash_daemon()
        session.start()
        after = read("guard.json")
        assert after == receipt, (receipt, after)
        assert (image()["id"], image()["attempt"]) == (
            original["id"],
            original["attempt"],
        )
        checked(
            "controller_restart_preserves_guard_worker_attempt_and_absolute_deadline"
        )
        measured("ps", lambda: session.command("ps", "--json"))
        measured("inspect", image)
        assert (
            measured(
                "exec",
                lambda: session.command(
                    "exec", "other", "--", "/bin/echo", "responsive"
                ),
            )
            == "responsive\n"
        )
        measured("prune", lambda: session.command("image", "prune", "--all", "--json"))
        measured("stop", lambda: session.command("stop", "other"))
        session.command("rm", "other")
        usage = json.loads(session.command("image", "usage", "--json"))
        evidence["usage_while_frozen"] = usage
        assert image()["cleanup"] != "resources_removed" and (directory / "vm").exists()
        checked(
            "lifecycle_exec_and_pruning_stay_responsive_while_preparation_is_active"
        )
        session.crash_daemon()
        deadline, next_progress = started + 340, time.monotonic()
        while True:
            terminal = read("guard.json")
            if terminal["outcome"] is not None and not process(guard):
                break
            assert time.monotonic() < deadline, terminal
            if time.monotonic() >= next_progress:
                print(
                    f"Waiting for full pipeline deadline: {time.monotonic() - started:.1f}s",
                    flush=True,
                )
                next_progress = time.monotonic() + 30
            time.sleep(0.1)
        elapsed = time.monotonic() - started
        evidence.update(
            elapsed_seconds=elapsed,
            terminal_guard=terminal,
            snapshot_after=read("status.json"),
        )
        assert 295 <= elapsed <= 340, elapsed
        assert terminal["deadline_uptime_ms"] == receipt["deadline_uptime_ms"]
        assert terminal["outcome"]["kind"] == "failed", terminal
        assert terminal["outcome"]["failure"]["category"] == "deadline_exceeded", (
            terminal
        )
        assert not process(worker) and not process(descendant)
        assert not Path(f"/proc/{worker['pid']}").exists()
        assert not Path(f"/proc/{descendant['pid']}").exists()
        checked(
            "production_300_second_guard_kills_and_reaps_frozen_worker_and_escaped_descendant_without_controller"
        )
        session.start()
        failed = session.wait(
            lambda: (
                value
                if (value := image())["state"]["kind"] == "failed"
                and value["cleanup"] == "resources_removed"
                else None
            )
        )
        evidence["failed"] = failed
        assert failed["state"]["category"] == "deadline_exceeded", failed
        assert "total image preparation deadline expired" in failed["state"]["reason"]
        assert not (directory / "vm").exists() and not (directory / "input").exists()
        images = json.loads(session.command("image", "ls", "--json"))
        evidence["images_after_timeout"] = images
        if args.checkpoint == "builder_publication":
            assert not any(
                job["preparation"]["state"]["kind"] == "ready" for job in images
            ), images
        checked(
            "restart_reports_typed_deadline_and_collects_staging_only_after_guard_termination"
        )
        replay = session.execute(
            "image",
            "import",
            args.archive,
            "--name",
            "deadline",
            "--request-id",
            request,
            expected=1,
        )
        assert "[deadline_exceeded]" in replay.stderr, replay.stderr
        assert (image()["id"], image()["attempt"]) == (
            original["id"],
            original["attempt"],
        )
        checked("same_request_replays_original_deadline_failure_without_new_worker")
        session.command(
            "image",
            "import",
            args.archive,
            "--name",
            "deadline",
            "--request-id",
            str(uuid.uuid4()),
        )
        fresh = image()
        assert fresh["id"] != original["id"] and fresh["attempt"] != original["attempt"]
        assert fresh["state"]["kind"] == "ready", fresh
        evidence["fresh"] = fresh
        assert (
            session.command(
                "run",
                "--name",
                "recovered",
                "--memory-mib",
                128,
                "--writable-mib",
                64,
                "deadline",
            )
            == "works\n"
        )
        session.command("rm", "recovered")
        checked(
            "fresh_request_prepares_or_reuses_only_committed_output_and_runs_real_application_vm"
        )
        session.command("image", "prune", "--all", "--json")
        usage = json.loads(session.command("image", "usage", "--json"))
        evidence["usage_final"] = usage
        assert (
            usage["used_bytes"] == 0
            and usage["reserved_bytes"] == 0
            and usage["leases"] == 0
        ), usage
        checked("all_cache_reservations_and_transfer_leases_are_released")
        report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - retain the failed acceptance report
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        flag.unlink(missing_ok=True)
        arm.unlink(missing_ok=True)
        # Let the guard reap a failed fixture. Retain its state on any failure.
        if worker is not None and process(worker):
            kill(worker)
        if client is not None:
            if client.poll() is None:
                client.kill()
            client.wait(timeout=10)
        try:
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - retain cleanup failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            records = {
                (record["pid"], record["start_ticks"]): record
                for record in [*observer.stop(), *extra]
            }
            report["observed_processes"] = list(records.values())
            stopped_by = time.monotonic() + 10
            while (
                any(process(record) for record in records.values())
                and time.monotonic() < stopped_by
            ):
                time.sleep(0.05)
            if any(process(record) for record in records.values()):
                raise RuntimeError("recorded pipeline acceptance process remains live")
        except Exception:  # noqa: BLE001 - retain observer failure evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        clean = report["result"] == "diagnostic_pass"
        report["state_root"] = None if clean else str(root)
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(root)
        os.environ["PATH"] = original_path
    return 0 if report["result"] == "diagnostic_pass" else 1


if __name__ == "__main__":
    sys.exit(main())
