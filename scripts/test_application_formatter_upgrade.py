#!/usr/bin/env python3
"""Qualify formatter-aware upgrades against an actual older Cell executable."""

import argparse
import json
import os
import shlex
import shutil
import signal
import sqlite3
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
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if reason := prerequisites(True):
        print("BLOCKED:", reason, file=sys.stderr)
        return 77
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-afu-", default_dir="/var/tmp"))
    original_path = os.environ["PATH"]
    native = shutil.which("mkfs.ext4")
    assert native is not None
    tools = root / "tools"
    tools.mkdir(mode=0o700)
    arm, reached = root / "freeze", root / "formatter.pid"
    wrapper = tools / "mkfs.ext4"
    wrapper.write_text(
        '#!/bin/sh\nset -eu\nfor target in "$@"; do :; done\n'
        'case "$target" in\n*/private-*.ext4.tmp)\n'
        f" if [ -f {shlex.quote(str(arm))} ]; then\n"
        '  exec 3<> "$target"\n'
        f"  printf '%s\\n' \"$$\" > {shlex.quote(str(reached))}\n"
        '  kill -STOP "$$"\n fi\n;;\nesac\n'
        f'exec {shlex.quote(native)} "$@"\n'
    )
    wrapper.chmod(0o700)
    os.environ["PATH"] = str(tools) + os.pathsep + original_path
    session = CliSession(args.older, root, args.report_dir, True, args.assets)
    older = session.cell
    current, probe = root / "test-bin/current-cell", root / "test-bin/disk-lease"
    for source, target in [(args.cell, current), (args.probe, probe)]:
        shutil.copyfile(source, target)
        target.chmod(0o700)
    observer = NodeObserver(session)
    checks, evidence, extra, clients = [], {}, [], []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": checks,
        "evidence": evidence,
        "cell_sha256": digest(current),
        "older_cell_sha256": digest(older),
        "probe_sha256": digest(probe),
        "driver_sha256": digest(Path(__file__)),
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "assets_sha256": digest(args.assets),
        "prepared_sha256": digest(args.prepared),
        "formatter_sha256": digest(Path(native).resolve()),
        "wrapper_sha256": digest(wrapper),
        "host_kernel": os.uname().release,
    }
    for source, name in [
        (Path(__file__), "driver.py"),
        (REPO / "scripts/node_observer.py", "observer.py"),
        (wrapper, "formatter-wrapper.sh"),
    ]:
        (args.report_dir / name).write_bytes(source.read_bytes())

    def checked(label):
        checks.append(label)
        print("PASS:", label, flush=True)

    def snapshot(instance):
        return json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )

    def group(instance):
        paths = list(
            (root / "disk-leases/owners").glob(instance["attempt"] + "-*.json")
        )
        assert len(paths) == 1, paths
        return json.loads(paths[0].read_bytes())

    def databases():
        values = {}
        for name in ("worker", "controller"):
            with sqlite3.connect(
                f"file:{root / (name + '.db')}?mode=ro", uri=True
            ) as db:
                values[name] = {
                    "version": db.execute("PRAGMA user_version").fetchone()[0],
                    "dump": "\n".join(db.iterdump()),
                }
        return values

    def rejected(binary, label):
        result = subprocess.run(
            [
                str(binary),
                "--socket",
                str(session.socket_path),
                "daemon",
                "--state-dir",
                str(root),
                "--diagnostic-unjailed",
                "--guest-assets",
                str(args.assets),
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        evidence[label] = {"returncode": result.returncode, "stderr": result.stderr}
        assert result.returncode == 1, result
        return result.stderr

    def run(name, request):
        return [
            "run",
            "-d",
            "--name",
            name,
            "--request-id",
            request,
            "--prepared",
            str(args.prepared),
            "--memory-mib",
            "128",
            "--writable-mib",
            "32",
        ]

    try:
        session.start()
        arm.touch(mode=0o600)
        request = str(uuid.uuid4())
        with (
            (args.report_dir / "legacy.stdout").open("wb") as stdout,
            (args.report_dir / "legacy.stderr").open("wb") as stderr,
        ):
            client = subprocess.Popen(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    *run("legacy", request),
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=session.environment,
            )
        clients.append(client)
        session.wait(reached.exists, timeout=30)
        pid = int(reached.read_text())
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        formatter = {"pid": pid, "start_ticks": int(fields[19])}
        extra.append(formatter)
        session.wait(
            lambda: (
                Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
                in ("T", "t")
            )
        )
        instance = session.inspect("legacy")
        before = snapshot(instance)
        extra.append(before["supervisor"])
        assert (
            before["schema_version"] == 2 and before["vmm"]["kind"] == "not_started"
        ), before
        assert (
            group(instance)["version"] == 1
            and group(instance)["phase"]["kind"] == "reserved"
        )
        evidence["legacy_preparation"] = {
            "instance": instance,
            "snapshot": before,
            "group": group(instance),
            "formatter": formatter,
        }
        session.crash_daemon()
        unchanged = databases()
        assert (
            "older application preparation has untracked formatter ownership"
            in rejected(current, "unsafe_upgrade")
        )
        assert databases() == unchanged
        assert process(formatter) and process(before["supervisor"])
        checked(
            "upgrade_refuses_legacy_native_preparation_before_either_database_changes"
        )

        session.start()
        arm.unlink()
        assert process(formatter)
        os.kill(formatter["pid"], signal.SIGCONT)
        running = session.wait(
            lambda: (
                value
                if (value := session.inspect("legacy"))["observed"]["kind"] == "running"
                else None
            ),
            timeout=30,
        )
        old_running = snapshot(running)
        assert old_running["schema_version"] == 2
        assert group(running)["phase"]["kind"] == "running"
        extra.append(old_running["vmm"]["process"])
        session.crash_daemon()
        session.cell = current
        session.start()
        assert session.inspect("legacy")["attempt"] == instance["attempt"]
        assert snapshot(instance)["supervisor"] == old_running["supervisor"]
        assert snapshot(instance)["vmm"] == old_running["vmm"]
        assert process(old_running["vmm"]["process"])
        assert (
            session.command("exec", "legacy", "--", "/bin/echo", "preserved")
            == "preserved\n"
        )
        migrated = databases()
        assert migrated["worker"]["version"] > unchanged["worker"]["version"]
        assert migrated["controller"]["version"] > unchanged["controller"]["version"]
        evidence["migration"] = {
            "before_versions": {
                key: value["version"] for key, value in unchanged.items()
            },
            "after_versions": {
                key: value["version"] for key, value in migrated.items()
            },
            "snapshot": old_running,
        }
        checked("completed_legacy_preparation_upgrades_without_replacing_the_live_vm")

        session.stop_daemon()
        assert "unsupported database schema" in rejected(older, "unsafe_downgrade")
        assert databases() == migrated
        assert process(old_running["vmm"]["process"])
        session.start()
        session.command("stop", "legacy")
        session.command("rm", "legacy")
        assert not process(old_running["vmm"]["process"])
        checked(
            "older_executable_cannot_reopen_formatter_aware_state_or_collect_its_vm"
        )

        session.command(*run("current", str(uuid.uuid4())))
        new_instance = session.inspect("current")
        after = snapshot(new_instance)
        extra.extend([after["supervisor"], after["vmm"]["process"]])
        assert after["schema_version"] == 3 and after["disk_claims"] == "claimed", after
        assert group(new_instance)["version"] == 2
        assert (
            session.command("exec", "current", "--", "/bin/echo", "works") == "works\n"
        )
        evidence["current"] = {
            "instance": new_instance,
            "snapshot": after,
            "group": group(new_instance),
        }
        session.command("stop", "current")
        session.command("rm", "current")
        checked("upgraded_node_boots_new_applications_with_formatter_aware_ownership")
        report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - preserve failures and owned-resource cleanup evidence
        report["error"] = traceback.format_exc()
        print(report["error"], file=sys.stderr)
    finally:
        arm.unlink(missing_ok=True)
        for item in extra:
            subprocess.run(
                [str(probe), "kill", str(item["pid"]), str(item["start_ticks"])],
                check=True,
                capture_output=True,
                timeout=5,
            )
        for child in clients:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        try:
            for instance in json.loads(session.command("ps", "--json")):
                session.command("stop", instance["id"])
                session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - preserve failures and owned-resource cleanup evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        try:
            records = {
                (item["pid"], item["start_ticks"]): item
                for item in [*observer.stop(), *extra]
            }
            report["observed_processes"] = list(records.values())
            until = time.monotonic() + 10
            while (
                any(process(item) for item in records.values())
                and time.monotonic() < until
            ):
                time.sleep(0.05)
            if any(process(item) for item in records.values()):
                raise RuntimeError("formatter upgrade acceptance process remains live")
        except Exception:  # noqa: BLE001 - preserve failures and owned-resource cleanup evidence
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
