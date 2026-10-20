#!/usr/bin/env python3
"""Upgrade a real node and inspect its stable identity locally and through SSH."""

import argparse
import fcntl
import json
import os
import shutil
import sqlite3
import subprocess
import traceback
from contextlib import closing
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack
from ssh_fixture import SshFixture

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--cell", type=Path, help="override only the new executable")
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-ni-", default_dir="/var/tmp"))
    old, new, state = root / "old", root / "new", root / "s"
    state.mkdir(mode=0o700)
    unpack(args.older.resolve(), old)
    unpack(args.archive.resolve(), new)
    os.environ.update(
        PATH=str(new / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client-config"),
    )
    session = CliSession(
        old / "bin/cell",
        state,
        report_dir,
        True,
        old / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(session)
    fixture = SshFixture(root / "ssh")
    second = None
    second_observer = None
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "actual_separate_machine": False,
        "ssh_scope": "real OpenSSH on loopback, distinct daemon stores on one kernel",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def inspect():
        return json.loads(session.command("node", "inspect"))

    def command(*argv, expected=0):
        result = subprocess.run(
            [str(session.cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
            env=session.environment,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def same_execution(original):
        current = session.inspect("retained")
        assert current["id"] == original["id"]
        assert current["attempt"] == original["attempt"]
        status = json.loads(
            (state / "attempts" / current["attempt"] / "status.json").read_bytes()
        )
        assert status["vmm"]["process"] == report["original_vmm"]
        assert process(status["vmm"]["process"])
        assert (
            session.command("exec", "retained", "--", "/bin/cat", "/tmp/marker")
            == "retained\n"
        )

    try:
        session.start()
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command(
            "run",
            "-d",
            "--name",
            "retained",
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "sleep",
            3600,
        )
        original = session.inspect("retained")
        older_formats = json.loads((old / "release.json").read_text())["state_versions"]
        prior_node = (
            json.loads(session.command("node", "inspect"))
            if older_formats["worker"] >= 11
            else None
        )
        session.command(
            "exec",
            "retained",
            "--",
            "/bin/sh",
            "-c",
            "printf 'retained\\n' > /tmp/marker",
        )
        status = json.loads(
            (state / "attempts" / original["attempt"] / "status.json").read_bytes()
        )
        report["original_vmm"] = status["vmm"]["process"]
        session.stop_daemon()
        selected = root / "selected-cell"
        shutil.copyfile(
            args.cell.resolve() if args.cell else new / "bin/cell", selected
        )
        selected.chmod(0o700)
        session.cell = selected
        session.guest_assets = new / "share/cell/guests/builder.json"
        report["cell_sha256"] = digest(selected)
        session.start()
        node = inspect()
        report["node"] = node
        if prior_node:
            assert prior_node["id"] == node["id"]
            report["prior_node"] = prior_node
        assert node["architecture"] == "x86_64" and node["operating_system"] == "linux"
        assert node["runtime"] == "firecracker" and node["diagnostic_unjailed"] is True
        assert (
            node["boot_id"]
            == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        )
        assert node["id"] != node["boot_id"]
        cap = node["capacity"]
        assert cap["logical_cpus"] > 0
        assert 0 < cap["memory_available_mib"] <= cap["memory_total_mib"]
        assert 0 < cap["storage_available_bytes"] <= cap["storage_total_bytes"]
        with closing(sqlite3.connect(state / "worker.db")) as db:
            formats = json.loads(command("version", "--json").stdout)["state_versions"]
            assert db.execute("PRAGMA user_version").fetchone()[0] == formats["worker"]
            assert (
                db.execute("SELECT node FROM node_identity WHERE id=1").fetchone()[0]
                == node["id"]
            )
        same_execution(original)
        checked(
            "previous_release_upgrade_preserves_node_identity_and_the_real_vm_and_guest_data"
        )
        for _ in range(3):
            assert inspect()["id"] == node["id"]
        checked(
            "inspection_reports_actual_boot_runtime_and_capacity_with_stable_worker_identity"
        )
        session.crash_daemon()
        session.start()
        assert inspect()["id"] == node["id"]
        same_execution(original)
        checked("identity_and_execution_survive_controller_sigkill_and_restart")
        session.stop_daemon()
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for suffix in ("", "-wal", "-shm"):
                (state / ("controller.db" + suffix)).unlink(missing_ok=True)
        session.start()
        assert inspect()["id"] == node["id"]
        same_execution(original)
        checked(
            "controller_only_reconstruction_retains_node_identity_and_running_attempt"
        )

        decoy_reports = report_dir / "decoy"
        decoy_reports.mkdir(mode=0o700)
        (root / "decoy").mkdir(mode=0o700)
        second = CliSession(
            selected, root / "decoy", decoy_reports, True, session.guest_assets
        )
        second_observer = NodeObserver(second)
        second.start()
        decoy = json.loads(second.command("node", "inspect"))
        assert decoy["id"] != node["id"] and decoy["boot_id"] == node["boot_id"]
        checked("fresh_nodes_have_distinct_identities_even_on_the_same_kernel")
        fixture.start()
        command(
            "context",
            "add",
            "server",
            "--endpoint",
            "ssh://cell-test",
            "--remote-socket",
            session.socket_path,
            "--remote-cell",
            selected,
            "--ssh-config",
            fixture.client_config,
        )
        command("context", "add", "decoy", "--endpoint", f"unix://{second.socket_path}")
        command("context", "use", "decoy")
        remote = json.loads(command("--context", "server", "node", "inspect").stdout)
        assert remote["id"] == node["id"]
        assert json.loads(command("node", "inspect").stdout)["id"] == decoy["id"]
        checked(
            "real_ssh_inspection_selects_the_remote_node_instead_of_the_active_local_decoy"
        )
        session.stop_daemon()
        command("--context", "server", "node", "inspect", expected=1)
        assert json.loads(command("node", "inspect").stdout)["id"] == decoy["id"]
        checked("unavailable_ssh_node_fails_without_falling_back_to_the_local_decoy")
        session.start()
        assert inspect()["id"] == node["id"]
        same_execution(original)
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain evidence before cleaning owned state
        report["error"] = traceback.format_exc()
    finally:
        try:
            fixture.stop()
            if second is not None:
                second.stop_daemon()
            if session.daemon is not None and session.daemon.poll() is not None:
                session.start()
            if session.daemon is not None:
                for instance in json.loads(session.command("ps", "--json")):
                    if instance["observed"]["kind"] != "removed":
                        session.command("stop", instance["id"])
                        session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - preserve teardown failure for inspection
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        report["processes"] = observer.stop()
        if second_observer:
            report["processes"].extend(second_observer.stop())
        if any(process(record) for record in report["processes"]):
            report["result"] = "failed"
        elif "cleanup_error" not in report:
            shutil.rmtree(root)
            report["state_removed"] = True
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "owned process remains")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
