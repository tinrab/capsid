#!/usr/bin/env python3
"""Restore a stopped native node on an independent Linux SSH target at the same path."""

import argparse
import fcntl
import json
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
import time
import traceback
import uuid
from contextlib import closing
from pathlib import Path

import scratch
from acceptance_process import process
from acceptance_remote import own_ssh
from cli_session import CliSession
from cross_host_restore_node import flush_tree, hashes
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--ssh-config", type=Path, required=True)
    parser.add_argument("--host", required=True)
    parser.add_argument(
        "--relocate",
        action="store_true",
        help="restore state and the native package beneath a different target root",
    )
    parser.add_argument(
        "--install-target",
        action="store_true",
        help="activate the restored state through a fresh versioned installation",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    if args.install_target and not args.relocate:
        parser.error("--install-target requires --relocate")
    args.report_dir = args.report_dir.resolve()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-xrestore-", default_dir="/var/tmp"))
    target_root = root.with_name(root.name + "_m") if args.relocate else root
    token = str(uuid.uuid4())
    (root / ".acceptance-token").write_text(token)
    (root / ".acceptance-token").chmod(0o600)
    node, state = root / "node", root / "state"
    state.mkdir(mode=0o700)
    unpack(args.archive.resolve(), node)
    if args.install_target:
        shutil.copyfile(args.archive.resolve(), root / "release.tar.gz")
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client-config"),
        MKE2FS_CONFIG=str(node / "share/cell/mke2fs.conf"),
    )
    local = CliSession(
        node / "bin/cell",
        state,
        args.report_dir,
        True,
        node / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(local)
    helper = (REPO / "scripts/cross_host_restore_node.py").read_text()
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "scope": "manual_cold_cross_machine_relocated_paths"
        if args.relocate
        else "manual_cold_cross_machine_same_absolute_path",
        "target_root": str(target_root),
        "paths_relocated": args.relocate,
        "target_installed": args.install_target,
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(local.cell),
        "driver_sha256": digest(Path(__file__)),
        "helper_sha256": digest(REPO / "scripts/cross_host_restore_node.py"),
        "source_boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "node.py").write_text(helper)
    ssh = ["ssh", "-F", str(args.ssh_config.resolve()), args.host]
    children, prepared, source_started = [], False, False
    controls = set()

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def invocation(mode, extra=None):
        return [
            *ssh,
            shlex.join(
                [
                    "python3",
                    "-c",
                    helper,
                    mode,
                    str(target_root),
                    token,
                    json.dumps(extra or {}),
                ]
            ),
        ]

    def remote(mode, extra=None):
        result = subprocess.run(
            invocation(mode, extra),
            check=False,
            capture_output=True,
            text=True,
            timeout=90,
        )
        if result.returncode:
            raise RuntimeError(f"remote {mode}: {result.stderr}")
        return json.loads(result.stdout)

    def source_inventory(expected=0):
        result = subprocess.run(
            [str(local.cell), "recovery", "inspect", "--state-dir", str(state)],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def source_receipts(requests):
        with closing(
            sqlite3.connect((state / "controller.db").as_uri() + "?mode=ro", uri=True)
        ) as database:
            return [
                json.loads(
                    database.execute(
                        "SELECT record FROM operations WHERE request=?", (request,)
                    ).fetchone()[0]
                )
                for request in requests
            ]

    def frozen_snapshot():
        if not source_inventory()["quiescent"]:
            raise RuntimeError("source ownership is not quiescent")
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            (state / "recovery.json").write_text(
                json.dumps(
                    {"token": token, "purpose": "source remains fenced during restore"}
                )
            )
            flush_tree(state)
            return hashes(root)

    def transmit(pause=False):
        target = subprocess.Popen(
            invocation("receive", {"pause": pause}),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        children.append(target)
        source = subprocess.Popen(
            [
                "tar",
                "--hard-dereference",
                "--exclude=./state/daemon.lock",
                "--exclude=./state/recovery.json",
                "--exclude=./state/api.sock",
                "--exclude=./.acceptance-token",
                "--exclude=./client-config",
                "-C",
                str(root),
                "-czf",
                "-",
                ".",
            ],
            stdout=target.stdin,
            stderr=subprocess.PIPE,
        )
        children.append(source)
        target.stdin.close()
        target.stdin = None
        return source, target

    def destination(*arguments):
        result = subprocess.run(
            [str(local.cell), "--context", "restored", *map(str, arguments)],
            check=False,
            capture_output=True,
            text=True,
            timeout=90,
        )
        if result.returncode:
            raise RuntimeError(f"restored CLI {arguments}: {result.stderr}")
        return result.stdout

    def wait(predicate, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("restore acceptance state was not observed")

    try:
        target = remote(
            "identify",
            {
                "external_paths": [
                    str(args.ssh_config.resolve()),
                    *([str(root)] if args.relocate else []),
                ]
            },
        )
        assert (
            target["boot_id"] != report["source_boot_id"] and not target["root_exists"]
        )
        assert not target["external_paths_present"]
        report["target_identity"] = target
        checked("independent_target_kernel_and_filesystem_confirmed_before_mutation")
        local.start()
        source_started = True
        local.command("image", "import", REPO / "fixtures/oci/hello", "--name", "base")
        volume = json.loads(
            local.command("volume", "create", "database", "--size", "32MiB", "--json")
        )
        request, stop = str(uuid.uuid4()), str(uuid.uuid4())
        launch = (
            "run",
            "-d",
            "--name",
            "database",
            "--request-id",
            request,
            "--entrypoint",
            "/bin/busybox",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--mount",
            "volume=database,target=/data",
            "base",
            "--",
            "sleep",
            3600,
        )
        local.command(*launch)
        original = local.wait(
            lambda: (
                v
                if (v := local.inspect("database"))["observed"]["kind"] == "running"
                else None
            ),
            timeout=30,
        )
        snapshot = json.loads(
            (state / "attempts" / original["attempt"] / "status.json").read_text()
        )
        execution = [snapshot["supervisor"], snapshot["vmm"]["process"]]
        local.command(
            "exec",
            "database",
            "--",
            "/bin/sh",
            "-c",
            "echo private-v1 > /tmp/private-state; echo volume-v1 > /data/volume-state; /bin/busybox sync",
        )
        local.stop_daemon()
        assert all(process(p) for p in execution)
        assert not source_inventory(expected=1)["quiescent"]
        try:
            frozen_snapshot()
        except (RuntimeError, AssertionError):
            pass
        else:
            raise AssertionError("export accepted surviving source execution")
        assert not (state / "recovery.json").exists() and all(
            process(p) for p in execution
        )
        checked("snapshot_refuses_surviving_source_execution_without_erasing_ownership")
        local.start()
        assert local.inspect("database")["attempt"] == original["attempt"]
        local.command("stop", "database", "--request-id", stop)
        local.wait(lambda: not any(process(p) for p in execution), timeout=30)

        def committed():
            with closing(
                sqlite3.connect((state / "worker.db").as_uri() + "?mode=ro", uri=True)
            ) as database:
                value = database.execute(
                    "SELECT record FROM attempts WHERE id=?", (original["attempt"],)
                ).fetchone()
                return (
                    value is not None and json.loads(value[0])["cleanup"] != "pending"
                )

        local.wait(committed)
        local.stop_daemon()
        receipts = source_receipts([request, stop])
        manifest = frozen_snapshot()
        report.update(
            original_instance=original,
            original_volume=volume,
            original_receipts=receipts,
            snapshot_files=manifest,
        )
        blocked = subprocess.run(
            [
                str(local.cell),
                "--socket",
                str(local.socket_path),
                "daemon",
                "--state-dir",
                str(state),
                "--diagnostic-unjailed",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert blocked.returncode and "state recovery is incomplete" in blocked.stderr
        source_fence = (state / "recovery.json").read_bytes()
        checked("source_is_quiescent_and_durably_fenced_before_export")
        lock = remote("prepare", {"install_target": args.install_target})
        prepared = True
        sender, receiver = transmit(pause=True)
        record = wait(lambda: remote("receiver"))
        killed = remote("kill_receiver")
        assert killed["ended"] and killed["fenced"] and killed["receiver"] == record
        receiver.communicate(timeout=15)
        sender.communicate(timeout=15)
        assert receiver.returncode != 0
        report["killed_receiver"] = record
        checked("receiver_sigkill_preserves_the_target_fence_and_releases_its_lock")
        sender, receiver = transmit()
        output, error = receiver.communicate(timeout=120)
        sender.communicate(timeout=15)
        assert sender.returncode == 0 and receiver.returncode == 0, error.decode()
        assert json.loads(output)["received"]
        copied = remote("verify")
        assert (
            copied["files"] == manifest and copied["lock_inode"] == lock["lock_inode"]
        )
        assert copied["inventory"]["quiescent"] and copied["inventory"]["fenced"]
        report["target_inventory"] = copied["inventory"]
        checked(
            "repeat_transfer_verifies_all_snapshot_bytes_modes_and_target_lock_identity"
        )
        activation = remote("activate", {"files": manifest})
        if args.install_target:
            report["target_installation"] = activation
            assert activation["installation"]["activated"]
            prefix = target_root / ".restore-control/installation"
            selected = activation["installation"]["active"]["release"]
            assert selected == report["archive_sha256"]
            assert activation["executable"] == str(
                prefix / "releases" / selected / "bin/cell"
            )
            assert activation["installation"]["config"]["state_dir"] == str(
                target_root / "state"
            )
            checked(
                "restored_state_activates_through_a_fresh_installer_configuration_and_versioned_systemd_executable"
            )
        subprocess.run(
            [
                str(local.cell),
                "context",
                "add",
                "restored",
                "--endpoint",
                "ssh://" + args.host,
                "--remote-socket",
                str(target_root / "state/api.sock"),
                "--remote-cell",
                str(
                    target_root
                    / (
                        ".restore-control/installation/bin/cell-node"
                        if args.install_target
                        else "node/bin/cell-node"
                    )
                ),
                "--ssh-config",
                str(args.ssh_config.resolve()),
            ],
            check=True,
            capture_output=True,
            timeout=15,
        )
        restored = wait(lambda: json.loads(destination("inspect", "database")))
        assert (
            restored["id"] == original["id"]
            and restored["attempt"] == original["attempt"]
        )
        assert (
            restored["desired"] == "stopped"
            and restored["observed"]["kind"] == "stopped"
        )
        destination(*launch)
        destination("stop", "database", "--request-id", stop)
        replayed = remote("receipts", {"requests": [request, stop]})
        assert [r["id"] for r in replayed] == [r["id"] for r in receipts]
        assert (
            json.loads(destination("inspect", "database"))["attempt"]
            == original["attempt"]
        )
        assert (
            json.loads(destination("volume", "inspect", "database"))["volume"]["id"]
            == volume["id"]
        )
        checked(
            "restored_stopped_instance_volume_and_receipts_keep_original_identities"
        )
        start = str(uuid.uuid4())
        destination("start", "database", "--request-id", start)
        current = wait(
            lambda: (
                v
                if (v := json.loads(destination("inspect", "database")))["observed"][
                    "kind"
                ]
                == "running"
                else None
            )
        )
        assert current["attempt"] != original["attempt"]
        assert (
            destination(
                "exec",
                "database",
                "--",
                "/bin/sh",
                "-c",
                "cat /tmp/private-state /data/volume-state",
            )
            == "private-v1\nvolume-v1\n"
        )
        report["restored_instance"] = current
        remote("observe")
        destination("start", "database", "--request-id", start)
        assert (
            json.loads(destination("inspect", "database"))["attempt"]
            == current["attempt"]
        )
        checked(
            "explicit_start_on_target_preserves_private_and_named_volume_data_without_duplicate_attempts"
        )
        if args.relocate:
            absent = remote("identify", {"external_paths": [str(root)]})
            assert not absent["external_paths_present"]
            assert copied["inventory"]["state_dir"] == str(target_root / "state")
            checked(
                "relocated_state_and_release_paths_boot_without_recreating_or_reading_the_original_source_root"
            )
        destination(
            "exec",
            "database",
            "--",
            "/bin/sh",
            "-c",
            "echo private-v2 > /tmp/private-state; echo volume-v2 > /data/volume-state; /bin/busybox sync",
        )
        assert (
            hashes(root) == manifest
            and (state / "recovery.json").read_bytes() == source_fence
        )
        checked("target_writes_leave_the_fenced_source_snapshot_unchanged")
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve evidence and terminate owned workloads
        report["error"] = traceback.format_exc()
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=15)
        try:
            if prepared:
                cleanup = remote("cleanup")
                assert cleanup["removed"] and cleanup["all_processes_ended"]
                report["target_processes"] = cleanup["processes"]
                prepared = False
            if source_started:
                (state / "recovery.json").unlink(missing_ok=True)
                if local.daemon.poll() is not None:
                    local.start()
                for instance in json.loads(local.command("ps", "--json")):
                    local.command("stop", instance["id"])
                    local.command("rm", instance["id"])
                local.command("volume", "rm", "database")
                local.command("image", "prune")
        except Exception:  # noqa: BLE001 - retain state when cleanup is not proven
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        local.stop_daemon()
        report["source_processes"] = observer.stop()
        if any(process(p) for p in report["source_processes"]):
            report["result"] = "failed"
        owned = own_ssh(args.ssh_config, controls)
        for record in owned:
            if process(record):
                os.kill(record["pid"], 15)
        wait_until = time.monotonic() + 5
        while any(process(p) for p in owned) and time.monotonic() < wait_until:
            time.sleep(0.05)
        report["client_transports"] = owned
        if any(process(p) for p in owned):
            report["result"] = "failed"
        if report["result"] == "pass":
            shutil.rmtree(root)
            checked(
                "both_nodes_and_owned_transports_are_cleaned_after_verified_termination"
            )
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    if report["result"] != "pass":
        print(
            report.get("error", report.get("cleanup_error", "owned processes remain")),
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
