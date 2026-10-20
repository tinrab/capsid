#!/usr/bin/env python3
"""Exercise a cold whole-node backup and restore using an unchanged native package."""

import argparse
import fcntl
import json
import os
import select
import shutil
import sqlite3
import stat
import subprocess
import sys
import traceback
import uuid
from contextlib import contextmanager
from pathlib import Path

import scratch
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument(
        "--cell",
        type=Path,
        help="test a working-tree executable with packaged VM inputs",
    )
    parser.add_argument(
        "--inventory",
        action="store_true",
        help="also exercise the local offline recovery inventory",
    )
    parser.add_argument("--layout", type=Path, default=REPO / "fixtures/oci/hello")
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir = args.report_dir.absolute()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(scratch.mkdtemp(prefix="cell-cold-", default_dir="/var/tmp"))
    state, node, backup = root / "state", root / "node", root / "backup"
    state.mkdir(mode=0o700)
    release = unpack(args.archive.resolve(), node)
    os.environ["PATH"] = str(node / "bin") + os.pathsep + os.environ["PATH"]
    os.environ["CELL_CONFIG_DIR"] = str(root / "client-config")
    session = CliSession(
        args.cell.resolve() if args.cell else node / "bin/cell",
        state,
        args.report_dir,
        True,
        node / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(session)
    identities = {}
    recovery_children = []
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "release": release,
        "observer_sha256": digest(REPO / "scripts/node_observer.py"),
        "session_driver_sha256": digest(REPO / "scripts/cli_session.py"),
        "host_kernel": os.uname().release,
        "host_boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "actual_separate_machine": False,
        "recovery_scope": "manual_cold_whole_node_same_path",
        "state_root": str(root),
        "cell_override": args.cell is not None,
        "inventory_exercised": args.inventory,
        "inventories": [],
    }
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    clean = False

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def inventory():
        # This controlled exercise has an independent process observer and
        # explicit identities for every application. This is not a general
        # replacement for the product's disk/guard ownership reconciliation.
        identities.update(observer.identities.copy())
        return [record for record in identities.values() if process(record)]

    @contextmanager
    def recovery():
        with (state / "daemon.lock").open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if live := inventory():
                raise RuntimeError(f"surviving execution prevents restoration: {live}")
            yield lock

    def files(directory):
        return {
            str(path.relative_to(directory)): digest(path)
            for path in sorted(directory.rglob("*"))
            if path.is_file() and path.name not in {"daemon.lock", "recovery.json"}
        }

    def omitted(directory, names):
        return [
            name
            for name in names
            if name == "daemon.lock"
            or stat.S_ISSOCK((Path(directory) / name).lstat().st_mode)
        ]

    def sync_tree(directory):
        for path in directory.rglob("*"):
            if path.is_file():
                with path.open("rb") as stream:
                    os.fsync(stream.fileno())
        for path in [
            *sorted((p for p in directory.rglob("*") if p.is_dir()), reverse=True),
            directory,
        ]:
            descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)

    def remember():
        value = session.wait(
            lambda: (
                v
                if (v := session.inspect("database"))["observed"]["kind"] == "running"
                else None
            ),
            timeout=30,
        )
        snapshot = json.loads(
            (state / "attempts" / value["attempt"] / "status.json").read_bytes()
        )
        assert snapshot["vmm"]["kind"] == "running", snapshot
        for record in (snapshot["supervisor"], snapshot["vmm"]["process"]):
            identities[record["pid"], record["start_ticks"]] = record
        return value

    def stop():
        session.command("stop", "database")
        session.wait(
            lambda: (
                not any(
                    process(record)
                    for record in identities.values()
                    if record["pid"] != session.daemon.pid
                )
            ),
            timeout=30,
        )
        attempt = session.inspect("database")["attempt"]

        def termination_committed():
            with sqlite3.connect(
                f"file:{state / 'worker.db'}?mode=ro", uri=True
            ) as database:
                row = database.execute(
                    "SELECT record FROM attempts WHERE id=?", (attempt,)
                ).fetchone()
                return row is not None and json.loads(row[0])["cleanup"] != "pending"

        session.wait(termination_committed, timeout=30)
        session.stop_daemon()
        assert inventory() == []

    def inspect_node(path=state, expected=0, structured=True):
        result = subprocess.run(
            [str(session.cell), "recovery", "inspect", "--state-dir", str(path)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
            env=session.environment,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        if not structured:
            return result
        value = json.loads(result.stdout)
        report["inventories"].append(value)
        return value

    def values():
        return session.command(
            "exec",
            "database",
            "--",
            "/bin/sh",
            "-c",
            "cat /tmp/private-state /data/volume-state",
        )

    try:
        session.start()
        session.command("image", "import", args.layout.resolve(), "--name", "base")
        volume = json.loads(
            session.command("volume", "create", "database", "--size", "32MiB", "--json")
        )
        identity = str(uuid.uuid4())
        launch = (
            "run",
            "-d",
            "--name",
            "database",
            "--request-id",
            identity,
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
        session.command(*launch)
        original = remember()
        session.command(
            "exec",
            "database",
            "--",
            "/bin/sh",
            "-c",
            "echo private-v1 > /tmp/private-state; echo volume-v1 > /data/volume-state; /bin/busybox sync",
        )
        assert values() == "private-v1\nvolume-v1\n"
        if args.inventory:
            refused = inspect_node(expected=1, structured=False)
            assert "another daemon or recovery operation" in refused.stderr
            checked("inventory_requires_the_existing_daemon_lock")
            for option, value, diagnostic in (
                (
                    "--context",
                    "unavailable-fixture-context",
                    "operates on the invoking host",
                ),
                ("--socket", str(session.socket_path), "--socket is unsupported"),
            ):
                refused = subprocess.run(
                    [
                        str(session.cell),
                        option,
                        value,
                        "recovery",
                        "inspect",
                        "--state-dir",
                        str(state),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                    env=session.environment,
                )
                assert (
                    refused.returncode == 1
                    and diagnostic in refused.stderr
                    and not refused.stdout
                ), refused
                checked(
                    f"inventory_rejects_{option.removeprefix('--')}_before_accessing_state"
                )

        stop()
        if args.inventory:
            quiet = inspect_node()
            assert (
                quiet["quiescent"] and not quiet["fenced"] and not quiet["blockers"]
            ), quiet
            checked(
                "offline_inventory_observes_quiescence_without_starting_the_controller"
            )
        checked("application_and_named_volume_are_quiescent_before_snapshot")
        with recovery():
            blocked = subprocess.run(
                [
                    str(session.cell),
                    "--socket",
                    str(session.socket_path),
                    "daemon",
                    "--state-dir",
                    str(state),
                    "--diagnostic-unjailed",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
                env=session.environment,
            )
            assert (
                blocked.returncode != 0
                and "another daemon owns this state directory" in blocked.stderr
            ), blocked
            checked("offline_recovery_lock_blocks_real_daemon_startup")
            source_files = files(state)
            shutil.copytree(state, backup, ignore=omitted)
            sync_tree(backup)
            assert files(backup) == source_files
            report["snapshot_files"] = source_files
            report["volume"] = volume
            report["original_instance"] = original
        checked("cold_snapshot_preserves_all_regular_state_and_data_bytes")
        session.start()
        session.command("start", "database")
        newer = remember()
        assert newer["id"] == original["id"] and newer["attempt"] != original["attempt"]
        assert values() == "private-v1\nvolume-v1\n"
        session.command(
            "exec",
            "database",
            "--",
            "/bin/sh",
            "-c",
            "echo private-v2 > /tmp/private-state; echo volume-v2 > /data/volume-state; /bin/busybox sync",
        )
        assert values() == "private-v2\nvolume-v2\n"
        session.stop_daemon()
        controller_before = digest(state / "controller.db")
        if args.inventory:
            active = inspect_node(expected=1)
            assert not active["quiescent"] and any(
                item["kind"] == "process" for item in active["blockers"]
            ), active
            assert digest(state / "controller.db") == controller_before
            checked(
                "inventory_reports_live_execution_without_mutating_the_controller_database"
            )
            # Model a restored controller with the actual later worker journal
            # and owner receipts. This fixture contains metadata only; it is
            # never booted or used to attach any disk.
            stale = root / "stale-controller-inventory"
            stale.mkdir(mode=0o700)
            (stale / "daemon.lock").write_bytes(b"")
            (stale / "recovery.json").write_bytes(b"metadata-only inventory fixture")
            for database, source in (
                ("controller.db", backup),
                ("worker.db", state),
                ("images.db", state),
            ):
                for path in source.glob(database + "*"):
                    shutil.copy2(path, stale / path.name)
            for category in ("disk-leases", "preparations", "management", "publishers"):
                if (state / category).exists():
                    shutil.copytree(state / category, stale / category)
            for directory in (state / "volumes").iterdir():
                target = stale / "volumes" / directory.name
                target.mkdir(parents=True)
                for path in directory.glob("*.json"):
                    shutil.copy2(path, target / path.name)
            diverged = inspect_node(stale, expected=1)
            assert diverged["fenced"] and any(
                item["kind"] == "unrecognized_attempt"
                and item["attempt"] == newer["attempt"]
                for item in diverged["blockers"]
            ), diverged
            status = json.loads(
                (state / "attempts" / newer["attempt"] / "status.json").read_bytes()
            )
            assert status["vmm"]["kind"] == "running" and process(
                status["vmm"]["process"]
            )
            assert (
                stale / "recovery.json"
            ).read_bytes() == b"metadata-only inventory fixture"
            checked(
                "inventory_detects_an_older_controller_with_a_later_real_worker_without_stopping_it_or_clearing_its_fence"
            )

        try:
            with recovery():
                raise AssertionError("live execution was accepted")
        except RuntimeError as error:
            assert "surviving execution prevents restoration" in str(error), error
        assert digest(state / "controller.db") == controller_before
        assert files(backup) == source_files
        checked(
            "restore_precondition_refuses_later_live_execution_without_changing_database_or_snapshot"
        )
        session.start()
        adopted = remember()
        assert adopted["attempt"] == newer["attempt"]
        assert values() == "private-v2\nvolume-v2\n"
        stop()
        checked("controller_adopts_the_later_vm_before_explicit_termination")
        with recovery():
            with (state / "recovery.json").open("x") as marker:
                json.dump({"schema_version": 1, "reason": "cold_restore"}, marker)
                marker.flush()
                os.fsync(marker.fileno())
            sync_tree(state)
        healthy_database = digest(state / "controller.db")
        if args.inventory:
            fenced = inspect_node()
            assert fenced["quiescent"] and fenced["fenced"], fenced
            checked("a_quiescent_inventory_preserves_the_durable_fence")

        try:
            session.start()
        except RuntimeError:
            assert "state recovery is incomplete" in session.daemon_logs[-1].read_text()
        else:
            session.stop_daemon()
            raise AssertionError("daemon ignored the durable recovery fence")
        assert digest(state / "controller.db") == healthy_database
        checked("durable_recovery_fence_blocks_startup_with_valid_database")
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                """
import fcntl, os, pathlib, sys
state = pathlib.Path(sys.argv[1])
with (state / 'daemon.lock').open('r+b') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert (state / 'recovery.json').is_file()
    with (state / 'controller.db').open('wb') as database:
        database.write(b'interrupted restore: incomplete database')
        database.flush()
        os.fsync(database.fileno())
    print('RESTORE_HELD', flush=True)
    sys.stdin.read(1)
""",
                str(state),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        recovery_children.append(child)
        ticks = int(
            Path(f"/proc/{child.pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
        )
        identities[child.pid, ticks] = {"pid": child.pid, "start_ticks": ticks}
        assert select.select([child.stdout], [], [], 20)[0], (
            "restore helper did not reach its checkpoint"
        )
        assert child.stdout.readline() == "RESTORE_HELD\n"
        child.kill()
        child.communicate(timeout=5)
        assert child.returncode == -9
        report["interrupted_restore_process"] = identities[child.pid, ticks]
        # SIGKILL released the helper's lock; the durable fence still blocks
        # startup before the partially replaced database can be opened.
        try:
            session.start()
        except RuntimeError:
            assert "state recovery is incomplete" in session.daemon_logs[-1].read_text()
        else:
            session.stop_daemon()
            raise AssertionError("daemon ignored the durable recovery fence")
        assert (
            state / "controller.db"
        ).read_bytes() == b"interrupted restore: incomplete database"
        checked(
            "durable_recovery_fence_blocks_startup_after_restore_process_loss_before_database_open"
        )
        with recovery() as lock:
            lock_inode = os.fstat(lock.fileno()).st_ino
            # Preserve the inode that excludes daemon startup throughout restore.
            for path in state.iterdir():
                if path.name in {"daemon.lock", "recovery.json"}:
                    continue
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink()
            shutil.copytree(backup, state, dirs_exist_ok=True)
            sync_tree(state)
            assert (state / "daemon.lock").stat().st_ino == lock_inode
            assert files(state) == source_files
            (state / "recovery.json").unlink()
            directory = os.open(state, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        checked("whole_state_restore_preserves_lock_inode_and_exact_snapshot_bytes")
        session.start()
        restored = session.inspect("database")
        assert (
            restored["id"] == original["id"]
            and restored["attempt"] == original["attempt"]
        )
        assert restored["observed"]["kind"] == "stopped", restored
        session.command(*launch)
        assert session.inspect("database")["attempt"] == original["attempt"]
        checked("restored_creation_receipt_replays_without_launching_another_attempt")
        session.command("start", "database")
        recovered = remember()
        assert (
            recovered["id"] == original["id"]
            and recovered["attempt"] != original["attempt"]
        )
        assert values() == "private-v1\nvolume-v1\n"
        assert (
            json.loads(session.command("volume", "inspect", "database"))["volume"]["id"]
            == volume["id"]
        )
        checked(
            "restored_immutable_images_boot_with_original_instance_and_volume_contents"
        )
        report["restored_instance"] = recovered
        session.command("stop", "database")
        session.command("rm", "database")
        session.command("volume", "rm", "database")
        session.command("image", "prune", "--all", "--json")
        clean = True
    except Exception:  # noqa: BLE001 - retain failed exercise evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in recovery_children:
                if child.poll() is None:
                    child.kill()
                    child.communicate(timeout=5)
            if session.daemon is not None and session.daemon.poll() is None:
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
            session.stop_daemon()
            for record in observer.stop():
                identities[record["pid"], record["start_ticks"]] = record
            assert not any(process(record) for record in identities.values())
        except Exception:  # noqa: BLE001 - cleanup failure fails the exercise
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        report.update(
            result="diagnostic_pass" if clean else "failed",
            observed_processes=list(identities.values()),
        )
        if clean:
            shutil.rmtree(root)
            report["state_root"] = None
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    if not clean:
        print(report.get("error", report.get("cleanup_error")), file=sys.stderr)
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
