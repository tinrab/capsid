#!/usr/bin/env python3
"""Exercise live remote file copy, durable upload receipts, and bounded transport failures."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import tarfile
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_driver import command as driver_command
from acceptance_driver import start_worker
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession, UnixHTTP
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack
from test_copy import RawCopy, file_tree, send_tree

REPO = Path(__file__).resolve().parent.parent
LOOP = "while :; do /bin/busybox sleep 0.2; done"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-rc-", default_dir="/var/tmp"))
    node = root / "node"
    unpack(args.archive.resolve(), node)
    with tarfile.open(args.older) as archive:
        manifest = json.load(archive.extractfile("release.json"))
        older = root / "old-cell"
        older.write_bytes(archive.extractfile("bin/cell").read())
    assert digest(older) == manifest["files"]["bin/cell"]["sha256"]
    older.chmod(0o700)
    cell = node / "bin/cell"
    if args.cell:
        cell = root / "candidate-cell"
        shutil.copyfile(args.cell.resolve(), cell)
        cell.chmod(0o700)
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        cell, state, report_dir, True, node / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "w", daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker)]
    agents, connections = [], []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "one Linux kernel; enrolled outbound mTLS channels; real Firecracker running-instance file copy and retained upload identities; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=45):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected attachment state did not arrive")

    def run(binary, *arguments):
        return driver_command(
            binary, *arguments, timeout=45, env=session.environment
        ).stdout

    def start_agent(legacy=False):
        return start_worker(
            older if legacy else cell,
            worker,
            report_dir,
            agents,
            node_id,
            session,
            wait,
        )

    def inspect():
        return json.loads(session.command("inspect", "remote"))

    def snapshot(attempt):
        return json.loads(
            (worker.root / "attempts" / attempt / "status.json").read_bytes()
        )

    def api(method, path, body=None):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def count_bindings():
        with sqlite3.connect(
            f"file:{state / 'controller.db'}?mode=ro", uri=True
        ) as database:
            return database.execute("SELECT count(*) FROM copy_requests").fetchone()[0]

    def cp(source, destination, request=None, attempt=None, expected=0):
        result = session.execute(
            "cp",
            source,
            destination,
            "--json",
            *(["--request-id", request] if request else []),
            *(["--attempt", attempt] if attempt else []),
            expected=expected,
        )
        return json.loads(result.stdout) if expected == 0 else result

    def download(path, name):
        output = root / name
        cp(f"remote:{path}", output)
        return output.read_bytes()

    def start_instance():
        session.command(
            "run",
            "-d",
            "--node",
            node_id,
            "--name",
            "remote",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            "base",
            "--",
            "-c",
            LOOP,
        )
        return wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )

    def raw(request, action, attempt):
        connection = RawCopy(
            session, request, action, target="remote", expected_attempt=attempt
        )
        connections.append(connection)
        return connection

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        node_id = json.loads(
            run(
                older,
                "node",
                "join",
                "--state-dir",
                worker.root,
                "--enrollment-file",
                grant,
            )
        )["node"]
        agent = start_agent(legacy=True)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        instance = start_instance()
        attempt = instance["attempt"]
        owned = snapshot(attempt)["vmm"]["process"]
        private = worker.root / "instances" / instance["id"] / "private.ext4"
        inode = private.stat().st_ino
        source = root / "source.bin"
        source.write_bytes(bytes(range(256)) * 16384)
        rejected = cp(source, "remote:/tmp/large.bin", expected=1)
        assert "remote_copy_version" in rejected.stderr and count_bindings() == 0
        assert (
            session.command(
                "exec", "remote", "--", "/bin/busybox", "echo", "legacy-attachments"
            ).strip()
            == "legacy-attachments"
        )
        checked(
            "preceding_attachment_agent_rejects_copy_before_binding_an_upload_while_exec_and_vm_execution_continue"
        )

        agent.terminate()
        agent.wait(timeout=15)
        agent = start_agent()
        cp(source, "remote:/tmp/large.bin")
        assert download("/tmp/large.bin", "download.bin") == source.read_bytes()
        assert process(owned) and private.stat().st_ino == inode
        checked(
            "agent_upgrade_preserves_the_vm_and_disk_and_round_trips_four_megabytes_of_binary_data_through_the_real_cli"
        )

        tree = root / "tree"
        tree.mkdir()
        (tree / "nested").mkdir()
        (tree / "nested/blob").write_bytes(b"nested\x00\xff")
        (tree / "nested/blob").chmod(0o640)
        os.symlink("nested/blob", tree / "link")
        raw_name = os.fsencode(tree) + b"/raw-\xff"
        descriptor = os.open(raw_name, os.O_WRONLY | os.O_CREAT, 0o600)
        os.write(descriptor, b"raw filename")
        os.close(descriptor)
        cp(tree, "remote:/tmp/tree")
        copied = root / "copied-tree"
        cp("remote:/tmp/tree", copied)
        assert (copied / "nested/blob").read_bytes() == b"nested\x00\xff"
        assert (copied / "nested/blob").stat().st_mode & 0o777 == 0o640
        assert os.readlink(copied / "link") == "nested/blob"
        assert (
            Path(os.fsdecode(os.fsencode(copied) + b"/raw-\xff")).read_bytes()
            == b"raw filename"
        )
        checked(
            "remote_directory_copy_preserves_nested_binary_files_safe_modes_symlink_text_and_non_utf8_names"
        )

        original = root / "original"
        newer = root / "newer"
        original.write_bytes(b"original contents\n")
        newer.write_bytes(b"newer contents\n")
        request = str(uuid.uuid4())
        receipt = cp(original, "remote:/tmp/bound", request=request)
        cp(newer, "remote:/tmp/bound")
        assert cp(original, "remote:/tmp/bound", request=request) == receipt
        assert download("/tmp/bound", "bound-1") == newer.read_bytes()
        assert (
            "409" in cp(newer, "remote:/tmp/bound", request=request, expected=1).stderr
        )
        checked(
            "upload_receipt_replay_does_not_overwrite_newer_files_and_changed_inputs_cannot_reuse_the_original_identity"
        )

        session.crash_daemon()
        for name in ("controller.db", "controller.db-wal", "controller.db-shm"):
            (state / name).unlink(missing_ok=True)
        assert process(owned)
        session.start()
        wait(
            lambda: any(
                n["id"] == node_id and n["availability"] == "online"
                for n in json.loads(session.command("cluster", "nodes", "--json"))
            )
        )
        assert cp(original, "remote:/tmp/bound", request=request) == receipt
        assert download("/tmp/bound", "bound-2") == newer.read_bytes()
        assert process(owned) and private.stat().st_ino == inode
        checked(
            "accepted_history_rebuild_preserves_upload_target_bindings_and_private_disk_receipts_without_repeating_publication"
        )

        incoming = root / "incoming.bin"
        incoming.write_bytes(bytes(range(256)) * 7)
        tree, identity = file_tree(incoming, incoming.read_bytes())
        damaged = str(uuid.uuid4())
        connection = raw(
            damaged,
            {"kind": "upload", "path": list(b"/tmp/bound"), "identity": identity},
            attempt,
        )
        assert connection.status == 101
        send_tree(connection, tree, identity, incoming.read_bytes(), corrupt=True)
        assert connection.response()["kind"] == "rejected"
        connection.close()
        assert download("/tmp/bound", "bound-3") == newer.read_bytes()
        cp(incoming, "remote:/tmp/bound", request=damaged)
        assert download("/tmp/bound", "bound-4") == incoming.read_bytes()
        interrupted = str(uuid.uuid4())
        connection = raw(
            interrupted,
            {"kind": "upload", "path": list(b"/tmp/bound"), "identity": identity},
            attempt,
        )
        assert connection.status == 101
        connection.send(
            {
                "kind": "header",
                "version": 1,
                "name": tree["name"],
                "contents": False,
                "count": 1,
                "identity": identity,
            }
        )
        connection.close()
        wait(
            lambda: (
                api("GET", "/v1/health")[1]["remote_attachment_channels"]["active"] == 0
            )
        )
        assert download("/tmp/bound", "bound-5") == incoming.read_bytes()
        cp(incoming, "remote:/tmp/bound", request=interrupted)
        checked(
            "corrupt_and_interrupted_uploads_leave_the_destination_intact_and_can_retry_only_their_original_receiving_identity"
        )

        slow = [
            raw(
                str(uuid.uuid4()),
                {"kind": "download", "path": list(b"/tmp/large.bin")},
                attempt,
            )
            for _ in range(2)
        ]
        assert all(connection.status == 101 for connection in slow)
        overflow = raw(
            str(uuid.uuid4()),
            {"kind": "download", "path": list(b"/tmp/large.bin")},
            attempt,
        )
        assert overflow.status == 503
        started = time.monotonic()
        session.command("stop", "remote")
        assert not process(owned) and time.monotonic() - started < 15
        for connection in [*slow, overflow]:
            connection.close()
        cp(original, "remote:/tmp/cold")
        assert download("/tmp/cold", "cold-round-trip") == original.read_bytes()
        assert not list((state / "management").glob("*/job.json"))
        checked(
            "two_backpressured_copy_bodies_cannot_block_stop_and_stopped_remote_copy_round_trips_without_a_controller_helper"
        )

        session.command("start", "remote")
        replacement = wait(
            lambda: (
                value if (value := inspect())["observed"]["kind"] == "running" else None
            )
        )
        assert replacement["attempt"] != attempt and private.stat().st_ino == inode
        before = count_bindings()
        assert (
            "409"
            in cp(
                original, "remote:/tmp/never-written", attempt=attempt, expected=1
            ).stderr
        )
        assert count_bindings() == before
        assert cp(original, "remote:/tmp/bound", request=request) == receipt
        assert download("/tmp/bound", "bound-6") == incoming.read_bytes()
        checked(
            "boot_preconditions_reject_stale_transfers_while_confirmed_instance_upload_receipts_survive_retained_restart"
        )

        old_id = instance["id"]
        session.command("stop", "remote")
        session.command("rm", "remote")
        wait(lambda: not private.exists())
        instance = start_instance()
        assert instance["id"] != old_id
        assert (
            "409"
            in cp(original, "remote:/tmp/bound", request=request, expected=1).stderr
        )
        session.command("exec", "remote", "--", "/bin/sh", "-c", "test ! -e /tmp/bound")
        cp(source, "remote:/tmp/large.bin")
        assert not (worker.root / "controller.db").exists()
        checked(
            "name_reuse_cannot_redirect_an_old_upload_into_a_new_instance_and_worker_execution_remains_controller_database_free"
        )

        connection = raw(
            str(uuid.uuid4()),
            {"kind": "download", "path": list(b"/tmp/large.bin")},
            instance["attempt"],
        )
        assert connection.status == 101
        revocable = snapshot(instance["attempt"])["vmm"]["process"]
        agent.send_signal(signal.SIGSTOP)
        try:
            session.command("cluster", "revoke", node_id)
            connection.socket.settimeout(8)
            while connection.socket.recv(65536):
                pass
            wait(
                lambda: (
                    api("GET", "/v1/health")[1]["remote_attachment_channels"]["active"]
                    == 0
                ),
                timeout=5,
            )
        finally:
            if agent.poll() is None:
                agent.send_signal(signal.SIGCONT)
        assert process(revocable) and session.health()
        checked(
            "revocation_reclaims_a_stalled_transfer_without_peer_cooperation_or_vm_termination"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain actual failure and owned execution evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            for connection in connections:
                connection.close()
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            for path in (worker.root / "attempts").glob("*/status.json"):
                saved = json.loads(path.read_bytes())
                if saved.get("vmm", {}).get("kind") == "running" and process(
                    saved["vmm"]["process"]
                ):
                    os.kill(saved["vmm"]["process"]["pid"], signal.SIGTERM)
            wait(
                lambda: all(
                    not process(json.loads(p.read_bytes())["supervisor"])
                    for p in (worker.root / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
            session.stop_daemon()
            report["processes"] = [p for observer in observers for p in observer.stop()]
            assert all(not process(p) for p in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain ownership for inspection
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
