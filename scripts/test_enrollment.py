#!/usr/bin/env python3
"""Promote a live standalone node and exercise CLI enrollment over real TLS."""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import time
import traceback
from pathlib import Path

import scratch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from guest_images import digest
from node_observer import NodeObserver
from release_bundle import unpack

REPO = Path(__file__).resolve().parent.parent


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
    root = Path(scratch.mkdtemp(prefix="cell-ce-", default_dir="/var/tmp"))
    node, old, state = root / "node", root / "old", root / "s"
    unpack(args.archive.resolve(), node)
    unpack(args.older.resolve(), old)
    state.mkdir(mode=0o700)
    os.environ.update(
        PATH=str(node / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    session = CliSession(
        args.cell.resolve() if args.cell else node / "bin/cell",
        state,
        report_dir,
        True,
        node / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(session)
    registry = state / "cluster/registry.db"
    retained_registry = root / "retained-registry.db"
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(session.cell),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "actual_separate_machine": False,
        "scope": "one kernel, real CLI, TLS, KVM, and independent worker state",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def command(*argv, expected=0, binary=None):
        result = subprocess.run(
            [str(binary or session.cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
            env=session.environment,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def issue(name, role="worker", ttl=900):
        path = root / (name + ".json")
        result = session.execute(
            "cluster", "token", "--output", path, "--role", role, "--ttl-seconds", ttl
        )
        grant = json.loads(path.read_text())
        assert grant["token"] not in result.stdout + result.stderr
        assert path.stat().st_mode & 0o777 == 0o600
        return path

    def unchanged(original):
        current = session.inspect("retained")
        assert (
            current["id"] == original["id"]
            and current["attempt"] == original["attempt"]
        )
        value = json.loads(
            (state / "attempts" / original["attempt"] / "status.json").read_bytes()
        )
        assert value["vmm"]["process"] == report["original_vmm"] and process(
            report["original_vmm"]
        )
        assert (
            session.command("exec", "retained", "--", "/bin/cat", "/tmp/marker")
            == "retained\n"
        )
        assert (
            session.command("exec", "retained", "--", "/bin/cat", "/data/marker")
            == "volume-retained\n"
        )
        assert (
            json.loads(session.command("volume", "inspect", "retained-data"))["volume"][
                "id"
            ]
            == report["original_volume"]
        )

    def daemon_rejected(
        directory, binary=None, marker="standalone daemon startup is forbidden"
    ):
        result = command(
            "--socket",
            directory / "api.sock",
            "daemon",
            "--state-dir",
            directory,
            "--diagnostic-unjailed",
            "--guest-assets",
            node / "share/cell/guests/builder.json",
            expected=1,
            binary=binary,
        )
        assert marker in result.stderr, result.stderr
        assert not (directory / "controller.db").exists()

    try:
        session.start()
        original_node = json.loads(session.command("node", "inspect"))
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        report["original_volume"] = json.loads(
            session.command(
                "volume", "create", "retained-data", "--size", "32MiB", "--json"
            )
        )["id"]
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
            "--mount",
            "volume=retained-data,target=/data",
            "base",
            "--",
            "sleep",
            3600,
        )
        original = session.inspect("retained")
        session.command(
            "exec",
            "retained",
            "--",
            "/bin/sh",
            "-c",
            "printf 'retained\\n' > /tmp/marker",
        )
        session.command(
            "exec",
            "retained",
            "--",
            "/bin/sh",
            "-c",
            "printf 'volume-retained\\n' > /data/marker",
        )
        report["original_vmm"] = json.loads(
            (state / "attempts" / original["attempt"] / "status.json").read_bytes()
        )["vmm"]["process"]
        endpoint = f"127.0.0.1:{unused_port()}"
        info = json.loads(session.command("cluster", "init", "--endpoint", endpoint))
        assert info["controller_node"] == original_node["id"]
        assert (
            json.loads(session.command("cluster", "init", "--endpoint", endpoint))
            == info
        )
        assert json.loads(session.command("cluster", "inspect")) == info
        unchanged(original)
        checked(
            "promotion_and_repeated_bootstrap_preserve_the_standalone_node_and_live_vm_and_private_data"
        )
        grant = issue("worker")
        worker = root / "w"
        joined = json.loads(
            command(
                "node", "join", "--state-dir", worker, "--enrollment-file", grant
            ).stdout
        )
        assert joined["cluster"] == info["id"] and joined["role"] == "worker"
        assert joined["node"] != original_node["id"]
        assert (
            json.loads(command("node", "probe", "--state-dir", worker).stdout) == joined
        )
        assert (
            json.loads(
                command(
                    "node", "join", "--state-dir", worker, "--enrollment-file", grant
                ).stdout
            )
            == joined
        )
        report["member"] = joined
        checked(
            "private_single_use_file_enrolls_one_worker_and_repeated_join_reuses_its_certificate"
        )
        command(
            "node",
            "join",
            "--state-dir",
            root / "other",
            "--enrollment-file",
            grant,
            expected=1,
        )
        proxy = issue("proxy", role="proxy")
        command(
            "node",
            "join",
            "--state-dir",
            root / "wrong-role",
            "--enrollment-file",
            proxy,
            expected=1,
        )
        assert not (root / "wrong-role").exists()
        checked("consumed_token_and_wrong_role_cannot_enroll_another_worker")
        expired = issue("expired", ttl=1)
        expiry = json.loads(expired.read_text())["expires_at"]
        while time.time() < expiry:
            time.sleep(0.02)
        command(
            "node",
            "join",
            "--state-dir",
            root / "expired",
            "--enrollment-file",
            expired,
            expected=1,
        )
        checked("expired_enrollment_is_refused_without_creating_a_controller_identity")
        session.stop_daemon()
        before = digest(state / "controller.db")
        command(
            "node", "join", "--state-dir", state, "--enrollment-file", grant, expected=1
        )
        assert digest(state / "controller.db") == before
        session.start()
        unchanged(original)
        assert (
            json.loads(command("node", "probe", "--state-dir", worker).stdout) == joined
        )
        checked(
            "standalone_state_is_not_merged_and_controller_restart_retains_enrollment_and_execution"
        )
        daemon_rejected(worker)
        older_worker_format = json.loads((old / "release.json").read_text())[
            "state_versions"
        ]["worker"]
        legacy_marker = (
            "standalone daemon startup is forbidden"
            if older_worker_format >= 12
            else "unsupported worker database schema"
        )
        daemon_rejected(worker, binary=old / "bin/cell", marker=legacy_marker)
        membership = worker / "membership.json"
        saved = membership.read_bytes()
        membership.unlink()
        try:
            daemon_rejected(worker)
        finally:
            with os.fdopen(
                os.open(membership, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
            ) as file:
                file.write(saved)
                file.flush()
                os.fsync(file.fileno())
        checked(
            "worker_role_survives_credential_loss_and_old_and_new_standalone_daemons_are_fenced"
        )
        old_key = hashlib.sha256(json.loads(saved)["key"].encode()).hexdigest()
        rotated = json.loads(command("node", "renew", "--state-dir", worker).stdout)
        assert (
            rotated["node"] == joined["node"]
            and rotated["certificate_sha256"] != joined["certificate_sha256"]
        )
        assert (
            hashlib.sha256(
                json.loads(membership.read_text())["key"].encode()
            ).hexdigest()
            != old_key
        )
        assert (
            json.loads(command("node", "probe", "--state-dir", worker).stdout)
            == rotated
        )
        checked(
            "mtls_renewal_rotates_the_key_and_certificate_without_changing_node_identity"
        )
        session.command("cluster", "revoke", joined["node"])
        session.command("cluster", "revoke", joined["node"])
        command("node", "probe", "--state-dir", worker, expected=1)
        command("node", "renew", "--state-dir", worker, expected=1)
        command(
            "node",
            "join",
            "--state-dir",
            worker,
            "--enrollment-file",
            grant,
            expected=1,
        )
        session.crash_daemon()
        session.start()
        unchanged(original)
        command("node", "probe", "--state-dir", worker, expected=1)
        checked(
            "revocation_blocks_old_new_and_replayed_credentials_and_survives_controller_sigkill"
        )
        fresh_grant = root / "fresh.json"
        child = subprocess.Popen(
            [
                str(session.cell),
                "--socket",
                str(session.socket_path),
                "cluster",
                "token",
                "--output",
                str(fresh_grant),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        child.stdout.close()
        assert child.wait(timeout=30) in (0, 1)
        child.stderr.close()
        assert fresh_grant.is_file() and fresh_grant.stat().st_mode & 0o777 == 0o600
        checked("closed_output_does_not_remove_the_completed_private_enrollment_file")
        fresh = json.loads(
            command(
                "node",
                "join",
                "--state-dir",
                root / "fresh",
                "--enrollment-file",
                fresh_grant,
            ).stdout
        )
        assert fresh["node"] != joined["node"] and fresh["cluster"] == joined["cluster"]
        checked(
            "the_restarted_controller_can_enroll_a_fresh_worker_without_restoring_a_revoked_identity"
        )
        session.stop_daemon()
        registry.rename(retained_registry)
        try:
            session.start()
        except RuntimeError:
            assert "registry is missing" in session.daemon_logs[-1].read_text()
        else:
            raise AssertionError("missing accepted enrollment history was recreated")
        assert not registry.exists() and process(report["original_vmm"])
        retained_registry.rename(registry)
        session.start()
        unchanged(original)
        assert (
            json.loads(command("node", "probe", "--state-dir", root / "fresh").stdout)
            == fresh
        )
        checked(
            "lost_registry_blocks_startup_without_replacing_accepted_history_or_the_surviving_vm"
        )
        with sqlite3.connect(registry) as db:
            report["registered_nodes"] = db.execute(
                "SELECT count(*) FROM nodes"
            ).fetchone()[0]
            assert report["registered_nodes"] == 2
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve failed acceptance and teardown evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            if retained_registry.exists() and not registry.exists():
                retained_registry.rename(registry)
            if session.daemon is not None and session.daemon.poll() is not None:
                session.start()
            if session.daemon is not None:
                for instance in json.loads(session.command("ps", "--json")):
                    if instance["observed"]["kind"] != "removed":
                        session.command("stop", instance["id"])
                        session.command("rm", instance["id"])
                session.command("volume", "rm", "retained-data")
        except Exception:  # noqa: BLE001 - do not discard state if ownership is uncertain
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        report["processes"] = observer.stop()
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
