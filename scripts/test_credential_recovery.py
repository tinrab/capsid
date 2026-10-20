#!/usr/bin/env python3
"""Recover an actually expired worker certificate without replacing its live VM."""

import argparse
import datetime
import hashlib
import json
import os
import shutil
import sqlite3
import ssl
import subprocess
import tarfile
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-credential-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    cell = root / "cell"
    shutil.copyfile(args.cell.resolve() if args.cell else package / "bin/cell", cell)
    cell.chmod(0o700)
    older = root / "older-cell"
    with tarfile.open(args.older) as archive:
        manifest = json.load(archive.extractfile("release.json"))
        older.write_bytes(archive.extractfile("bin/cell").read())
    assert digest(older) == manifest["files"]["bin/cell"]["sha256"]
    older.chmod(0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        older, state, output, True, package / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "w", daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker)]
    agents = []
    original_membership = original_row = None
    node = None
    report = {
        "result": "failed",
        "checks": [],
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "cell_sha256": digest(cell),
        "cell_override": args.cell is not None,
        "driver_sha256": digest(Path(__file__)),
        "state_root": str(root),
        "actual_separate_machine": False,
        "scope": "one Linux kernel; actual expired X.509 certificate, protected administrator API, CLI, outbound mTLS, surviving Firecracker VM; diagnostic unjailed",
    }

    def command(*argv, expected=0):
        result = subprocess.run(
            [str(cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=40,
            check=False,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def private(path, value):
        path.write_text(json.dumps(value) + "\n")
        path.chmod(0o600)

    def wait(predicate, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.05)
        raise TimeoutError("expected credential-recovery state did not arrive")

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def stop_agent():
        if worker.daemon and worker.daemon.poll() is None:
            worker.daemon.terminate()
            worker.daemon.wait(timeout=40)

    def start_agent(expected=None, legacy=False):
        with (output / f"agent-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(older if legacy else cell),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        agents.append(child)
        worker.daemon = child
        if expected is not None:
            assert child.wait(timeout=30) == expected
            return child

        def online():
            assert child.poll() is None, "worker exited"
            path = worker.root / "agent-status.json"
            if not path.exists():
                return False
            record = json.loads(path.read_bytes())
            return (
                record
                if record["process"]["pid"] == child.pid
                and any(
                    item["id"] == node
                    and item["availability"] == "online"
                    and item["agent"] == record["agent"]
                    for item in json.loads(
                        session.command("cluster", "nodes", "--json")
                    )
                )
                else False
            )

        return wait(online)

    def openssl(*argv, expected=0):
        result = subprocess.run(
            ["openssl", *map(str, argv)], capture_output=True, timeout=20, check=False
        )
        assert result.returncode == expected, result.stderr.decode(errors="replace")
        return result

    try:
        session.start()
        info = json.loads(
            session.command(
                "cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}"
            )
        )
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        node = json.loads(
            command(
                "node", "join", "--state-dir", worker.root, "--enrollment-file", grant
            ).stdout
        )["node"]
        first_agent = start_agent(legacy=True)
        session.command(
            "run",
            "-d",
            "--node",
            node,
            "--name",
            "kept",
            "--prepared",
            REPO / "fixtures/hello/prepared.json",
            "--memory-mib",
            "128",
            "--writable-mib",
            "64",
            "--readiness-file",
            "/tmp/launches",
            "--",
            "/bin/busybox",
            "sh",
            "-c",
            "echo launch >> /tmp/launches; exec /bin/busybox sleep 3600",
        )
        session.command(
            "exec",
            "kept",
            "--",
            "/bin/busybox",
            "sh",
            "-c",
            "while ! test -s /tmp/launches; do /bin/busybox sleep 0.02; done; echo retained > /tmp/value",
        )
        original = session.inspect("kept")
        status_path = worker.root / "attempts" / original["attempt"] / "status.json"
        vmm = json.loads(status_path.read_bytes())["vmm"]["process"]
        disk = worker.root / "instances" / original["id"] / "private.ext4"
        inode = disk.stat().st_ino
        original_membership = json.loads((worker.root / "membership.json").read_bytes())
        registry_path = state / "cluster/registry.db"
        with sqlite3.connect(registry_path) as db:
            original_row = db.execute(
                "SELECT * FROM certificates WHERE hash=?",
                (original_membership["certificate"]["member"]["certificate_sha256"],),
            ).fetchone()
        rejected = root / "locked.json"
        command(
            "node",
            "recovery-request",
            "--state-dir",
            worker.root,
            "--output",
            rejected,
            expected=1,
        )
        assert not rejected.exists() and process(vmm)
        checked(
            "active_agent_lock_rejects_credential_changes_without_disturbing_the_application"
        )
        stop_agent()

        # Fault injection signs an expired leaf with this fixture's retained CA.
        # Keys stay private in the owned fixture directory and never enter reports.
        identity = json.loads((state / "cluster/identity.json").read_bytes())
        ca, ca_key, old_key = root / "ca.pem", root / "ca-key.pem", root / "old-key.pem"
        for path, value in (
            (ca, info["ca_certificate"]),
            (ca_key, identity["ca_key"]),
            (old_key, original_membership["key"]),
        ):
            path.write_text(value)
            path.chmod(0o600)
        csr, expired, extensions = (
            root / "expired.csr",
            root / "expired.pem",
            root / "extensions",
        )
        extensions.write_text(
            f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nsubjectAltName=URI:spiffe://cell/{info['id']}/worker/{node}\n"
        )
        openssl(
            "req", "-new", "-key", old_key, "-subj", "/CN=expired-worker", "-out", csr
        )
        past = datetime.datetime.now(datetime.UTC) - datetime.timedelta(minutes=3)
        end = past + datetime.timedelta(minutes=1)
        openssl(
            "x509",
            "-req",
            "-in",
            csr,
            "-CA",
            ca,
            "-CAkey",
            ca_key,
            "-set_serial",
            str(uuid.uuid4().int),
            "-not_before",
            past.strftime("%Y%m%d%H%M%SZ"),
            "-not_after",
            end.strftime("%Y%m%d%H%M%SZ"),
            "-extfile",
            extensions,
            "-out",
            expired,
        )
        openssl("x509", "-in", expired, "-noout", "-checkend", "0", expected=1)
        openssl(
            "verify",
            "-CAfile",
            ca,
            "-attime",
            str(int((past + datetime.timedelta(seconds=30)).timestamp())),
            expired,
        )
        der = ssl.PEM_cert_to_DER_cert(expired.read_text())
        expired_member = json.loads(json.dumps(original_membership))
        expired_member["certificate"]["certificate"] = expired.read_text()
        expired_member["certificate"]["member"].update(
            certificate_sha256=hashlib.sha256(der).hexdigest(),
            expires_at=int(end.timestamp()),
        )
        cert = expired_member["certificate"]
        private(worker.root / "membership.json", expired_member)
        with sqlite3.connect(registry_path) as db:
            db.execute("DELETE FROM certificates WHERE node=?", (node,))
            db.execute(
                "INSERT INTO certificates VALUES(?,?,?,?,?,?)",
                (
                    cert["member"]["certificate_sha256"],
                    node,
                    "fixture:expired",
                    original_row[3],
                    cert["member"]["expires_at"],
                    json.dumps(cert),
                ),
            )
        command("node", "probe", "--state-dir", worker.root, expected=1)
        command("node", "renew", "--state-dir", worker.root, expected=1)
        start_agent(expected=1)
        assert process(vmm) and disk.stat().st_ino == inode
        checked(
            "genuinely_expired_x509_credentials_cannot_probe_renew_or_connect_while_the_original_vm_survives"
        )

        request, duplicate, certificate, replay = [
            root / name
            for name in (
                "request.json",
                "duplicate.json",
                "certificate.json",
                "replay.json",
            )
        ]
        journal_hash = digest(worker.root / "worker.db")
        command(
            "node", "recovery-request", "--state-dir", worker.root, "--output", request
        )
        command(
            "node",
            "recovery-request",
            "--state-dir",
            worker.root,
            "--output",
            duplicate,
        )
        assert request.read_bytes() == duplicate.read_bytes()
        assert "PRIVATE KEY" not in request.read_text()
        assert (request.stat().st_mode & 0o777) == 0o600
        start_agent(expected=1)
        command("node", "renew", "--state-dir", worker.root, expected=1)
        assert digest(worker.root / "worker.db") == journal_hash
        session.stop_daemon()
        session.cell = cell
        session.start()
        with sqlite3.connect(registry_path) as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert process(vmm) and disk.stat().st_ino == inode
        checked(
            "controller_upgrade_migrates_the_existing_registry_without_replacing_node_or_vm"
        )
        session.execute(
            "cluster",
            "recover",
            uuid.uuid4(),
            "--request",
            request,
            "--output",
            root / "wrong.json",
            expected=1,
        )
        assert not (root / "wrong.json").exists()
        checked(
            "public_request_retries_retain_one_private_key_and_cannot_target_another_worker_or_change_execution_history"
        )

        # Reject an occupied output path before retiring any credential.
        session.execute(
            "cluster",
            "recover",
            node,
            "--request",
            request,
            "--output",
            request,
            expected=1,
        )
        with sqlite3.connect(registry_path) as db:
            assert (
                db.execute("SELECT count(*) FROM credential_recoveries").fetchone()[0]
                == 0
            )
        session.command(
            "cluster", "recover", node, "--request", request, "--output", certificate
        )
        pending = digest(worker.root / "recovery.pending.json")
        # Simulate a lost administrator reply and an actual controller crash.
        session.daemon.kill()
        session.daemon.wait(timeout=10)
        session.start()
        session.command(
            "cluster", "recover", node, "--request", request, "--output", replay
        )
        assert certificate.read_bytes() == replay.read_bytes()
        assert digest(worker.root / "recovery.pending.json") == pending
        assert process(vmm) and disk.stat().st_ino == inode
        checked(
            "controller_sigkill_preserves_the_same_issued_recovery_receipt_and_the_live_worker_vm"
        )

        malformed = json.loads(certificate.read_bytes())
        malformed["certificate"]["certificate"] = original_membership["certificate"][
            "certificate"
        ]
        wrong = root / "wrong-key.json"
        private(wrong, malformed)
        before = digest(worker.root / "membership.json")
        command(
            "node",
            "recover",
            "--state-dir",
            worker.root,
            "--certificate",
            wrong,
            expected=1,
        )
        assert digest(worker.root / "membership.json") == before
        actual = json.loads(
            command(
                "node",
                "recover",
                "--state-dir",
                worker.root,
                "--certificate",
                certificate,
            ).stdout
        )
        repeated = json.loads(
            command(
                "node", "recover", "--state-dir", worker.root, "--certificate", replay
            ).stdout
        )
        assert actual == repeated and actual["node"] == node
        assert digest(worker.root / "worker.db") == journal_hash
        assert not (worker.root / "recovery.pending.json").exists()
        assert not (worker.root / "renewal.pending.json").exists()
        assert (
            json.loads((worker.root / "membership.json").read_bytes())["key"]
            != original_membership["key"]
        )
        checked(
            "wrong_key_response_cannot_replace_membership_and_verified_installation_replays_without_changing_the_journal"
        )

        next_agent = start_agent()
        assert next_agent["agent"]["generation"] > first_agent["agent"]["generation"]
        after = session.inspect("kept")
        assert (
            after["attempt"] == original["attempt"]
            and after["spec"] == original["spec"]
        )
        assert process(vmm) and disk.stat().st_ino == inode
        assert (
            session.command(
                "exec", "kept", "--", "/bin/busybox", "cat", "/tmp/value"
            ).strip()
            == "retained"
        )
        assert session.command(
            "exec", "kept", "--", "/bin/busybox", "cat", "/tmp/launches"
        ).splitlines() == ["launch"]
        checked(
            "recovered_agent_reconnects_with_a_new_generation_and_the_original_vm_disk_and_application_state"
        )
        session.command("stop", "kept")
        session.command("rm", "kept")
        assert not disk.exists() and not process(vmm)
        checked(
            "normal_remote_stop_and_removal_collect_the_original_disk_after_credential_recovery"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve native evidence
        report["error"] = traceback.format_exc()
    finally:
        try:
            stop_agent()
            if (
                node is not None
                and session.daemon is not None
                and session.daemon.poll() is None
            ):
                # Restore the fixture's original credential only for owned failure cleanup.
                if report["result"] != "pass" and original_membership is not None:
                    private(worker.root / "membership.json", original_membership)
                    for name in ("recovery.pending.json", "renewal.pending.json"):
                        (worker.root / name).unlink(missing_ok=True)
                    with sqlite3.connect(state / "cluster/registry.db") as db:
                        db.execute(
                            "INSERT OR REPLACE INTO certificates VALUES(?,?,?,?,?,?)",
                            original_row,
                        )
                start_agent()
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
                stop_agent()
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=40)
            session.stop_daemon()
            report["processes"] = [
                record for observer in observers for record in observer.stop()
            ]
            assert all(not process(record) for record in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain uncertain owned execution
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "failed")))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
