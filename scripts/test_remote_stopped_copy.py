#!/usr/bin/env python3
"""Exercise stopped enrolled-worker copy through the real CLI and outbound mTLS."""

import argparse
import http.client
import json
import os
import shutil
import signal
import sqlite3
import ssl
import subprocess
import sys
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
from test_copy import RawCopy, file_tree, send_tree

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument(
        "--older",
        type=Path,
        help="genuine preceding copy-capable archive without management support",
    )
    parser.add_argument("--cell", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    report_dir = args.report_dir.resolve()
    report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, report_dir / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-remote-stopped-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    older = package / "bin/cell"
    if args.older:
        with tarfile.open(args.older) as archive:
            manifest = json.load(archive.extractfile("release.json"))
            older = root / "preceding-cell"
            older.write_bytes(archive.extractfile("bin/cell").read())
        assert digest(older) == manifest["files"]["bin/cell"]["sha256"]
        older.chmod(0o700)
    selected = root / "cell"
    shutil.copyfile(
        args.cell.resolve() if args.cell else package / "bin/cell", selected
    )
    selected.chmod(0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        selected, state, report_dir, True, package / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "w", daemon=None)
    observers = [NodeObserver(session), NodeObserver(worker)]
    agents, connections = [], []
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older or args.archive),
        "cell_sha256": digest(selected),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "actual_separate_machine": False,
        "scope": "one Linux kernel; real CLI, outbound mTLS, management variant download and Firecracker helpers; diagnostic unjailed",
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
            time.sleep(0.05)
        raise TimeoutError("expected stopped-copy state did not arrive")

    def rows(path, table):
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
            return [
                json.loads(row[0]) for row in db.execute(f"SELECT record FROM {table}")
            ]

    def grants():
        return rows(state / "controller.db", "remote_management")

    def idle():
        return all(
            lease["state"]["kind"] == "released" for lease in grants()
        ) and not list((worker.root / "management").glob("*/job.json"))

    def start_agent(legacy=False):
        with (report_dir / f"agent-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(older if legacy else selected),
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

        def online():
            assert child.poll() is None, "worker exited"
            status = worker.root / "agent-status.json"
            if not status.exists():
                return False
            record = json.loads(status.read_bytes())
            return record["process"]["pid"] == child.pid and any(
                node["id"] == node_id
                and node["availability"] == "online"
                and node["agent"] == record["agent"]
                for node in json.loads(session.command("cluster", "nodes", "--json"))
            )

        wait(online)
        return child

    def cp(source, destination, request=None, expected=0):
        result = session.execute(
            "cp",
            source,
            destination,
            "--json",
            *(["--request-id", request] if request else []),
            expected=expected,
        )
        return json.loads(result.stdout) if expected == 0 else result

    def download(path, name):
        output = root / name
        cp(f"cold:{path}", output)
        return output.read_bytes()

    def snapshot(attempt):
        return json.loads(
            (worker.root / "attempts" / attempt / "status.json").read_bytes()
        )

    def helper(request):
        for path in (worker.root / "management").glob("*/job.json"):
            job = json.loads(path.read_bytes())
            if job["request"] == request:
                status = (
                    worker.root / "attempts" / job["config"]["attempt"] / "status.json"
                )
                if (
                    status.exists()
                    and json.loads(status.read_bytes())["observed"]["kind"] == "running"
                ):
                    return job, json.loads(status.read_bytes())
        return None

    def raw(request, action):
        connection = RawCopy(
            session,
            request,
            action,
            target="cold",
            expected_attempt=original["attempt"],
        )
        connections.append(connection)
        assert connection.status == 101, connection.status
        return connection

    def artifact(body):
        member = json.loads((worker.root / "membership.json").read_bytes())
        context = ssl.create_default_context(cadata=member["cluster"]["ca_certificate"])
        certificate, key = root / "certificate.pem", root / "key.pem"
        certificate.write_text(member["certificate"]["certificate"])
        key.write_text(member["key"])
        certificate.chmod(0o600)
        key.chmod(0o600)
        context.load_cert_chain(certificate, key)
        host, port = member["cluster"]["endpoint"].rsplit(":", 1)
        connection = http.client.HTTPSConnection(
            host, int(port), context=context, timeout=10
        )
        try:
            connection.request(
                "POST",
                "/worker/v1/artifact",
                json.dumps(body),
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    try:
        session.start()
        session.command("cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}")
        grant = root / "grant.json"
        session.command("cluster", "token", "--output", grant)
        joined = subprocess.run(
            [
                str(older),
                "node",
                "join",
                "--state-dir",
                str(worker.root),
                "--enrollment-file",
                str(grant),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        node_id = json.loads(joined.stdout)["node"]
        agent = start_agent(legacy=True)
        session.command(
            "run",
            "-d",
            "--node",
            node_id,
            "--name",
            "cold",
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
            "cold",
            "--",
            "/bin/busybox",
            "sh",
            "-c",
            "while ! test -s /tmp/launches; do /bin/busybox sleep 0.02; done",
        )
        session.command("stop", "cold")
        original = session.inspect("cold")
        wait(
            lambda: (
                snapshot(original["attempt"])["vmm"]["kind"] == "exited"
                and not process(snapshot(original["attempt"])["supervisor"])
            )
        )
        private = worker.root / "instances" / original["id"] / "private.ext4"
        inode = private.stat().st_ino
        source = root / "source"
        source.write_bytes(bytes(range(256)) * 4096)
        rejected = cp(source, "cold:/tmp/copied", expected=1)
        assert "management_version" in rejected.stderr and not grants()
        with sqlite3.connect(state / "controller.db") as db:
            assert db.execute("SELECT count(*) FROM copy_requests").fetchone()[0] == 0
        checked(
            "preceding_copy_agent_rejects_stopped_copy_before_binding_or_launching_a_helper"
        )
        agent.terminate()
        agent.wait(timeout=15)
        agent = start_agent()

        request = str(uuid.uuid4())
        receipt = cp(source, "cold:/tmp/copied", request=request)
        assert download("/tmp/copied", "round-trip") == source.read_bytes()
        wait(idle)
        current = session.inspect("cold")
        assert (
            current["attempt"] == original["attempt"]
            and current["observed"] == original["observed"]
            and current["spec"] == original["spec"]
            and private.stat().st_ino == inode
        )
        variant = next(
            lease["intent"]["runtime_image"]
            for lease in grants()
            if lease["intent"]["request"] == request
        )
        assert variant != original["spec"]["image"]
        assert (worker.root / "images" / variant / "prepared.json").is_file()
        assert (
            not list((state / "management").glob("*/job.json"))
            and not (worker.root / "controller.db").exists()
        )
        checked(
            "real_cli_round_trips_a_stopped_legacy_runtime_after_grant_scoped_management_variant_download"
        )

        newer = root / "newer"
        newer.write_bytes(b"newer bytes")
        cp(newer, "cold:/tmp/copied")
        wait(idle)
        count = len(grants())
        assert (
            cp(source, "cold:/tmp/copied", request=request) == receipt
            and len(grants()) == count
        )
        assert download("/tmp/copied", "newer-read") == newer.read_bytes()
        assert (
            "409" in cp(newer, "cold:/tmp/copied", request=request, expected=1).stderr
        )
        checked(
            "cached_stopped_upload_receipt_does_not_boot_another_helper_or_overwrite_a_later_upload"
        )

        wait(idle)
        session.crash_daemon()
        for suffix in ("", "-wal", "-shm"):
            (state / f"controller.db{suffix}").unlink(missing_ok=True)
        session.start()
        assert cp(source, "cold:/tmp/copied", request=request) == receipt
        wait(
            lambda: any(
                node["id"] == node_id and node["availability"] == "online"
                for node in json.loads(session.command("cluster", "nodes", "--json"))
            )
        )
        assert download("/tmp/copied", "recovered-read") == newer.read_bytes()
        wait(idle)
        checked(
            "controller_reconstruction_preserves_stopped_copy_bindings_and_verified_receipts"
        )

        partial = root / "partial"
        partial.write_bytes(b"publication requires a complete verified snapshot")
        tree, identity = file_tree(partial, partial.read_bytes())
        corrupt = raw(
            str(uuid.uuid4()),
            {"kind": "upload", "path": list(b"/tmp/copied"), "identity": identity},
        )
        send_tree(corrupt, tree, identity, partial.read_bytes(), corrupt=True)
        assert corrupt.response()["kind"] == "rejected"
        corrupt.close()
        connections.remove(corrupt)
        wait(idle)
        assert download("/tmp/copied", "after-corrupt") == newer.read_bytes()
        wait(idle)
        pending = str(uuid.uuid4())
        interrupted = raw(
            pending,
            {"kind": "upload", "path": list(b"/tmp/copied"), "identity": identity},
        )
        wait(lambda: helper(pending))
        interrupted.send(
            {
                "kind": "header",
                "version": 1,
                "name": tree["name"],
                "contents": False,
                "count": 1,
                "identity": identity,
            }
        )
        interrupted.close()
        connections.remove(interrupted)
        wait(idle)
        assert download("/tmp/copied", "after-incomplete") == newer.read_bytes()
        wait(idle)
        cp(partial, "cold:/tmp/copied", request=pending)
        assert download("/tmp/copied", "retried-incomplete") == partial.read_bytes()
        cp(newer, "cold:/tmp/copied")
        wait(idle)
        checked(
            "corrupt_and_incomplete_stopped_uploads_preserve_data_and_the_original_receiving_identity_can_retry"
        )

        pending = str(uuid.uuid4())
        connection = raw(
            pending,
            {"kind": "upload", "path": list(b"/tmp/never"), "identity": identity},
        )
        _job, status = wait(lambda: helper(pending))
        session.crash_daemon()
        connection.close()
        connections.remove(connection)
        session.start()
        wait(
            lambda: any(
                node["id"] == node_id and node["availability"] == "online"
                for node in json.loads(session.command("cluster", "nodes", "--json"))
            )
        )
        wait(idle)
        assert not process(status["vmm"]["process"])
        assert (
            download("/tmp/copied", "after-inflight-controller-loss")
            == newer.read_bytes()
        )
        wait(idle)
        checked(
            "controller_sigkill_during_an_open_upload_cleans_the_helper_on_reconnect_without_publishing_data"
        )

        pending = str(uuid.uuid4())
        data = b"not yet sent"
        _tree, identity = file_tree(source, data)
        retained = str(uuid.uuid4())
        reader = raw(retained, {"kind": "download", "path": list(b"/tmp/copied")})
        wait(
            lambda: any(
                lease["intent"]["request"] == retained
                and lease["state"]["kind"] == "terminated"
                for lease in grants()
            )
        )
        connection = raw(
            pending,
            {"kind": "upload", "path": list(b"/tmp/never"), "identity": identity},
        )
        job, status = wait(lambda: helper(pending))
        count = len(grants())
        overflow = RawCopy(
            session,
            str(uuid.uuid4()),
            {"kind": "download", "path": list(b"/tmp/copied")},
            target="cold",
            expected_attempt=original["attempt"],
        )
        assert overflow.status == 503 and len(grants()) == count
        overflow.close()
        lease = next(
            lease for lease in grants() if lease["intent"]["request"] == pending
        )
        record = json.loads((worker.root / "agent-status.json").read_bytes())
        scope = {
            "session": {
                "node": node_id,
                "agent": record["agent"],
                "controller_epoch": record["state"]["controller_epoch"],
            },
            "instance": original["id"],
            "image": lease["intent"]["runtime_image"],
            "management": job["config"]["attempt"],
            "offset": 0,
        }
        manifest = json.loads(
            (state / "images" / scope["image"] / "prepared.json").read_bytes()
        )
        scope["digest"] = manifest["runtime"]["sha256"]
        assert artifact(scope)[0] == 200
        assert artifact({**scope, "digest": "e" * 64})[0] == 403
        assert artifact({**scope, "management": str(uuid.uuid4())})[0] == 403
        assert artifact({**scope, "instance": str(uuid.uuid4())})[0] == 403
        wrong_role = dict(scope)
        del wrong_role["management"]
        assert artifact(wrong_role)[0] == 403
        assert "management" in session.execute("start", "cold", expected=1).stderr
        assert "management" in session.execute("rm", "cold", expected=1).stderr
        connection.close()
        connections.remove(connection)
        reader.close()
        connections.remove(reader)
        wait(idle)
        assert artifact(scope)[0] == 403 and not process(status["vmm"]["process"])
        checked(
            "two_body_limit_retains_download_scratch_while_a_new_helper_excludes_restart_and_artifact_access_is_grant_scoped"
        )

        pending = str(uuid.uuid4())
        connection = raw(
            pending,
            {"kind": "upload", "path": list(b"/tmp/never"), "identity": identity},
        )
        job, status = wait(lambda: helper(pending))
        duplicate = RawCopy(
            session,
            pending,
            {"kind": "upload", "path": list(b"/tmp/never"), "identity": identity},
            target="cold",
            expected_attempt=original["attempt"],
        )
        assert duplicate.status == 503
        duplicate.close()
        assert process(status["vmm"]["process"])
        assert (
            next(lease for lease in grants() if lease["intent"]["request"] == pending)[
                "intent"
            ]["desired"]
            == "open"
        )
        assert "409" in cp(newer, "cold:/tmp/never", request=pending, expected=1).stderr
        checked(
            "duplicate_receiving_identity_is_busy_without_cancelling_its_original_helper_and_changed_contents_are_rejected"
        )
        agent.kill()
        agent.wait(timeout=10)
        agent = start_agent()
        connection.close()
        connections.remove(connection)
        wait(idle)
        assert not process(status["vmm"]["process"]) and private.stat().st_ino == inode
        checked(
            "agent_sigkill_recovers_and_terminates_the_original_helper_without_relaunching_the_application"
        )

        session.command("start", "cold")
        assert cp(source, "cold:/tmp/copied", request=request) == receipt
        session.command(
            "exec",
            "cold",
            "--",
            "/bin/busybox",
            "sh",
            "-c",
            'while [ "$(/bin/busybox wc -l < /tmp/launches)" -lt 2 ]; do /bin/busybox sleep 0.02; done; test "$(/bin/busybox wc -l < /tmp/launches)" = 2; test "$(/bin/busybox cat /tmp/copied)" = \'newer bytes\'',
        )
        session.command("stop", "cold")
        session.command("rm", "cold")
        wait(lambda: not private.exists())
        checked(
            "retained_start_sees_copied_data_and_exactly_two_application_launches_before_normal_removal"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - retain failure and resource evidence
        report["error"] = traceback.format_exc()
        for name, path, table in (
            ("source", state / "controller.db", "remote_management"),
            ("worker", worker.root / "worker.db", "execution_management"),
        ):
            try:
                (report_dir / f"failure-{name}.json").write_text(
                    json.dumps(rows(path, table), indent=2) + "\n"
                )
            except (OSError, sqlite3.Error):
                pass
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
                    not process(json.loads(path.read_bytes())["supervisor"])
                    for path in (worker.root / "attempts").glob("*/status.json")
                ),
                timeout=30,
            )
            session.stop_daemon()
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            assert all(not process(identity) for identity in report["processes"])
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - preserve uncertain owned execution
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
