#!/usr/bin/env python3
"""Recover an expired proxy identity without losing its retained route ownership."""

import argparse
import datetime
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import ssl
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path
from types import SimpleNamespace

import scratch
from acceptance_driver import command as driver_command
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--cell", type=Path, help="override the packaged executable")
    parser.add_argument("--old-cell", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-prc-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    old, cell = root / "old-cell", root / "cell"
    for source, target in [
        (args.old_cell, old),
        (args.cell or package / "bin/cell", cell),
    ]:
        shutil.copyfile(source.resolve(), target)
        target.chmod(0o700)
    os.environ.update(
        PATH=str(package / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "client"),
    )
    state = root / "s"
    state.mkdir(mode=0o700)
    session = CliSession(
        old, state, output, True, package / "share/cell/guests/builder.json"
    )
    worker = SimpleNamespace(root=root / "worker", daemon=None)
    proxy = SimpleNamespace(root=root / "proxy", daemon=None)
    children = []
    observers = [NodeObserver(owner) for owner in [session, worker, proxy]]
    source_port, proxy_port = unused_port(), unused_port()
    report = {
        "result": "failed",
        "checks": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "old_cell_sha256": digest(old),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "actual_separate_machine": False,
        "scope": "one Linux kernel; actual expired proxy X.509, operator recovery, retained route ownership, registry-5 refusal and older-proxy interoperability, and surviving Firecracker VM; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.1)
        raise TimeoutError("expected proxy recovery state did not arrive")

    def command(*argv, binary=None, expected=0):
        return driver_command(
            binary or cell, *argv, expected=expected, env=session.environment
        )

    def private(path, value):
        path.write_text(json.dumps(value) + "\n")
        path.chmod(0o600)

    def openssl(*argv, expected=0):
        result = subprocess.run(
            ["openssl", *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert result.returncode == expected, result.stderr

    def spawn(owner, binary, *argv):
        with (output / f"child-{len(children)}.log").open("wb") as log:
            child = subprocess.Popen(
                [str(binary), *map(str, argv)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        owner.daemon = child
        children.append(child)
        return child

    def online():
        return any(
            n["id"] == worker_id and n["availability"] == "online"
            for n in json.loads(session.command("cluster", "nodes", "--json"))
        )

    def switch(binary):
        session.stop_daemon()
        replacement = session.cell.with_name("cell-next")
        shutil.copyfile(binary, replacement)
        replacement.chmod(0o700)
        replacement.replace(session.cell)
        session.start()
        wait(online)

    def instance():
        value = json.loads(session.command("workload", "inspect", "web"))
        return next(
            (
                r["instance"]
                for r in value["replicas"]
                if r["replica"]["state"]["kind"] == "bound"
                and r["instance"]
                and r["instance"]["observed"]["kind"] == "running"
            ),
            None,
        )

    def owned():
        with sqlite3.connect(
            f"file:{state / 'cluster/registry.db'}?mode=ro", uri=True
        ) as db:
            row = db.execute(
                "SELECT record FROM proxy_routes WHERE node=?", (proxy_id,)
            ).fetchone()
            return json.loads(row[0]) if row else None

    def journal():
        with sqlite3.connect(
            f"file:{proxy.root / 'worker.db'}?mode=ro", uri=True
        ) as db:
            return hashlib.sha256("\n".join(db.iterdump()).encode()).hexdigest()

    def unchanged():
        current = instance()
        assert (current["id"], current["attempt"]) == (
            original["id"],
            original["attempt"],
        )
        assert (
            process(vmm)
            and json.loads(status_path.read_bytes())["vmm"]["process"] == vmm
        )
        assert disk.stat().st_ino == disk_inode
        assert (
            session.command("exec", original["id"], "--", "/bin/cat", "/tmp/starts")
            == "once\n"
        )

    def start_proxy(binary):
        child = spawn(
            proxy,
            binary,
            "proxy",
            "serve",
            "--state-dir",
            proxy.root,
            "--service",
            "web",
            "--publish",
            f"127.0.0.1:{proxy_port}:8080",
        )
        wait(lambda: fetch(proxy_port) == b"kept\n")
        assert child.poll() is None
        return child

    try:
        session.start()
        info = session.initialize_cluster(f"127.0.0.1:{unused_port()}")
        if session.bootstrap_retry:
            report["older_bootstrap_retry"] = session.bootstrap_retry
        grant = root / "worker.json"
        session.command("cluster", "token", "--output", grant)
        worker_id = json.loads(
            command(
                "node",
                "join",
                "--state-dir",
                worker.root,
                "--enrollment-file",
                grant,
                binary=old,
            ).stdout
        )["node"]
        spawn(
            worker,
            old,
            "worker",
            "--state-dir",
            worker.root,
            "--diagnostic-unjailed",
            "--ingress-endpoint",
            f"127.0.0.1:{unused_port()}",
        )
        wait(online)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        definition = root / "web.toml"
        definition.write_text(
            f'name = "web"\nkind = "service"\nimage = "base"\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(SERVER)}]\npublish = ["127.0.0.1:{source_port}:8080"]\n[environment]\nVALUE = "kept"\n[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n[placement]\nmode = "cluster"\n'
        )
        session.command("deploy", definition, "-d")
        wait(lambda: instance() and fetch(source_port) == b"kept\n")
        original = instance()
        status_path = worker.root / "attempts" / original["attempt"] / "status.json"
        vmm = json.loads(status_path.read_bytes())["vmm"]["process"]
        disk = worker.root / "instances" / original["id"] / "private.ext4"
        disk_inode = disk.stat().st_ino
        proxy_grant = root / "proxy.json"
        session.command("cluster", "token", "--role", "proxy", "--output", proxy_grant)
        proxy_id = json.loads(
            command(
                "proxy",
                "join",
                "--state-dir",
                proxy.root,
                "--enrollment-file",
                proxy_grant,
                binary=old,
            ).stdout
        )["node"]
        producer = start_proxy(old)
        wait(lambda: owned() and owned()["observation"]["kind"] == "serving")
        blocked = root / "live-request.json"
        command(
            "proxy",
            "recovery-request",
            "--state-dir",
            proxy.root,
            "--output",
            blocked,
            expected=1,
        )
        assert not blocked.exists()
        unchanged()
        checked(
            "live_proxy_state_lock_refuses_recovery_preparation_without_disturbing_the_worker_vm"
        )
        producer.kill()
        producer.wait(timeout=5)
        original_member = json.loads((proxy.root / "membership.json").read_bytes())

        # Issue an actually expired leaf under this disposable cluster's retained CA.
        identity = json.loads((state / "cluster/identity.json").read_bytes())
        ca, ca_key, key = root / "ca.pem", root / "ca.key", root / "expired.key"
        for path, text in [
            (ca, info["ca_certificate"]),
            (ca_key, identity["ca_key"]),
            (key, original_member["key"]),
        ]:
            path.write_text(text)
            path.chmod(0o600)
        csr, expired, extensions = (
            root / "expired.csr",
            root / "expired.pem",
            root / "expired.ext",
        )
        extensions.write_text(
            f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nsubjectAltName=URI:spiffe://cell/{info['id']}/proxy/{proxy_id}\n"
        )
        openssl("req", "-new", "-key", key, "-subj", "/CN=expired-proxy", "-out", csr)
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
            uuid.uuid4().int,
            "-not_before",
            past.strftime("%Y%m%d%H%M%SZ"),
            "-not_after",
            end.strftime("%Y%m%d%H%M%SZ"),
            "-extfile",
            extensions,
            "-out",
            expired,
        )
        openssl(
            "verify",
            "-CAfile",
            ca,
            "-attime",
            int((past + datetime.timedelta(seconds=30)).timestamp()),
            expired,
        )
        openssl("x509", "-in", expired, "-noout", "-checkend", 0, expected=1)
        member = json.loads(json.dumps(original_member))
        member["certificate"]["certificate"] = expired.read_text()
        member["certificate"]["member"].update(
            certificate_sha256=hashlib.sha256(
                ssl.PEM_cert_to_DER_cert(expired.read_text())
            ).hexdigest(),
            expires_at=int(end.timestamp()),
        )
        private(proxy.root / "membership.json", member)
        with sqlite3.connect(state / "cluster/registry.db") as db:
            row = db.execute(
                "SELECT * FROM certificates WHERE node=?", (proxy_id,)
            ).fetchone()
            db.execute("DELETE FROM certificates WHERE node=?", (proxy_id,))
            db.execute(
                "INSERT INTO certificates VALUES(?,?,?,?,?,?)",
                (
                    member["certificate"]["member"]["certificate_sha256"],
                    proxy_id,
                    "fixture:expired",
                    row[3],
                    int(end.timestamp()),
                    json.dumps(member["certificate"]),
                ),
            )
        for action in ["probe", "renew", "release"]:
            command("proxy", action, "--state-dir", proxy.root, expected=1)
        assert not owned()["closed"]
        unchanged()
        checked(
            "genuinely_expired_proxy_credentials_cannot_probe_renew_or_release_and_owned_routes_remain_retained"
        )

        request, duplicate = root / "request.json", root / "duplicate.json"
        before_journal = journal()
        saved = {
            name: digest(proxy.root / name)
            for name in [
                "proxy-definition.json",
                "proxy-route.json",
                "proxy-status.json",
            ]
        }
        command(
            "node",
            "recovery-request",
            "--state-dir",
            proxy.root,
            "--output",
            root / "wrong-role.json",
            expected=1,
        )
        assert not (root / "wrong-role.json").exists()
        for path in [request, duplicate]:
            command(
                "proxy", "recovery-request", "--state-dir", proxy.root, "--output", path
            )
        assert (
            request.read_bytes() == duplicate.read_bytes()
            and "PRIVATE KEY" not in request.read_text()
        )
        assert request.stat().st_mode & 0o777 == 0o600
        command(
            "proxy",
            "serve",
            "--state-dir",
            proxy.root,
            "--service",
            "web",
            "--publish",
            f"127.0.0.1:{proxy_port}:8080",
            expected=1,
        )
        assert journal() == before_journal
        session.execute(
            "cluster",
            "recover",
            proxy_id,
            "--request",
            request,
            "--output",
            root / "old-rejected.json",
            expected=1,
        )
        assert not (root / "old-rejected.json").exists()
        switch(cell)
        unchanged()
        before_ownership = owned()
        pending = digest(proxy.root / "recovery.pending.json")
        connection = session.send(
            "/v1/cluster/recover", json.loads(request.read_bytes())
        )
        response = connection.getresponse()
        assert response.status == 200
        connection.close()  # The operator never publishes the accepted certificate response.
        response.close()
        with sqlite3.connect(state / "cluster/registry.db") as db:
            accepted = json.loads(
                db.execute(
                    "SELECT record FROM credential_recoveries WHERE request=?",
                    (json.loads(request.read_text())["request_id"],),
                ).fetchone()[0]
            )["member"]["certificate_sha256"]
        session.crash_daemon()
        assert process(vmm)
        session.start()
        wait(online)
        certificate = root / "certificate.json"
        session.command(
            "cluster",
            "recover",
            proxy_id,
            "--request",
            request,
            "--output",
            certificate,
        )
        issued = json.loads(certificate.read_text())
        assert (
            issued["certificate"]["member"]["role"] == "proxy"
            and issued["certificate"]["member"]["certificate_sha256"] == accepted
        )
        assert (
            digest(proxy.root / "recovery.pending.json") == pending
            and owned() == before_ownership
        )
        checked(
            "operator_recovery_replays_the_same_proxy_certificate_after_lost_reply_and_controller_sigkill_without_changing_route_ownership"
        )

        wrong = root / "wrong-certificate.json"
        forged = json.loads(certificate.read_text())
        forged["certificate"]["member"]["role"] = "worker"
        private(wrong, forged)
        original_hash = digest(proxy.root / "membership.json")
        command(
            "proxy",
            "recover",
            "--state-dir",
            proxy.root,
            "--certificate",
            wrong,
            expected=1,
        )
        command(
            "node",
            "recover",
            "--state-dir",
            proxy.root,
            "--certificate",
            certificate,
            expected=1,
        )
        assert digest(proxy.root / "membership.json") == original_hash
        recovered = json.loads(
            command(
                "proxy",
                "recover",
                "--state-dir",
                proxy.root,
                "--certificate",
                certificate,
            ).stdout
        )
        repeated = json.loads(
            command(
                "proxy",
                "recover",
                "--state-dir",
                proxy.root,
                "--certificate",
                certificate,
            ).stdout
        )
        assert (
            recovered == repeated
            and recovered["node"] == proxy_id
            and recovered["role"] == "proxy"
        )
        assert journal() == before_journal and all(
            digest(proxy.root / name) == sha for name, sha in saved.items()
        )
        assert (
            not (proxy.root / "recovery.pending.json").exists()
            and not (proxy.root / "renewal.pending.json").exists()
        )
        assert not owned()["closed"]
        unchanged()
        checked(
            "proxy_installation_preserves_identity_role_journal_cached_routes_and_actor_state_and_rejects_worker_or_forged_responses"
        )

        # Registry 6 retains external fencing receipts. Its preceding controller
        # must refuse the upgraded registry, even though proxy wire shapes match.
        session.stop_daemon()
        refused = command(
            "--socket",
            session.socket_path,
            "daemon",
            "--state-dir",
            state,
            "--diagnostic-unjailed",
            "--guest-assets",
            package / "share/cell/guests/builder.json",
            binary=old,
            expected=1,
        )
        assert "unsupported cluster registry schema" in refused.stderr, refused.stderr
        session.start()
        wait(online)
        assert (
            json.loads(command("proxy", "probe", "--state-dir", proxy.root).stdout)[
                "node"
            ]
            == proxy_id
        )
        command("proxy", "release", "--state-dir", proxy.root)
        assert owned()["closed"]
        producer = start_proxy(old)
        unchanged()
        producer.terminate()
        assert producer.wait(timeout=20) == 0
        assert owned()["closed"]
        checked(
            "the_registry_five_controller_refuses_upgraded_history_while_its_proxy_accepts_the_recovered_identity_and_resumes_then_releases_traffic"
        )

        switch(cell)
        session.command("cluster", "revoke", proxy_id)
        command(
            "proxy",
            "recovery-request",
            "--state-dir",
            proxy.root,
            "--output",
            root / "revoked-request.json",
        )
        session.execute(
            "cluster",
            "recover",
            proxy_id,
            "--request",
            root / "revoked-request.json",
            "--output",
            root / "revoked-certificate.json",
            expected=1,
        )
        assert not (root / "revoked-certificate.json").exists()
        command("proxy", "probe", "--state-dir", proxy.root, expected=1)
        unchanged()
        session.command("workload", "rm", "web")
        wait(lambda: not process(vmm))
        checked(
            "revoked_proxy_recovery_cannot_resurrect_credentials_and_the_unaffected_worker_completes_normal_removal"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve the original failure before owned cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in reversed(children):
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
            session.stop_daemon()
            for owner in [session, worker]:
                for path in (owner.root / "attempts").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if value.get("vmm", {}).get("kind") == "running" and process(
                        value["vmm"]["process"]
                    ):
                        os.kill(value["vmm"]["process"]["pid"], signal.SIGTERM)
                for path in (owner.root / "publishers").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if process(value["process"]):
                        os.kill(value["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in report["processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain uncertain owned state and exact process identities
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
