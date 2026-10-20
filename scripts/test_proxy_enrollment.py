#!/usr/bin/env python3
"""Enroll proxy identities across a real upgrade while an enrolled worker VM lives."""

import argparse
import http.client
import json
import os
import re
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
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import CliSession
from node_observer import NodeObserver
from release_bundle import digest, unpack

REPO = Path(__file__).resolve().parent.parent
REGISTRY_SCHEMA_VERSION = int(
    re.search(
        r"pub const REGISTRY_SCHEMA_VERSION: u32 = (\d+);",
        (REPO / "cell/src/cluster.rs").read_text(),
    )[1]
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--archive",
        type=Path,
        required=True,
        help="genuine registry-3/worker-21 predecessor",
    )
    parser.add_argument("--cell", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-proxy-enroll-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    old = package / "bin/cell"
    cell = root / "candidate-cell"
    shutil.copyfile(args.cell.resolve(), cell)
    cell.chmod(0o700)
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
    observers = [NodeObserver(owner) for owner in [session, worker]]
    agents = []
    proxy = root / "proxy"
    report = {
        "result": "failed",
        "checks": [],
        "requests": [],
        "state_root": str(root),
        "archive_sha256": digest(args.archive),
        "cell_sha256": digest(cell),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": True,
        "actual_separate_machine": False,
        "scope": "one Linux kernel; genuine registry-3 and worker-21 upgrade, proxy CLI, mTLS, and surviving Firecracker VM; diagnostic unjailed",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.05)
        raise TimeoutError("expected proxy enrollment state did not arrive")

    def command(*argv, binary=None, expected=0):
        return driver_command(
            binary or cell, *argv, expected=expected, env=session.environment
        )

    def version(path):
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
            return db.execute("PRAGMA user_version").fetchone()[0]

    def cluster_node():
        return next(
            row
            for row in json.loads(session.command("cluster", "nodes", "--json"))
            if row["id"] == node
        )

    def start_agent(binary):
        with (output / f"agent-{len(agents)}.log").open("wb") as log:
            child = subprocess.Popen(
                [
                    str(binary),
                    "worker",
                    "--state-dir",
                    str(worker.root),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        worker.daemon = child
        agents.append(child)

        def online():
            assert child.poll() is None, "worker exited"
            path = worker.root / "agent-status.json"
            if not path.exists():
                return False
            saved = json.loads(path.read_bytes())
            return (
                saved["process"]["pid"] == child.pid
                and cluster_node()["availability"] == "online"
            )

        wait(online)
        return child

    def unchanged():
        current = session.inspect("kept")
        assert (current["id"], current["attempt"], current["worker"]) == (
            original["id"],
            original["attempt"],
            node,
        )
        assert json.loads(status_path.read_bytes())["vmm"][
            "process"
        ] == vmm and process(vmm)
        assert disk.stat().st_ino == disk_inode
        assert (
            session.command("exec", "kept", "--", "/bin/cat", "/tmp/launches")
            == "launch\n"
        )
        assert cluster_node()["availability"] == "online"

    def membership(directory):
        return json.loads((directory / "membership.json").read_bytes())

    def request(label, credential, path, body=None):
        ctx = ssl.create_default_context(cadata=info["ca_certificate"])
        cert, key = root / "request.pem", root / "request.key"
        cert.write_text(credential["certificate"]["certificate"])
        key.write_text(credential["key"])
        cert.chmod(0o600)
        key.chmod(0o600)
        ctx.load_cert_chain(cert, key)
        host, port = info["endpoint"].rsplit(":", 1)
        connection = http.client.HTTPSConnection(
            host, int(port), timeout=5, context=ctx
        )
        try:
            connection.request(
                "GET" if body is None else "POST",
                path,
                json.dumps(body) if body is not None else None,
                {"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            result = response.read()
            report["requests"].append(
                {"case": label, "path": path, "status": response.status}
            )
            return response.status, result
        finally:
            connection.close()

    try:
        session.start()
        assert version(state / "worker.db") == 21
        info = json.loads(
            session.command(
                "cluster", "init", "--endpoint", f"127.0.0.1:{unused_port()}"
            )
        )
        assert version(state / "cluster/registry.db") == 3
        grant = root / "worker-grant.json"
        session.command("cluster", "token", "--output", grant)
        node = json.loads(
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
        agent = start_agent(old)
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command(
            "run",
            "-d",
            "--node",
            node,
            "--name",
            "kept",
            "--entrypoint",
            "/bin/sh",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "base",
            "--",
            "-c",
            "echo launch >> /tmp/launches; exec /bin/busybox sleep 3600",
        )
        original = session.inspect("kept")
        status_path = worker.root / "attempts" / original["attempt"] / "status.json"
        vmm = json.loads(status_path.read_bytes())["vmm"]["process"]
        disk = worker.root / "instances" / original["id"] / "private.ext4"
        disk_inode = disk.stat().st_ino
        assert version(worker.root / "worker.db") == 21
        unchanged()
        report["original_execution"] = {
            "node": node,
            "instance": original["id"],
            "attempt": original["attempt"],
            "vmm": vmm,
        }
        session.stop_daemon()
        replacement = session.cell.with_name("cell-next")
        shutil.copyfile(cell, replacement)
        replacement.chmod(0o700)
        replacement.replace(session.cell)
        session.start()
        wait(lambda: cluster_node()["availability"] == "online")
        assert (
            version(state / "worker.db") == 22
            and version(state / "cluster/registry.db") == REGISTRY_SCHEMA_VERSION
        )
        assert version(worker.root / "worker.db") == 21 and agent.poll() is None
        unchanged()
        checked(
            "genuine_registry_three_upgrade_preserves_cluster_identity_the_legacy_worker_and_its_live_vm"
        )

        proxy_grant, wrong_grant = root / "proxy-grant.json", root / "wrong-grant.json"
        session.command("cluster", "token", "--role", "proxy", "--output", proxy_grant)
        session.command("cluster", "token", "--output", wrong_grant)
        command(
            "node",
            "join",
            "--state-dir",
            root / "wrong-worker",
            "--enrollment-file",
            proxy_grant,
            expected=1,
        )
        command(
            "proxy",
            "join",
            "--state-dir",
            root / "wrong-proxy",
            "--enrollment-file",
            wrong_grant,
            expected=1,
        )
        assert (
            not (root / "wrong-worker").exists() and not (root / "wrong-proxy").exists()
        )
        first = json.loads(
            command(
                "proxy", "join", "--state-dir", proxy, "--enrollment-file", proxy_grant
            ).stdout
        )
        assert first["role"] == "proxy" and first["node"] != node
        assert (
            json.loads(
                command(
                    "proxy",
                    "join",
                    "--state-dir",
                    proxy,
                    "--enrollment-file",
                    proxy_grant,
                ).stdout
            )
            == first
        )
        assert (
            json.loads(command("proxy", "probe", "--state-dir", proxy).stdout) == first
        )
        assert version(proxy / "worker.db") == 22
        assert not (proxy / "controller.db").exists()
        checked(
            "role_scoped_proxy_join_replays_its_certificate_and_wrong_role_tokens_do_not_create_state"
        )

        before = membership(proxy)
        second = json.loads(command("proxy", "renew", "--state-dir", proxy).stdout)
        assert second["node"] == first["node"] and second["role"] == "proxy"
        assert second["certificate_sha256"] != first["certificate_sha256"]
        after = membership(proxy)
        assert (
            after["key"] != before["key"]
            and (proxy / "membership.json").stat().st_mode & 0o777 == 0o600
        )
        assert not (proxy / "renewal.pending.json").exists()
        command(
            "--context",
            "unconfigured",
            "proxy",
            "join",
            "--state-dir",
            root / "wrong-context",
            "--enrollment-file",
            proxy_grant,
            expected=1,
        )
        assert not (root / "wrong-context").exists()
        checked(
            "proxy_renewal_rotates_the_local_key_without_changing_identity_and_context_selection_cannot_retarget_it"
        )

        for credential in [before, after]:
            status, _ = request("proxy_identity", credential, "/proxy/v1/identity")
            assert status == 200
            status, _ = request(
                "proxy_is_not_worker", credential, "/worker/v1/identity"
            )
            assert status == 403
            status, _ = request(
                "proxy_cannot_renew_as_worker",
                credential,
                "/worker/v1/renew",
                {"request_id": str(uuid.uuid4()), "csr": []},
            )
            assert status == 403
        status, _ = request(
            "worker_is_not_proxy", membership(worker.root), "/proxy/v1/identity"
        )
        assert status == 403
        status, _ = request(
            "worker_cannot_renew_as_proxy",
            membership(worker.root),
            "/proxy/v1/renew",
            {"request_id": str(uuid.uuid4()), "csr": []},
        )
        assert status == 403
        command("worker", "--state-dir", proxy, "--diagnostic-unjailed", expected=1)
        session.execute(
            "run",
            "-d",
            "--node",
            first["node"],
            "--name",
            "wrong-proxy-placement",
            "--entrypoint",
            "/bin/busybox",
            "base",
            "--",
            "sleep",
            "3600",
            expected=1,
        )
        assert all(
            row["spec"]["name"] != "wrong-proxy-placement"
            for row in json.loads(session.command("ps", "--json"))
        )
        command(
            "worker",
            "--state-dir",
            proxy,
            "--diagnostic-unjailed",
            binary=old,
            expected=1,
        )
        with sqlite3.connect(proxy / "worker.db") as db:
            assert (
                db.execute("SELECT role FROM node_role WHERE id=1").fetchone()[0]
                == "proxy"
            )
            assert (
                db.execute("SELECT generation FROM agent_state WHERE id=1").fetchone()[
                    0
                ]
                == 0
            )
        assert not (proxy / "agent-status.json").exists()
        command(
            "daemon",
            "--state-dir",
            proxy,
            "--diagnostic-unjailed",
            "--guest-assets",
            package / "share/cell/guests/builder.json",
            expected=1,
        )
        assert not (proxy / "controller.db").exists()
        unchanged()
        checked(
            "worker_and_proxy_endpoints_reject_the_other_role_and_neither_current_nor_legacy_agents_execute_proxy_state"
        )

        saved = (proxy / "membership.json").read_bytes()
        (proxy / "membership.json").unlink()
        command(
            "node",
            "join",
            "--state-dir",
            proxy,
            "--enrollment-file",
            wrong_grant,
            expected=1,
        )
        assert not (proxy / "enrollment.pending.json").exists()
        (proxy / "membership.json").write_bytes(saved)
        (proxy / "membership.json").chmod(0o600)
        assert (
            json.loads(command("proxy", "probe", "--state-dir", proxy).stdout) == second
        )
        extra = command(
            "node",
            "join",
            "--state-dir",
            root / "extra-worker",
            "--enrollment-file",
            wrong_grant,
        )
        assert json.loads(extra.stdout)["role"] == "worker"
        checked(
            "deleting_proxy_credentials_does_not_erase_its_durable_role_or_consume_a_worker_token"
        )

        agent.terminate()
        assert agent.wait(timeout=15) == 0 and process(vmm)
        upgraded_agent = start_agent(cell)
        assert version(worker.root / "worker.db") == 22
        unchanged()
        upgraded_agent.terminate()
        assert upgraded_agent.wait(timeout=15) == 0 and process(vmm)
        refused = command(
            "worker",
            "--state-dir",
            worker.root,
            "--diagnostic-unjailed",
            binary=old,
            expected=1,
        )
        assert "schema" in refused.stderr and "22" in refused.stderr, refused.stderr
        start_agent(cell)
        unchanged()
        checked(
            "genuine_worker_21_to_22_migration_adopts_the_same_live_vm_disk_and_attempt"
        )

        session.command("cluster", "revoke", first["node"])
        command("proxy", "probe", "--state-dir", proxy, expected=1)
        command("proxy", "renew", "--state-dir", proxy, expected=1)
        command(
            "proxy",
            "join",
            "--state-dir",
            proxy,
            "--enrollment-file",
            proxy_grant,
            expected=1,
        )
        session.crash_daemon()
        assert process(vmm)
        session.start()
        wait(lambda: cluster_node()["availability"] == "online")
        command("proxy", "probe", "--state-dir", proxy, expected=1)
        unchanged()
        session.command("stop", "kept")
        session.command("rm", "kept")
        wait(lambda: not process(vmm))
        checked(
            "proxy_revocation_survives_controller_loss_while_the_unaffected_worker_keeps_its_vm_and_finishes_cleanup"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve failure evidence before owned cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            session.stop_daemon()
            for owner in [session, worker]:
                for path in (owner.root / "attempts").glob("*/status.json"):
                    value = json.loads(path.read_bytes())
                    if value.get("vmm", {}).get("kind") == "running" and process(
                        value["vmm"]["process"]
                    ):
                        os.kill(value["vmm"]["process"]["pid"], signal.SIGTERM)
            report["processes"] = [
                identity for observer in observers for identity in observer.stop()
            ]
            wait(
                lambda: all(not process(identity) for identity in report["processes"]),
                timeout=30,
            )
            shutil.rmtree(root)
            report["state_removed"] = True
        except Exception:  # noqa: BLE001 - retain uncertain state and actual owned identities
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
