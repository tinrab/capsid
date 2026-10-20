#!/usr/bin/env python3
"""Qualify externally fenced cleanup after losing an enrolled proxy state directory."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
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
    root = Path(scratch.mkdtemp(prefix="cell-pfc-", default_dir="/var/tmp"))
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
        "scope": "one Linux kernel; registry-5 upgrade, lost proxy state, actual process fencing, route ownership, receipt replay, and Firecracker; diagnostic unjailed",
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
        raise TimeoutError("expected proxy fencing state did not arrive")

    def command(*argv, binary=None, expected=0):
        return driver_command(
            binary or cell, *argv, expected=expected, env=session.environment
        )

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
        session.initialize_cluster(f"127.0.0.1:{unused_port()}")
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
        unchanged()
        before_upgrade = owned()
        switch(cell)
        unchanged()
        wait(lambda: owned()["observation"]["kind"] == "serving")
        assert owned()["agent"] == before_upgrade["agent"] and producer.poll() is None
        with sqlite3.connect(state / "cluster/registry.db") as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 7
        checked(
            "registry_five_upgrade_preserves_the_live_proxy_worker_vm_disk_and_actor"
        )

        def inspect():
            return json.loads(session.command("cluster", "proxy-ownership", proxy_id))

        stale = inspect()
        wait(lambda: inspect()["sequence"] > stale["sequence"])
        # The test owns this actual process. SIGKILL ends its listeners and relays.
        producer.kill()
        assert producer.wait(timeout=5) == -signal.SIGKILL
        current = inspect()
        assert not current["closed"] and not current["revoked"]
        assert (
            current["agent"] == stale["agent"] and current["sha256"] != stale["sha256"]
        )
        evidence = f"test-owned proxy PID {producer.pid} terminated by SIGKILL and reaped before release"
        session.execute(
            "cluster",
            "fence-proxy",
            proxy_id,
            "--expected-sha256",
            stale["sha256"],
            "--evidence",
            evidence,
            expected=1,
        )
        assert inspect() == current
        session.execute(
            "cluster",
            "fence-proxy",
            proxy_id,
            "--expected-sha256",
            current["sha256"],
            "--evidence",
            " ",
            expected=1,
        )
        assert inspect() == current
        checked(
            "stale_ownership_and_invalid_external_evidence_cannot_revoke_or_release_the_proxy"
        )

        # Deliberately lose the original state after proving its process ended.
        # No proxy key or actor journal is needed for administrator cleanup.
        shutil.rmtree(proxy.root)
        session.execute("cluster", "proxy-ownership", worker_id, expected=1)
        session.execute(
            "cluster",
            "fence-proxy",
            worker_id,
            "--expected-sha256",
            current["sha256"],
            "--evidence",
            evidence,
            expected=1,
        )
        session.command("cluster", "revoke", proxy_id)
        assert inspect()["revoked"] and not inspect()["closed"]
        unchanged()
        connection = session.send(
            f"/v1/workloads/{current['workload']}/scale",
            {"request_id": str(uuid.uuid4()), "replicas": 0},
        )
        response = connection.getresponse()
        assert response.status == 200
        assert json.loads(response.read())["workload"]["desired_replicas"] == 0
        connection.close()
        # Scale-down requires route withdrawal before worker teardown. Explicit
        # workload removal may stop execution immediately and retains the name
        # until publishers release, so use scale-down to exercise the VM barrier.
        for _ in range(20):
            facts = {
                "vm_live": process(vmm),
                "same_disk": disk.exists() and disk.stat().st_ino == disk_inode,
                "ownership_closed": owned()["closed"],
            }
            assert (
                facts["vm_live"]
                and facts["same_disk"]
                and not facts["ownership_closed"]
            ), facts
            time.sleep(0.1)
        session.crash_daemon()
        assert process(vmm)
        session.start()
        wait(online)
        assert process(vmm) and not owned()["closed"] and inspect()["fence"] is None
        checked(
            "lost_proxy_state_and_credential_revocation_preserve_the_scale_down_vm_barrier_across_controller_sigkill"
        )

        request = {"expected_sha256": current["sha256"], "evidence": evidence}
        connection = session.send(f"/v1/cluster/nodes/{proxy_id}/fence-proxy", request)
        response = connection.getresponse()
        assert response.status == 200
        connection.close()  # Do not publish or consume the accepted receipt.
        response.close()
        with sqlite3.connect(state / "cluster/registry.db") as db:
            accepted = json.loads(
                db.execute(
                    "SELECT receipt FROM proxy_fences WHERE node=?", (proxy_id,)
                ).fetchone()[0]
            )
        assert (
            accepted["expected_sha256"] == current["sha256"]
            and accepted["agent"] == current["agent"]
        )
        assert accepted["evidence"] == evidence and accepted["node"] == proxy_id
        session.crash_daemon()
        session.start()
        wait(online)
        repeated = json.loads(
            session.command(
                "cluster",
                "fence-proxy",
                proxy_id,
                "--expected-sha256",
                current["sha256"],
                "--evidence",
                evidence,
            )
        )
        assert repeated == accepted
        assert (
            inspect()["closed"]
            and inspect()["revoked"]
            and inspect()["fence"] == accepted
        )
        session.execute(
            "cluster",
            "fence-proxy",
            proxy_id,
            "--expected-sha256",
            current["sha256"],
            "--evidence",
            evidence + " changed",
            expected=1,
        )
        checked(
            "external_fencing_atomically_revokes_and_releases_and_replays_the_exact_receipt_after_lost_reply_and_controller_sigkill"
        )

        wait(lambda: not process(vmm))
        session.command("workload", "rm", current["workload"])
        wait(
            lambda: (
                json.loads(session.command("workload", "inspect", current["workload"]))[
                    "workload"
                ]["state"]["kind"]
                == "removed"
            )
        )
        assert not disk.exists() and not proxy.root.exists()
        checked(
            "externally_fenced_proxy_ownership_unblocks_normal_worker_termination_and_private_disk_removal_without_proxy_state"
        )

        session.stop_daemon()
        before = digest(state / "cluster/registry.db")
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
        assert digest(state / "cluster/registry.db") == before
        session.start()
        wait(online)
        assert inspect()["fence"] == accepted
        assert (
            json.loads(
                session.command(
                    "cluster",
                    "fence-proxy",
                    proxy_id,
                    "--expected-sha256",
                    current["sha256"],
                    "--evidence",
                    evidence,
                )
            )
            == accepted
        )
        checked(
            "the_genuine_registry_five_controller_refuses_fenced_history_and_the_current_controller_retains_its_receipt"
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
