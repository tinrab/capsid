#!/usr/bin/env python3
"""Qualify an enrolled proxy, cached ingress, and remote route-drain ownership."""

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
    parser.add_argument(
        "--old-cell",
        type=Path,
        required=True,
        help="genuine registry-4 qualified executable",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--diagnostic-unjailed", action="store_true", required=True)
    args = parser.parse_args()
    registry_versions = re.findall(
        r"^pub const REGISTRY_SCHEMA_VERSION: u\d+ = (\d+);$",
        (REPO / "cell/src/cluster.rs").read_text(),
        re.MULTILINE,
    )
    assert len(registry_versions) == 1
    registry_version = int(registry_versions[0])
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    shutil.copyfile(__file__, output / "driver.py")
    root = Path(scratch.mkdtemp(prefix="cell-proxy-route-", default_dir="/var/tmp"))
    package = root / "package"
    unpack(args.archive.resolve(), package)
    cell, old = root / "cell", root / "old-cell"
    for source, target in [
        (args.cell or package / "bin/cell", cell),
        (args.old_cell, old),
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
    observers = [NodeObserver(owner) for owner in [session, worker, proxy]]
    children, streams = [], []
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
        "registry_schema_version": registry_version,
        "actual_separate_machine": False,
        "scope": "one Linux kernel; real registry-4 upgrade, enrolled proxy, worker mTLS, route ownership, and Firecracker; diagnostic unjailed",
        "authorization_probes": [],
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def wait(predicate, timeout=120):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("expected proxy routing state did not arrive")

    def command(*argv, binary=None, expected=0):
        return driver_command(
            binary or cell, *argv, expected=expected, env=session.environment
        )

    def nodes():
        return json.loads(session.command("cluster", "nodes", "--json"))

    def spawn(owner, binary, *argv):
        with (output / f"child-{len(children)}.log").open("wb") as log:
            child = subprocess.Popen(
                [str(binary), *map(str, argv)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        children.append(child)
        owner.daemon = child
        return child

    def start_proxy():
        child = spawn(
            proxy,
            cell,
            "proxy",
            "serve",
            "--state-dir",
            proxy.root,
            "--service",
            "web",
            "--publish",
            f"127.0.0.1:{proxy_port}:8080",
        )

        def bound():
            assert child.poll() is None, (
                output / f"child-{len(children) - 1}.log"
            ).read_text()
            path = proxy.root / "proxy-status.json"
            if not path.exists():
                return False
            status = json.loads(path.read_bytes())
            return (
                status
                if status["process"]["pid"] == child.pid
                and status["bound"]
                and status["generation"] is not None
                else None
            )

        wait(bound)
        return child

    def inspect():
        return json.loads(session.command("workload", "inspect", "web"))

    def instances():
        return [
            r["instance"]
            for r in inspect()["replicas"]
            if r["replica"]["state"]["kind"] == "bound"
            and r["instance"]
            and r["instance"]["observed"]["kind"] == "running"
        ]

    def vmm(instance):
        return json.loads(
            (
                worker.root / "attempts" / instance["attempt"] / "status.json"
            ).read_bytes()
        )["vmm"]["process"]

    def pstatus():
        return json.loads(command("proxy", "status", "--state-dir", proxy.root).stdout)

    def proxy_record():
        with sqlite3.connect(
            f"file:{state / 'cluster/registry.db'}?mode=ro", uri=True
        ) as db:
            row = db.execute(
                "SELECT record FROM proxy_routes WHERE node=?", (proxy_id,)
            ).fetchone()
            return json.loads(row[0]) if row else None

    def definition(value):
        path = root / f"web-{value}.toml"
        path.write_text(
            f'name = "web"\nkind = "service"\nimage = "base"\nreplicas = 1\nuser = "0:0"\negress = "none"\nentrypoint = "/bin/sh"\ncommand = ["-c", {json.dumps(SERVER)}]\npublish = ["127.0.0.1:{source_port}:8080"]\n[environment]\nVALUE = "{value}"\n[resources]\ncpu = 1\nmemory = "128MiB"\nwritable = "32MiB"\n[placement]\nmode = "cluster"\n[update]\nready_timeout_ms = 120000\ndrain_timeout_ms = 60000\n'
        )
        return path

    def http_value(value):
        return fetch(proxy_port) == (value + "\n").encode()

    def current_epoch():
        with sqlite3.connect(state / "cluster/registry.db") as db:
            return db.execute(
                "SELECT generation FROM controller_epoch WHERE id=1"
            ).fetchone()[0]

    try:
        cpus = sorted(os.sched_getaffinity(0))
        assert len(cpus) >= 4, "native rolling-update exercise needs four host CPUs"
        session.start()
        info = session.initialize_cluster(f"127.0.0.1:{unused_port()}")
        report["older_bootstrap_retry"] = session.bootstrap_retry
        with sqlite3.connect(state / "cluster/registry.db") as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 4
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
        agent = spawn(
            worker,
            old,
            "worker",
            "--state-dir",
            worker.root,
            "--diagnostic-unjailed",
            "--ingress-endpoint",
            f"127.0.0.1:{unused_port()}",
        )
        wait(
            lambda: any(
                n["id"] == worker_id and n["availability"] == "online" for n in nodes()
            )
        )
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
        session.command("deploy", definition("v1"), "-d")
        wait(lambda: len(instances()) == 1 and fetch(source_port) == b"v1\n")
        first = instances()[0]
        first_vmm = vmm(first)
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
        session.stop_daemon()
        replacement = session.cell.with_name("cell-next")
        shutil.copyfile(cell, replacement)
        replacement.chmod(0o700)
        replacement.replace(session.cell)
        session.start()
        wait(
            lambda: any(
                n["id"] == worker_id and n["availability"] == "online" for n in nodes()
            )
        )
        with sqlite3.connect(state / "cluster/registry.db") as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == registry_version
        assert process(first_vmm) and instances()[0]["attempt"] == first["attempt"]
        producer = start_proxy()
        wait(lambda: http_value("v1"))
        wait(lambda: proxy_record()["observation"]["kind"] == "serving")
        assert pstatus()["node"] == proxy_id
        assert (
            not (proxy.root / "controller.db").exists()
            and not (proxy.root / "attempts").exists()
        )
        checked(
            "genuine_registry_four_upgrade_preserves_execution_and_an_enrolled_proxy_serves_the_remote_worker_without_controller_state"
        )

        member = json.loads((worker.root / "membership.json").read_bytes())
        cert, key = root / "worker-client.pem", root / "worker-client.key"
        cert.write_text(member["certificate"]["certificate"])
        key.write_text(member["key"])
        cert.chmod(0o600)
        key.chmod(0o600)
        host, port = info["endpoint"].rsplit(":", 1)
        for authenticated in [False, True]:
            context = ssl.create_default_context(cadata=info["ca_certificate"])
            if authenticated:
                context.load_cert_chain(cert, key)
            for path in ["/proxy/v1/routes", "/proxy/v1/close"]:
                probe = http.client.HTTPSConnection(
                    host, int(port), context=context, timeout=5
                )
                try:
                    probe.request(
                        "POST", path, "{}", {"Content-Type": "application/json"}
                    )
                    denied = probe.getresponse()
                    assert denied.status == 403, (path, denied.status, denied.read())
                    denied.read()
                    report["authorization_probes"].append(
                        {
                            "worker_certificate": authenticated,
                            "path": path,
                            "status": denied.status,
                        }
                    )
                finally:
                    probe.close()
        bad = root / "undeclared-proxy"
        bad_grant = root / "undeclared-grant.json"
        session.command("cluster", "token", "--role", "proxy", "--output", bad_grant)
        bad_id = json.loads(
            command(
                "proxy", "join", "--state-dir", bad, "--enrollment-file", bad_grant
            ).stdout
        )["node"]
        command(
            "proxy",
            "serve",
            "--state-dir",
            bad,
            "--service",
            "web",
            "--publish",
            f"127.0.0.1:{unused_port()}:8081",
            expected=1,
        )
        with sqlite3.connect(state / "cluster/registry.db") as db:
            assert (
                db.execute(
                    "SELECT count(*) FROM proxy_routes WHERE node=?", (bad_id,)
                ).fetchone()[0]
                == 0
            )
        checked(
            "anonymous_and_worker_clients_cannot_claim_or_release_proxy_routes_and_undeclared_ports_create_no_ownership"
        )

        connection = http.client.HTTPConnection("127.0.0.1", proxy_port, timeout=10)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        assert response.status == 200 and response.read(5) == b"tick\n"
        streams.extend([connection, response])
        wait(
            lambda: (
                inspect()["publication"]["connections"].get(first["attempt"], 0) >= 1
            )
        )
        old_epoch = current_epoch()
        producer_identity = pstatus()["process"]
        session.crash_daemon()
        assert response.read(5) == b"tick\n" and http_value("v1")
        assert (
            process(first_vmm) and process(producer_identity) and agent.poll() is None
        )
        session.start()
        wait(
            lambda: pstatus()["connected"] and pstatus()["controller_epoch"] > old_epoch
        )
        wait(lambda: inspect()["publication"].get("generation") is not None)
        assert (
            response.read(5) == b"tick\n" and pstatus()["process"] == producer_identity
        )
        checked(
            "cached_proxy_routes_new_http_and_a_captured_stream_survive_controller_sigkill_and_reconnect_in_a_later_epoch"
        )

        session.command("deploy", definition("v2"), "-d")
        wait(lambda: http_value("v2"))
        wait(
            lambda: any(
                (r.get("rollout") or {}).get("phase", {}).get("kind") == "draining"
                for r in inspect()["workload"]["replicas"]
            )
        )
        assert process(first_vmm) and response.read(5) == b"tick\n"
        assert inspect()["publication"]["connections"].get(first["attempt"], 0) >= 1
        response.close()
        connection.close()
        streams.clear()
        wait(lambda: not process(first_vmm))
        wait(
            lambda: all(
                (r.get("rollout") or {}).get("phase", {}).get("kind")
                in (None, "succeeded")
                for r in inspect()["workload"]["replicas"]
            )
        )
        checked(
            "the_proxy_connection_count_holds_the_old_vm_through_rollout_until_its_captured_stream_closes"
        )

        serving = instances()[0]
        serving_vmm = vmm(serving)
        producer.kill()
        producer.wait(timeout=10)
        before = proxy_record()
        assert not before["closed"]
        session.command("deploy", definition("v3"), "-d")
        wait(lambda: fetch(source_port) == b"v3\n")
        wait(lambda: "proxy" in (inspect()["publication"].get("error") or ""))
        assert process(serving_vmm) and proxy_record()["agent"] == before["agent"]
        session.crash_daemon()
        assert process(serving_vmm)
        session.start()
        wait(
            lambda: any(
                n["id"] == worker_id and n["availability"] == "online" for n in nodes()
            )
        )
        assert process(serving_vmm)
        producer = start_proxy()
        wait(lambda: http_value("v3"))
        assert pstatus()["agent"]["generation"] > before["agent"]["generation"]
        wait(lambda: not process(serving_vmm))
        checked(
            "proxy_sigkill_keeps_route_ownership_and_blocks_retirement_across_controller_loss_until_a_new_proxy_incarnation_acknowledges"
        )

        session.command("scale", "web", "--replicas", 2, "-d")
        wait(lambda: len(instances()) == 2)
        current = instances()
        for instance in current:
            session.command(
                "exec",
                instance["id"],
                "--",
                "/bin/sh",
                "-c",
                f"echo {instance['id']} > /tmp/www/data",
            )
        wait(
            lambda: (
                len(pstatus().get("connections", {})) == 0
                and len(
                    proxy_record()["observation"].get("route", {}).get("targets", [])
                )
                == 2
            )
        )
        assert {fetch(proxy_port).decode().strip() for _ in range(8)} == {
            i["id"] for i in current
        }
        checked(
            "manual_scaling_routes_two_worker_attempts_through_one_stable_proxy_listener"
        )

        command("proxy", "release", "--state-dir", proxy.root, expected=1)
        session.crash_daemon()
        producer.terminate()
        assert producer.wait(timeout=25) == 1
        assert not proxy_record()["closed"]
        assert not pstatus()["bound"] and all(
            process(vmm(instance)) for instance in current
        )
        earlier_actor = proxy_record()["agent"]
        incomplete = spawn(
            proxy,
            cell,
            "proxy",
            "serve",
            "--state-dir",
            proxy.root,
            "--service",
            "web",
            "--publish",
            f"127.0.0.1:{proxy_port}:8080",
        )
        wait(
            lambda: (
                pstatus()["process"]["pid"] == incomplete.pid
                and pstatus()["agent"]["generation"] > earlier_actor["generation"]
            )
        )
        assert not pstatus()["bound"] and proxy_record()["agent"] == earlier_actor
        incomplete.kill()
        incomplete.wait(timeout=5)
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
        wait(
            lambda: any(
                n["id"] == worker_id and n["availability"] == "online" for n in nodes()
            )
        )
        command("proxy", "release", "--state-dir", proxy.root)
        command("proxy", "release", "--state-dir", proxy.root)
        assert proxy_record()["closed"] and not pstatus()["bound"]
        producer = start_proxy()
        wait(lambda: not proxy_record()["closed"])
        checked(
            "a_stopped_proxy_retries_lost_release_confirmation_without_reopening_listeners_and_live_release_is_rejected"
        )

        session.command("cluster", "revoke", proxy_id)
        assert producer.wait(timeout=20) == 1
        assert proxy_record()["closed"]
        assert not pstatus()["bound"]
        assert all(process(vmm(instance)) for instance in current)
        final_vmms = [vmm(instance) for instance in current]
        session.command("workload", "rm", "web")
        wait(lambda: all(not process(identity) for identity in final_vmms))
        checked(
            "revocation_stops_the_proxy_and_accepts_only_its_listener_release_proof_before_normal_service_removal"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve the original feature failure before cleanup
        report["error"] = traceback.format_exc()
    finally:
        try:
            for stream in streams:
                stream.close()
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
        except Exception:  # noqa: BLE001 - retain uncertain state and exact owned process identities
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["result"] != "pass":
        print(report.get("error", report.get("cleanup_error", "test failed")))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
