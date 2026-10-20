#!/usr/bin/env python3
"""Run two enrolled agents against a promoted controller, using real TLS and KVM."""

import argparse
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
    root = Path(scratch.mkdtemp(prefix="cell-ws-", default_dir="/var/tmp"))
    old, new, state = root / "old", root / "new", root / "s"
    unpack(args.older.resolve(), old)
    unpack(args.archive.resolve(), new)
    state.mkdir(mode=0o700)
    os.environ.update(
        PATH=str(new / "bin") + os.pathsep + os.environ["PATH"],
        CELL_CONFIG_DIR=str(root / "config"),
    )
    session = CliSession(
        old / "bin/cell",
        state,
        report_dir,
        True,
        old / "share/cell/guests/builder.json",
    )
    observer = NodeObserver(session)
    agents = []
    observed = []
    report = {
        "result": "failed",
        "checks": [],
        "archive_sha256": digest(args.archive),
        "older_archive_sha256": digest(args.older),
        "driver_sha256": digest(Path(__file__)),
        "cell_override": args.cell is not None,
        "state_root": str(root),
        "actual_separate_machine": False,
        "scope": "two actual agent processes and one controller on one Linux kernel; no remote workload dispatch",
    }

    def checked(label):
        report["checks"].append(label)
        print(f"PASS: {label}", flush=True)

    def command(*argv, expected=0):
        result = subprocess.run(
            [str(session.cell), *map(str, argv)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
            env=session.environment,
        )
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def wait(predicate, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.05)
        raise TimeoutError("expected worker session state did not arrive")

    def worker_status(directory):
        path = directory / "agent-status.json"
        if not path.exists():
            return None
        return json.loads(command("node", "status", "--state-dir", directory).stdout)

    def node(node_id):
        return next(
            row
            for row in json.loads(session.command("cluster", "nodes", "--json"))
            if row["id"] == node_id
        )

    def start_agent(directory, label):
        log = report_dir / (label + ".log")
        with log.open("wb") as output:
            child = subprocess.Popen(
                [
                    str(session.cell),
                    "worker",
                    "--state-dir",
                    str(directory),
                    "--diagnostic-unjailed",
                ],
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=output,
                env=session.environment,
            )
        agents.append(child)
        ticks = int(
            Path(f"/proc/{child.pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
        )
        observed.append({"pid": child.pid, "start_ticks": ticks})

        def ready():
            if child.poll() is not None:
                raise RuntimeError(log.read_text())
            status = worker_status(directory)
            return (
                status
                if status
                and status["process_live"]
                and status["record"]["process"]["pid"] == child.pid
                and status["record"]["state"]["kind"] == "connected"
                else None
            )

        status = wait(ready)
        assert (
            status["process_live"] and status["record"]["process"]["pid"] == child.pid
        )
        return child, status

    def unchanged():
        current = session.inspect("retained")
        assert (
            current["id"] == report["instance"]["id"]
            and current["attempt"] == report["instance"]["attempt"]
        )
        assert process(report["vmm"])
        assert (
            session.command("exec", "retained", "--", "/bin/cat", "/tmp/marker")
            == "retained\n"
        )

    try:
        session.start()
        session.command(
            "image", "import", REPO / "fixtures/oci/hello", "--name", "base"
        )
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
            "base",
            "--",
            "sleep",
            3600,
        )
        report["instance"] = session.inspect("retained")
        session.command(
            "exec",
            "retained",
            "--",
            "/bin/sh",
            "-c",
            "printf 'retained\\n' > /tmp/marker",
        )
        report["vmm"] = json.loads(
            (
                state / "attempts" / report["instance"]["attempt"] / "status.json"
            ).read_bytes()
        )["vmm"]["process"]
        endpoint = f"127.0.0.1:{unused_port()}"
        cluster = json.loads(session.command("cluster", "init", "--endpoint", endpoint))
        profiles = []
        for name in ("one", "two"):
            grant = root / (name + ".json")
            session.command("cluster", "token", "--output", grant)
            directory = root / name
            member = json.loads(
                command(
                    "node", "join", "--state-dir", directory, "--enrollment-file", grant
                ).stdout
            )
            profiles.append((directory, member))
        with sqlite3.connect(state / "cluster/registry.db") as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 1
        session.stop_daemon()
        selected = root / "selected-cell"
        shutil.copyfile(
            args.cell.resolve() if args.cell else new / "bin/cell", selected
        )
        selected.chmod(0o700)
        session.cell = selected
        session.guest_assets = new / "share/cell/guests/builder.json"
        report["cell_sha256"] = digest(selected)
        session.start()
        assert json.loads(session.command("cluster", "inspect")) == cluster
        with sqlite3.connect(state / "cluster/registry.db") as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 2
        unchanged()
        assert all(
            node(member["node"])["availability"] == "never_connected"
            for _, member in profiles
        )
        checked(
            "genuine_registry_one_upgrade_preserves_cluster_credentials_and_the_surviving_local_vm"
        )
        first, before = start_agent(profiles[0][0], "first")
        second, _ = start_agent(profiles[1][0], "second")
        ids = [member["node"] for _, member in profiles]
        assert ids[0] != ids[1]
        wait(
            lambda: all(
                node(identifier)["availability"] == "online" for identifier in ids
            )
        )
        report["first_agent"] = before["record"]["agent"]
        assert all(
            node(identifier)["report"]["boot_id"]
            == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            for identifier in ids
        )
        assert all(
            node(identifier)["report"]["capacity"]["logical_cpus"] > 0
            for identifier in ids
        )
        checked(
            "two_real_agents_report_distinct_identities_actual_capacity_and_live_process_ownership_over_mtls"
        )
        command(
            "worker", "--state-dir", profiles[0][0], "--diagnostic-unjailed", expected=1
        )
        command(
            "--context",
            "unconfigured",
            "worker",
            "--state-dir",
            root / "wrong-target",
            "--diagnostic-unjailed",
            expected=1,
        )
        assert not (root / "wrong-target").exists()
        assert "online" in session.command("cluster", "nodes")
        checked(
            "worker_state_lock_excludes_a_second_agent_and_host_local_commands_reject_remote_target_selection"
        )
        first.terminate()
        assert first.wait(timeout=15) == 0
        disconnected = wait(
            lambda: row if (row := node(ids[0]))["availability"] == "offline" else None
        )
        assert disconnected["observation_age_ms"] < 10_000
        after = worker_status(profiles[0][0])
        assert (
            not after["process_live"] and after["record"]["state"]["kind"] == "stopped"
        )
        unchanged()
        checked(
            "graceful_agent_shutdown_closes_its_session_before_timeout_and_preserves_the_controller_local_vm"
        )
        first, restarted = start_agent(profiles[0][0], "first-restarted")
        assert restarted["record"]["node"] == before["record"]["node"]
        assert (
            restarted["record"]["agent"]["generation"]
            > before["record"]["agent"]["generation"]
        )
        assert restarted["record"]["agent"]["id"] != before["record"]["agent"]["id"]
        checked(
            "agent_restart_preserves_node_identity_and_allocates_a_new_durable_incarnation"
        )
        previous_epoch = node(ids[0])["controller_epoch"]
        session.crash_daemon()
        wait(
            lambda: (
                worker_status(profiles[0][0])["record"]["state"]["kind"]
                == "disconnected"
            )
        )
        assert first.poll() is None and second.poll() is None
        assert process(report["vmm"])
        session.start()
        wait(
            lambda: all(
                node(identifier)["availability"] == "online"
                and node(identifier)["controller_epoch"] > previous_epoch
                for identifier in ids
            )
        )
        unchanged()
        checked(
            "controller_sigkill_preserves_agents_and_vm_and_reconnection_uses_a_later_controller_epoch"
        )
        first.kill()
        first.wait(timeout=5)
        assert not worker_status(profiles[0][0])["process_live"]
        wait(lambda: node(ids[0])["availability"] == "offline", timeout=20)
        assert node(ids[1])["availability"] == "online"
        checked(
            "worker_sigkill_is_detected_from_actual_process_identity_and_heartbeat_expiry_without_hiding_other_workers"
        )
        first, restarted_again = start_agent(profiles[0][0], "first-after-kill")
        assert (
            restarted_again["record"]["agent"]["generation"]
            > restarted["record"]["agent"]["generation"]
        )
        session.command("cluster", "revoke", ids[0])
        assert first.wait(timeout=15) == 1
        assert worker_status(profiles[0][0])["record"]["state"]["kind"] == "unavailable"
        assert (
            node(ids[0])["availability"] == "revoked"
            and node(ids[1])["availability"] == "online"
        )
        checked(
            "revocation_stops_the_affected_agents_authenticated_requests_and_keeps_the_other_worker_online"
        )
        report["result"] = "pass"
    except Exception:  # noqa: BLE001 - preserve failure before cleaning owned processes
        report["error"] = traceback.format_exc()
    finally:
        try:
            for child in agents:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=15)
            if session.daemon is not None and session.daemon.poll() is not None:
                session.start()
            if session.daemon is not None:
                for instance in json.loads(session.command("ps", "--json")):
                    if instance["observed"]["kind"] != "removed":
                        session.command("stop", instance["id"])
                        session.command("rm", instance["id"])
        except Exception:  # noqa: BLE001 - retain uncertain state and teardown evidence
            report["cleanup_error"] = traceback.format_exc()
            report["result"] = "failed"
        session.stop_daemon()
        report["processes"] = observer.stop() + observed
        if any(process(identity) for identity in report["processes"]):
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
