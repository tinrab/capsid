"""Interrupt role authority while a real service owns a dispatched broker call."""

import json
import subprocess
import time

from test_egress_proxy import wait_for


def run(
    session,
    root,
    report,
    instance,
    execution_state,
    worker_role,
    restart_worker,
    peer_path=None,
):
    grant_path = execution_state / "attempts" / instance["attempt"] / "network.json"
    status_path = grant_path.with_name("status.json")
    original_lease = json.loads(grant_path.read_text())
    original_status = json.loads(status_path.read_text())
    checks, observations = [], []

    def command(*args):
        return json.loads(session.command(*args))

    def inspect():
        return command("egress", "status", instance["id"])

    def broker_count():
        return json.loads((root / "broker-observed.json").read_text())["requests"]

    def exec_guest(*args):
        return subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "exec",
                instance["id"],
                "--",
                *args,
            ],
            capture_output=True,
            text=True,
            timeout=15,
            env=session.environment,
        )

    def closed(operation):
        value = inspect()
        retained = command(
            "egress", "operations", value["grant"]["id"], "--state", "uncertain"
        )
        return (
            value
            if not value["open_operations"]
            and any(item["id"] == operation for item in retained["operations"])
            else None
        )

    if peer_path is not None:
        print(
            "RECOVERY: partitioning the selected peer path beyond grant expiry",
            flush=True,
        )
        for name in ("broker-stall-open", "broker-stall-closed"):
            (root / name).unlink(missing_ok=True)
        count = broker_count()
        session.wait(
            lambda: (
                value
                if (value := inspect())["grant"]["deadline_millis"] / 1000 - time.time()
                > 15
                else None
            ),
            timeout=20,
        )
        session.command(
            "exec",
            instance["id"],
            "--",
            "/bin/sh",
            "-c",
            "rm -f /state/partition-stop /state/outage-probes /state/stall-status; "
            "touch /state/partition-probe; echo request > /state/stall-request",
        )
        wait_for(lambda: (root / "broker-stall-open").exists(), timeout=8)
        before = inspect()
        assert len(before["open_operations"]) == 1
        operation = before["open_operations"][0]
        assert operation["state"]["kind"] == "dispatched"
        assert broker_count() == count + 1
        assert before["grant"]["deadline_millis"] / 1000 - time.time() > 10
        path_before = peer_path.observe()
        peer_path.partition()
        try:
            wait_for(lambda: (root / "broker-stall-closed").exists(), timeout=8)
            expired_at = before["grant"]["deadline_millis"] / 1000
            # The controller's Unix API remains reachable while all selected
            # peer TCP traffic is dropped. It cannot contact the worker.
            wait_for(lambda: time.time() >= expired_at + 5, timeout=70)
            offline = inspect()
            assert time.time() * 1000 > offline["grant"]["deadline_millis"]
            assert (
                offline["grant"]["usage"]["requests"]
                == before["grant"]["usage"]["requests"]
            )
            assert (
                offline["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
            )
            assert broker_count() == count + 1
            status = json.loads(status_path.read_text())
            assert status["vmm"] == original_status["vmm"]
            healed_at = time.time()
            (report / "partition-before-heal.json").write_text(
                json.dumps(
                    {
                        "before": before,
                        "offline": offline,
                        "status": status,
                        "original_status": original_status,
                        "path": path_before,
                        "healed_at": healed_at,
                    },
                    indent=2,
                )
                + "\n"
            )
        finally:
            peer_path.heal()

        stop_observations = []

        def stop_probes():
            try:
                result = exec_guest("/bin/busybox", "touch", "/state/partition-stop")
                if result.returncode == 0:
                    return True
                error = result.stderr[-2048:]
            except subprocess.TimeoutExpired:
                # This fixture mutation is idempotent; the CLI observer's
                # timeout does not establish failure of the guest command.
                error = "CLI observer timed out"
            if not stop_observations or stop_observations[-1]["error"] != error:
                stop_observations.append({"at": time.time(), "error": error})
                (report / "partition-observers.json").write_text(
                    json.dumps(stop_observations, indent=2) + "\n"
                )
                print(f"RECOVERY: guest observer: {error.strip()}", flush=True)
            time.sleep(1)
            return False

        session.wait(stop_probes, timeout=60)
        probe_bytes = session.command(
            "exec", instance["id"], "--", "/bin/cat", "/state/outage-probes"
        )
        probes = [tuple(map(int, row.split())) for row in probe_bytes.splitlines()]
        expired_probes = [
            (at, code) for at, code in probes if expired_at < at < healed_at - 1
        ]
        assert expired_probes and all(code != 0 for _, code in expired_probes), probes
        after = session.wait(lambda: closed(operation["id"]), timeout=20)
        retained = command(
            "egress", "operations", after["grant"]["id"], "--state", "uncertain"
        )["operations"]
        prior = next(value for value in retained if value["id"] == operation["id"])
        assert prior["deadline_millis"] == operation["deadline_millis"]
        assert after["grant"]["id"] == before["grant"]["id"]
        assert after["grant"]["generation"] == before["grant"]["generation"]
        assert (
            after["grant"]["usage"]["requests"] >= before["grant"]["usage"]["requests"]
        )
        assert after["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
        session.wait(
            lambda: (
                exec_guest(
                    "/bin/busybox",
                    "wget",
                    "-T",
                    "3",
                    "-Y",
                    "on",
                    "-O",
                    "/state/recovered-page",
                    "http://page.fixture.test/",
                ).returncode
                == 0
            ),
            timeout=45,
        )
        session.command(
            "exec",
            instance["id"],
            "--",
            "/bin/sh",
            "-c",
            '/bin/busybox wget -Y off -O /state/recovered-stream --post-data=fixture "$CELL_BROKER_URL/api/v1/stream"',
        )
        assert broker_count() == count + 2
        current_lease = json.loads(grant_path.read_text())
        current_status = json.loads(status_path.read_text())
        assert current_status["vmm"] == original_status["vmm"]
        for key in ("supervisor", "proxy", "dns", "gateway"):
            assert current_lease.get(key) == original_lease.get(key)
        observations.append(
            {
                "role": "peer_partition",
                "path": path_before,
                "before": before,
                "offline": offline,
                "after_cleanup": after,
                "expired_probes": expired_probes,
                "healed_at": healed_at,
                "retained_operation": prior,
                "broker_requests_after_new_work": broker_count(),
            }
        )
        checks.append(
            "peer_partition_beyond_expiry_denies_traffic_preserves_credit_deadlines_and_uncertainty_without_replacement"
        )
        (report / "recovery.json").write_text(json.dumps(observations, indent=2) + "\n")
        print(
            "RECOVERY: selected peer path recovered after authorization expiry",
            flush=True,
        )

    for role in ["controller", "worker"] if worker_role else ["controller"]:
        print(f"RECOVERY: interrupting {role} with an active broker call", flush=True)
        for name in ("broker-stall-open", "broker-stall-closed"):
            (root / name).unlink(missing_ok=True)
        count = broker_count()
        session.command(
            "exec",
            instance["id"],
            "--",
            "/bin/sh",
            "-c",
            "rm -f /state/stall-status; echo request > /state/stall-request",
        )
        wait_for(lambda: (root / "broker-stall-open").exists(), timeout=8)
        before = inspect()
        assert len(before["open_operations"]) == 1
        operation = before["open_operations"][0]
        assert operation["state"]["kind"] == "dispatched"
        assert operation["target"]["route"] == "live"
        assert broker_count() == count + 1

        def offline():
            # The upstream's own stall deadline is twenty seconds. Earlier EOF
            # establishes that Cell collected the stream while authority was absent.
            wait_for(lambda: (root / "broker-stall-closed").exists(), timeout=8)
            assert broker_count() == count + 1

        if role == "controller":
            session.crash_daemon()
            offline()
            session.start()
        else:
            old = next(
                item
                for item in command("cluster", "nodes", "--json")
                if item["id"] == instance["worker"]
            )
            worker_role.daemon = restart_worker(offline)

            def fresh():
                if worker_role.daemon.poll() is not None:
                    raise RuntimeError("restarted worker exited; inspect worker.log")
                return any(
                    item["id"] == instance["worker"]
                    and item["availability"] == "online"
                    and item["agent"] != old["agent"]
                    for item in command("cluster", "nodes", "--json")
                )

            session.wait(fresh, timeout=30)

        after = session.wait(lambda: closed(operation["id"]), timeout=15)
        assert after["grant"]["id"] == before["grant"]["id"]
        assert after["grant"]["generation"] == before["grant"]["generation"]
        assert after["grant"]["policy"] == before["grant"]["policy"]
        assert (
            after["grant"]["usage"]["requests"] == before["grant"]["usage"]["requests"]
        )
        assert after["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
        assert after["grant"]["usage"]["active"] == 0

        def read_stall_status():
            try:
                result = exec_guest("/bin/cat", "/state/stall-status")
                return result.stdout.strip() if result.returncode == 0 else None
            except subprocess.TimeoutExpired:
                return None

        assert session.wait(read_stall_status, timeout=30) != "0"

        # Retrying this read is safe. Authorization polling backs off to at most
        # thirty seconds; each authority RPC has its own three-second deadline.
        session.wait(
            lambda: (
                exec_guest(
                    "/bin/busybox",
                    "wget",
                    "-T",
                    "3",
                    "-Y",
                    "on",
                    "-O",
                    "/state/recovered-page",
                    "http://page.fixture.test/",
                ).returncode
                == 0
            ),
            timeout=45,
        )
        session.command(
            "exec",
            instance["id"],
            "--",
            "/bin/sh",
            "-c",
            '/bin/busybox wget -Y off -O /state/recovered-stream --post-data=fixture "$CELL_BROKER_URL/api/v1/stream"',
        )
        assert broker_count() == count + 2
        value = session.inspect(instance["id"])
        assert (
            value["attempt"] == instance["attempt"]
            and value["observed"]["kind"] == "running"
        )
        current_lease = json.loads(grant_path.read_text())
        current_status = json.loads(status_path.read_text())
        for key in ("supervisor", "proxy", "dns", "gateway"):
            assert current_lease.get(key) == original_lease.get(key), (role, key)
        assert current_status["vmm"] == original_status["vmm"]
        assert current_status["supervisor"] == original_status["supervisor"]
        observations.append(
            {
                "role": role,
                "before": before,
                "after_cleanup": after,
                "broker_requests_after_new_work": broker_count(),
            }
        )
        checks.append(
            f"{role}_restart_preserves_vm_grant_charges_uncertainty_and_no_broker_replay"
        )
        (report / "recovery.json").write_text(json.dumps(observations, indent=2) + "\n")
        print(
            f"RECOVERY: {role} recovered the same service and new credentialed work",
            flush=True,
        )

    (report / "recovery.json").write_text(json.dumps(observations, indent=2) + "\n")
    return checks
