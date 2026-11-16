"""Keep lifecycle intent and original cleanup ownership through a peer outage."""

import json
import sqlite3
import subprocess
import time
import uuid

from restricted_ownership import live
from test_egress_proxy import end


def run(session, root, report, instance, execution_state, peer_path, action, replace):
    def command(*args):
        return json.loads(session.command(*args))

    def count():
        return json.loads((root / "broker-observed.json").read_text())["requests"]

    directory = execution_state / "attempts" / instance["attempt"]
    lease = json.loads((directory / "network.json").read_text())
    snapshot = json.loads((directory / "status.json").read_text())
    owned = [
        lease[key]
        for key in ("supervisor", "proxy", "dns", "gateway")
        if lease.get(key)
    ]
    owned.append(snapshot["runtime"]["process"])
    handle = lease["uplink"]["restricted"]["authority"]["handle"]
    workload = command("workload", "inspect", "restricted-service")["workload"]["id"]
    request = str(uuid.uuid4())
    arguments = (
        ["stop", instance["id"], "--request-id", request]
        if action == "stop"
        else ["workload", "rm", workload, "--request-id", request, "--json"]
    )
    for name in ("broker-stall-open", "broker-stall-closed"):
        (root / name).unlink(missing_ok=True)
    before_count = count()
    session.command(
        "exec",
        instance["id"],
        "--",
        "/bin/sh",
        "-c",
        "echo request > /state/stall-request",
    )
    session.wait(lambda: (root / "broker-stall-open").exists(), timeout=8)
    before = command("egress", "status", instance["id"])
    assert len(before["open_operations"]) == 1
    operation = before["open_operations"][0]
    assert operation["state"]["kind"] == "dispatched"
    assert count() == before_count + 1
    destination = report / "cleanup-outage.json"
    evidence = {
        "action": action,
        "request": request,
        "before": before,
        "instance": instance,
        "lease": lease,
        "snapshot": snapshot,
    }
    client = None
    print(
        f"CLEANUP: accepting {action} while the original worker is unreachable",
        flush=True,
    )
    peer_path.partition()
    try:
        client = subprocess.Popen(
            [session.cell, "--socket", session.socket_path, *arguments],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        # Workload removal first stops its instance and removes it only after confirmed termination.
        desired = "stopped"
        pending = session.wait(
            lambda: (
                value
                if (value := session.inspect(instance["id"]))["desired"] == desired
                else None
            ),
            timeout=15,
        )
        if action == "remove":
            assert (
                command("workload", "inspect", workload)["workload"]["state"]["kind"]
                == "deleting"
            )
        session.wait(lambda: (root / "broker-stall-closed").exists(), timeout=8)
        time.sleep(3)
        assert all(live(process) for process in owned)
        assert client.poll() != 0, "lifecycle completion preceded actual termination"
        with sqlite3.connect(
            f"file:{execution_state / 'worker.db'}?mode=ro", uri=True
        ) as database:
            row = database.execute(
                "SELECT record FROM attempts WHERE id=?", (instance["attempt"],)
            ).fetchone()
        journal = json.loads(row[0])
        assert journal["cleanup"] == "pending"
        blocked = command("egress", "grant", handle["grant"], "--details")
        assert (
            blocked["grant"]["usage"]["requests"]
            == before["grant"]["usage"]["requests"]
        )
        assert blocked["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
        assert blocked["grant"]["usage"]["active"] > 0
        evidence.update(
            {
                "pending_intent": pending,
                "worker_journal_while_unreachable": journal,
                "blocked_authority": blocked,
            }
        )
        destination.write_text(json.dumps(evidence, indent=2) + "\n")
        # Ending this CLI observation does not cancel the committed intent.
        end(client)
        client = None
        session.crash_daemon()
        session.start()
        recovered = session.inspect(instance["id"])
        assert recovered["desired"] == desired
        assert recovered["attempt"] == instance["attempt"]
        assert recovered["operation"] == pending["operation"]
        assert all(live(process) for process in owned)
        assert count() == before_count + 1
        evidence["recovered_intent"] = recovered
        destination.write_text(json.dumps(evidence, indent=2) + "\n")
    finally:
        peer_path.heal()
        end(client)
    # Reuse the accepted lifecycle identity after transport and observer loss.
    session.command(*arguments, timeout=60)
    session.wait(lambda: not any(live(process) for process in owned), timeout=15)
    if action == "remove":
        session.wait(
            lambda: all(
                value["id"] != workload for value in command("workload", "ls", "--json")
            ),
            timeout=30,
        )
    after = session.wait(
        lambda: (
            value
            if not (value := command("egress", "grant", handle["grant"], "--details"))[
                "open_operations"
            ]
            and value["grant"]["state"]["kind"] == "revoked"
            else None
        ),
        timeout=20,
    )
    uncertain = command(
        "egress", "operations", handle["grant"], "--state", "uncertain"
    )["operations"]
    retained = next(value for value in uncertain if value["id"] == operation["id"])
    assert retained["deadline_millis"] == operation["deadline_millis"]
    assert after["grant"]["usage"]["requests"] == before["grant"]["usage"]["requests"]
    assert after["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
    assert count() == before_count + 1
    table = "cell_" + instance["attempt"].replace("-", "")
    assert (
        table
        not in subprocess.run(
            ["nft", "-j", "list", "tables"], check=True, capture_output=True, timeout=5
        ).stdout.decode()
    )
    replacement = replace()
    assert replacement["attempt"] != instance["attempt"]
    assert (replacement["id"] == instance["id"]) == (action == "stop")
    new = command("egress", "status", replacement["id"])
    assert new["grant"]["id"] != handle["grant"]
    assert count() == before_count + 2
    session.command(
        "exec",
        replacement["id"],
        "--",
        "/bin/sh",
        "-c",
        '/bin/busybox wget -T 3 -Y off -O /state/after-cleanup --post-data=fixture "$CELL_BROKER_URL/api/v1/stream"',
    )
    assert count() == before_count + 3
    evidence.update(
        {
            "after_cleanup": after,
            "retained_operation": retained,
            "replacement": replacement,
            "replacement_authority": new,
            "original_processes_ended": not any(live(process) for process in owned),
            "broker_requests_after_explicit_mutation": count(),
        }
    )
    destination.write_text(json.dumps(evidence, indent=2) + "\n")
    print(
        f"CLEANUP: retained {action} completed after reconnect without replay",
        flush=True,
    )
    return replacement
