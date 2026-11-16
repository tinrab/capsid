"""Replace a failed execution only after collecting its original owned resources."""

import json
import os
import signal
import sqlite3
import subprocess
import uuid
from pathlib import Path

from cli_session import UnixHTTP


def live(record):
    try:
        fields = (
            Path(f"/proc/{record['pid']}/stat").read_text().rsplit(")", 1)[1].split()
        )
        return fields[0] != "Z" and int(fields[19]) == record["start_ticks"]
    except FileNotFoundError:
        return False


def run(session, root, report, instance, execution_state, failure, replace):
    def command(*args):
        return json.loads(session.command(*args))

    def count():
        return json.loads((root / "broker-observed.json").read_text())["requests"]

    def tables():
        return subprocess.run(
            ["nft", "-j", "list", "tables"], check=True, capture_output=True, timeout=5
        ).stdout.decode()

    directory = execution_state / "attempts" / instance["attempt"]
    lease = json.loads((directory / "network.json").read_text())
    snapshot = json.loads((directory / "status.json").read_text())
    context = lease["uplink"]["restricted"]["authority"]
    handle = context["handle"]

    def rpc(path, payload):
        connection = UnixHTTP(context["api_socket"])
        try:
            connection.request(
                "POST", path, json.dumps(payload), {"Content-Type": "application/json"}
            )
            response = connection.getresponse()
            status = response.status
            body = response.read()
            return status, body
        finally:
            connection.close()

    owned = [
        lease[key]
        for key in ("supervisor", "proxy", "dns", "gateway")
        if lease.get(key)
    ]
    owned.append(snapshot["runtime"]["process"])
    table = "cell_" + instance["attempt"].replace("-", "")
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
    selected = lease[failure]
    print(
        f"OWNERSHIP: killing owned {failure} with a dispatched broker mutation",
        flush=True,
    )
    descriptor = os.pidfd_open(selected["pid"])
    try:
        assert live(selected), selected
        signal.pidfd_send_signal(descriptor, signal.SIGKILL)
    finally:
        os.close(descriptor)
    session.wait(lambda: (root / "broker-stall-closed").exists(), timeout=8)
    session.wait(lambda: not any(live(process) for process in owned), timeout=20)
    with sqlite3.connect(
        f"file:{execution_state / 'worker.db'}?mode=ro", uri=True
    ) as database:
        row = database.execute(
            "SELECT record FROM attempts WHERE id=?", (instance["attempt"],)
        ).fetchone()
    retained_journal = json.loads(row[0]) if row else None
    retained_table = table in tables()
    if retained_table:
        assert retained_journal and retained_journal["cleanup"] == "pending"
    evidence = {
        "failure": failure,
        "original_instance": instance,
        "lease": lease,
        "snapshot": snapshot,
        "before": before,
        "journal_after_death": retained_journal,
        "network_reservation_after_death": retained_table,
        "original_processes_ended": not any(live(process) for process in owned),
    }
    destination = report / "owner-failure.json"
    destination.write_text(json.dumps(evidence, indent=2) + "\n")
    fenced = session.wait(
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
    assert table not in tables()
    status, _ = rpc("/v1/egress/local", {"handle": handle, "action": {"kind": "check"}})
    assert status in (403, 404, 409), status
    evidence["fenced_before_replacement"] = fenced
    evidence["old_owner_rejected_before_replacement"] = status
    destination.write_text(json.dumps(evidence, indent=2) + "\n")
    replacement = replace()
    assert replacement["attempt"] != instance["attempt"]
    assert replacement["id"] != instance["id"]
    session.wait(lambda: table not in tables(), timeout=15)
    assert not any(live(process) for process in owned)
    old = session.wait(
        lambda: (
            value
            if not (value := command("egress", "grant", handle["grant"], "--details"))[
                "open_operations"
            ]
            and value["grant"]["state"]["kind"] == "revoked"
            else None
        ),
        timeout=15,
    )
    retained = command("egress", "operations", handle["grant"], "--state", "uncertain")[
        "operations"
    ]
    closed = next(value for value in retained if value["id"] == operation["id"])
    assert closed["deadline_millis"] == operation["deadline_millis"]
    assert old["grant"]["usage"]["requests"] == before["grant"]["usage"]["requests"]
    assert old["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
    assert count() == before_count + 2
    new = command("egress", "status", replacement["id"])
    assert new["grant"]["id"] != handle["grant"]

    rejected = {}
    for action in [
        {"kind": "check"},
        {"kind": "renew", "request_id": str(uuid.uuid4())},
        {"kind": "reserve", "id": str(uuid.uuid4()), "target": operation["target"]},
        {
            "kind": "credit",
            "id": operation["id"],
            "through_bytes": operation["bytes"] + 4096,
        },
        {"kind": "dispatch", "id": operation["id"]},
    ]:
        status, _ = rpc("/v1/egress/local", {"handle": handle, "action": action})
        assert status in (403, 404, 409), (action["kind"], status)
        rejected[action["kind"]] = status
    status, _ = rpc(
        "/v1/egress/credential",
        {"version": 1, "handle": handle, "operation": operation["id"]},
    )
    assert status in (403, 404, 409), status
    rejected["credential"] = status
    status, body = rpc(
        "/v1/egress/local",
        {
            "handle": handle,
            "action": {
                "kind": "cancel",
                "id": operation["id"],
                "target": operation["target"],
            },
        },
    )
    assert status == 200
    acknowledgement = json.loads(body)["reply"]["value"]
    assert acknowledgement == closed
    replay = subprocess.run(
        [
            session.cell,
            "internal",
            "network-proxy",
            "--state-dir",
            execution_state,
            "--attempt",
            instance["attempt"],
        ],
        capture_output=True,
        timeout=10,
        env=session.environment,
    )
    assert replay.returncode != 0
    assert (
        command("egress", "status", replacement["id"])["grant"]["usage"]
        == new["grant"]["usage"]
    )
    assert command("egress", "grant", handle["grant"])["usage"] == old["grant"]["usage"]
    assert count() == before_count + 2
    session.command(
        "exec",
        replacement["id"],
        "--",
        "/bin/sh",
        "-c",
        '/bin/busybox wget -T 3 -Y off -O /state/after-owner-failure --post-data=fixture "$CELL_BROKER_URL/api/v1/stream"',
    )
    assert count() == before_count + 3
    evidence.update(
        {
            "replacement": replacement,
            "old_after_cleanup": old,
            "retained_operation": closed,
            "replacement_authority": new,
            "rejected_old_owner_actions": rejected,
            "cleanup_acknowledgement": acknowledgement,
            "old_kernel_reservation_collected": table not in tables(),
            "broker_requests_after_explicit_mutation": count(),
        }
    )
    destination.write_text(json.dumps(evidence, indent=2) + "\n")
    print(f"OWNERSHIP: {failure} death collected and old authority fenced", flush=True)
    return replacement
