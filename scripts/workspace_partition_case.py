"""Writer-control loss with an established data stream in the three-VM lab."""

import json
import time

from acceptance_process import process


def writer_control_partition(
    session,
    network,
    client_node,
    client_root,
    storage_root,
    prepared,
    workspace,
    binding,
    client,
    instances,
    report,
    checked,
):
    reader_name = "workspace-partition-reader"
    storage = session.inspect(workspace["storage"])

    def owner(root, instance):
        return json.loads(
            (root / "attempts" / instance["attempt"] / "status.json").read_bytes()
        )["vmm"]["process"]

    writer_owner = owner(client_root, client)
    storage_owner = owner(storage_root, storage)
    instances.append(reader_name)
    session.command(
        "run",
        "-d",
        "--name",
        reader_name,
        "--prepared",
        prepared,
        "--memory-mib",
        256,
        "--writable-mib",
        64,
        timeout=300,
    )
    reader = session.wait(
        lambda: (
            value
            if (value := session.inspect(reader_name))["observed"]["kind"] == "running"
            else None
        ),
        timeout=60,
    )
    reader_owner = owner(session.root, reader)

    def execute(name, *argv):
        return session.command("exec", name, "--", *argv)

    def attachment(value):
        return json.loads(session.command("workspace", "attachment", value["id"]))

    def mounted(value):
        return session.wait(
            lambda: (
                current
                if (current := attachment(value))["execution"]["mount"]["kind"]
                == "mounted"
                else None
            ),
            timeout=40,
        )

    def attach(instance, target, *, write=False):
        return mounted(
            json.loads(
                session.command(
                    "workspace",
                    "attach",
                    workspace["id"],
                    "--instance",
                    instance["id"],
                    "--attempt",
                    instance["attempt"],
                    "--target",
                    target,
                    *(["--write"] if write else []),
                )
            )
        )

    def detached(value):
        return session.wait(
            lambda: (
                current
                if (current := attachment(value))["execution"]["grant"]["kind"]
                == "revoked"
                and current["execution"]["mount"]["kind"] == "detached"
                else None
            ),
            timeout=40,
        )

    def worker():
        return next(
            row
            for row in json.loads(session.command("cluster", "nodes", "--json"))
            if row["id"] == client_node
        )

    def connection():
        return json.loads((client_root / "agent-status.json").read_bytes())["state"][
            "kind"
        ]

    def progress():
        return int(execute(reader_name, "cat", "/workspaces/result/control-progress"))

    reader_binding = attach(reader, "/workspaces/result")
    previous = mounted(binding)
    execute(
        client["id"],
        "/bin/workspace-probe",
        "publish",
        "/workspaces/result/control-progress",
        "0",
    )
    # Redirect all three descriptors so the exec finishes while its producer lives.
    # No new guest exec or attachment is needed during the control partition.
    execute(
        client["id"],
        "/bin/sh",
        "-c",
        "(/bin/sh -c 'i=1; while test $i -le 120; do "
        "/bin/workspace-probe publish /workspaces/result/control-progress $i || "
        "{ echo fenced > /state/control-writer-status; exit 77; }; "
        "i=$((i + 1)); /bin/busybox sleep 1; done; "
        "echo finished > /state/control-writer-status') "
        "</dev/null >/state/control-writer.log 2>&1 &",
    )
    session.wait(lambda: progress() > 0, timeout=10)
    evidence = {
        "writer_attempt": client["attempt"],
        "storage_attempt": storage["attempt"],
        "reader_attempt": reader["attempt"],
        "old_attachment": previous["id"],
        "old_grant": previous["execution"]["id"],
    }
    report["workspace_control_partition"] = evidence
    started = time.monotonic()
    with network.control_partition(1) as traffic:
        evidence["traffic"] = traffic
        session.wait(
            lambda: (
                connection() == "disconnected" and worker()["availability"] == "offline"
            ),
            timeout=35,
        )
        evidence["offline_seconds"] = time.monotonic() - started
        before = progress()
        after = session.wait(
            lambda: value if (value := progress()) > before else None, timeout=10
        )
        evidence["progress_while_offline"] = [before, after]
        assert (
            process(writer_owner) and process(storage_owner) and process(reader_owner)
        )
        assert session.inspect(client["id"])["attempt"] == client["attempt"]
        assert session.inspect(storage["id"])["attempt"] == storage["attempt"]
        assert attachment(previous)["execution"]["grant"]["kind"] == "active"
        rejected = session.execute(
            "workspace",
            "attach",
            workspace["id"],
            "--instance",
            reader["id"],
            "--attempt",
            reader["attempt"],
            "--target",
            "/workspaces/replacement",
            "--write",
            expected=1,
        )
        assert "writer" in rejected.stderr.lower(), rejected.stderr
        evidence["replacement_blocked"] = rejected.stderr.strip()
        checked(
            "writer_control_loss_preserves_established_data_and_blocks_a_second_writer"
        )

        session.command("workspace", "detach", previous["id"], "--revoke")
        fenced = session.wait(
            lambda: (
                current
                if (current := attachment(previous))["execution"]["grant"]["kind"]
                == "revoked"
                else None
            ),
            timeout=35,
        )
        assert worker()["availability"] == "offline"
        evidence["storage_confirmed_fence"] = fenced["execution"]
        replacement = attach(reader, "/workspaces/replacement", write=True)
        execute(
            reader_name,
            "/bin/workspace-probe",
            "publish",
            "/workspaces/replacement/replacement",
            "fenced-replacement",
        )
        assert (
            execute(reader_name, "cat", "/workspaces/result/replacement")
            == "fenced-replacement"
        )
        evidence["replacement_grant"] = replacement["execution"]["id"]
        session.command("workspace", "detach", replacement["id"], "--revoke")
        detached(replacement)
        checked("storage_fences_the_offline_writer_before_replacement_admission")

    counters = {
        row["counter"]["name"]: row["counter"]["packets"]
        for row in traffic["rules"]["nftables"]
        if "counter" in row
    }
    assert counters["new_denied"] > 0 and counters["established_allowed"] > 0, counters

    # Heartbeats, worker registration and the relay's acknowledged route map
    # recover independently. Exec requires all three, as relay::select does.
    def reconnected():
        current = worker()
        outbound = json.loads((client_root / "outbound-status.json").read_bytes())
        relays = json.loads(session.command("cluster", "relays"))
        evidence["reconnection_observation"] = {
            "worker": current,
            "outbound": outbound,
            "relays": relays,
        }
        return (
            connection() == "connected"
            and current["availability"] == "online"
            and current["report"]["ingress"]["connected"]
            and outbound["connected"]
            and any(
                relay["node"] == report["relay"]["node"]
                and relay["online"]
                and relay["acknowledged_workers"] == 2
                for relay in relays
            )
        )

    session.wait(reconnected, timeout=40)
    detached(previous)
    session.wait(
        lambda: (
            execute(
                client["id"],
                "/bin/sh",
                "-c",
                "if test -f /state/control-writer-status; then cat /state/control-writer-status; fi",
            ).strip()
            == "fenced"
        ),
        timeout=15,
    )
    execute(
        client["id"],
        "/bin/workspace-probe",
        "assert-data-denied",
        previous["id"],
        previous["execution"]["id"],
    )
    fresh = attach(client, "/workspaces/result", write=True)
    assert fresh["execution"]["id"] != previous["execution"]["id"]
    assert execute(client["id"], "cat", "/workspaces/result/value") == "outbound-data"
    assert process(writer_owner) and process(storage_owner)
    assert session.inspect(client["id"])["attempt"] == client["attempt"]
    assert session.inspect(storage["id"])["attempt"] == storage["attempt"]
    session.command("workspace", "detach", reader_binding["id"])
    detached(reader_binding)
    session.command("stop", reader_name)
    session.wait(lambda: not process(reader_owner), timeout=15)
    session.command("rm", reader_name)
    instances.remove(reader_name)
    evidence["fresh_grant"] = fresh["execution"]["id"]
    evidence["seconds"] = time.monotonic() - started
    checked(
        "writer_reconnect_rejects_old_authority_and_recovers_without_new_vm_attempts"
    )
    return fresh
