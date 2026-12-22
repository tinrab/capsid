"""Recovery, cancellation, retry, and replay cases for the real-VM group lab."""

import sqlite3
import time
import uuid

from acceptance_process import process, resources
from cli_session import FAILURE


def remove(lab, group):
    lab.session.command("--json", "job-group", "rm", group)
    lab.wait(lambda: lab.inspect(group)["progress"] == "removed", timeout=120)
    assert all(
        not process(record)
        for record in lab.monitor.seen.values()
        if record["group"] == group
    )


def replay_without_response(lab, path, body, committed):
    """Observe acceptance independently, then discard the unread HTTP reply."""
    connection = lab.session.send(path, body)
    try:
        lab.wait(committed)
    finally:
        connection.close()


def recovery_and_cancel(lab):
    create, cancel, cleanup = [str(uuid.uuid4()) for _ in range(3)]
    group = lab.create("recovery", request=create)["group"]["id"]
    for index in range(12):
        lab.submit(
            group,
            f"recovery-{index}",
            "echo retained > /tmp/result; /bin/busybox sync; "
            "while [ ! -e /tmp/release ]; do sleep 0.1; done; sleep 2",
            timeout_ms=180000,
        )
    original = lab.running(group, 4)
    active = [member for member in original["members"] if member["admitted"]]
    attempts = {member["workload"]: member["attempt"] for member in active}
    owner = lab.workers[0]
    lost = [member for member in active if member["worker"] == owner.node]
    healthy = [member for member in active if member["worker"] != owner.node]
    assert len(lost) == len(healthy) == 2
    owner.daemon.terminate()
    owner.daemon.wait(timeout=30)
    assert all(process(lab.monitor.seen[attempt]) for attempt in attempts.values())
    lab.start_worker(0)
    lab.online()
    current = lab.inspect(group)
    assert current["occupied"] == 4 and current["queued"] == 8
    assert attempts == {
        member["workload"]: member["attempt"]
        for member in current["members"]
        if member["admitted"]
    }
    lab.check(
        "a worker daemon restart keeps running VMs, their attempts, and the slots of the group"
    )

    with lab.network.worker_partition(0):
        lab.wait(lambda: lab.inspect(group)["progress"] == "unknown", timeout=60)
        uncertain = lab.inspect(group)
        assert uncertain["occupied"] == 4 and uncertain["queued"] == 8
        assert all(process(lab.monitor.seen[member["attempt"]]) for member in lost)
        lab.session.execute(
            "--json", "job-group", "wait", group, "--timeout", "1s", expected=125
        )
        for member in healthy:
            lab.session.command(
                "exec", member["instance"], "--", "/bin/touch", "/tmp/release"
            )

        def replacements_running():
            current = lab.inspect(group)
            replacements = [
                member
                for member in current["members"]
                if member["workload"] not in attempts and member["instance"]
            ]
            return (
                current
                if len(replacements) == 2
                and all(
                    member["admitted"]
                    and member["attempt"] in lab.monitor.seen
                    and process(lab.monitor.seen[member["attempt"]])
                    and member["run"]["state"]["kind"] == "watching"
                    for member in replacements
                )
                else None
            )

        # Keep the replacement jobs alive so the queue cannot advance between
        # this snapshot and cancellation acceptance.
        uncertain = lab.wait(replacements_running, timeout=90)
        for member in lost:
            current = next(
                value
                for value in uncertain["members"]
                if value["workload"] == member["workload"]
            )
            assert current["admitted"] and current["attempt"] == member["attempt"]
            assert current["run"]["attempts"] == 1
            assert process(lab.monitor.seen[member["attempt"]])
        lab.check(
            "a partitioned worker keeps its unknown attempts while a healthy one starts queued jobs"
        )
        never_started = {
            member["workload"]
            for member in uncertain["members"]
            if member["instance"] is None
        }
        assert never_started, "cancellation case requires queued work"
        assert all(
            not member["admitted"]
            for member in uncertain["members"]
            if member["workload"] in never_started
        )
        lab.report["cancellation"] = {"before": uncertain}
        lab.save()
        replay_without_response(
            lab,
            "/v1/job-groups/recovery/cancel",
            {"request_id": cancel},
            lambda: lab.inspect(group)["group"]["state"] == "cancelling",
        )
        accepted = lab.inspect(group)
        assert accepted["group"]["state"] == "cancelling"
        assert all(
            member["instance"] is None and member["run"]["attempts"] == 0
            for member in accepted["members"]
            if member["workload"] in never_started
        )
        lab.report["cancellation"]["accepted"] = accepted
        lab.save()
        lab.session.stop_daemon()
        lab.session.start()
        assert lab.inspect(group)["group"]["state"] == "cancelling"
        assert all(process(lab.monitor.seen[member["attempt"]]) for member in lost)
        lab.session.command(
            "--json", "job-group", "cancel", "recovery", "--request-id", cancel
        )
    lab.online()
    lab.wait(lambda: lab.inspect(group)["progress"] == "cancelled", timeout=120)
    cancelled = lab.inspect(group)
    lab.report["cancellation"]["finished"] = cancelled
    lab.save()
    assert cancelled["occupied"] == cancelled["queued"] == 0
    assert all(
        member["instance"] is None
        for member in cancelled["members"]
        if member["workload"] in never_started
    )
    assert all(not process(lab.monitor.seen[member["attempt"]]) for member in lost)
    lab.session.execute("--json", "job-group", "wait", group, expected=130)
    lab.check(
        "a cancellation survives a controller restart and waits for the VMs of a partitioned worker"
    )
    target = lab.output / "cancelled-result"
    lab.session.command("cp", f"{lost[0]['instance']}:/tmp/result", target)
    assert target.read_text() == "retained\n"
    lab.session.execute(
        "workload", "retry", lost[0]["workload"], "--detach", expected=FAILURE
    )
    replay_without_response(
        lab,
        "/v1/job-groups/recovery/remove",
        {"request_id": cleanup},
        lambda: lab.inspect(group)["group"]["state"] in {"removing", "removed"},
    )
    lab.wait(lambda: lab.inspect(group)["progress"] == "removed", timeout=120)
    replacement = lab.create("recovery")["group"]["id"]
    assert replacement != group
    assert lab.create("recovery", request=create)["group"]["id"] == group
    for action, request in (("cancel", cancel), ("rm", cleanup)):
        receipt = lab.session.json(
            "job-group", action, "recovery", "--request-id", request
        )
        assert receipt["group"]["id"] == group
    assert lab.inspect(replacement)["group"]["state"] == "active"
    lab.session.command("--json", "job-group", "cancel", replacement)
    lab.wait(lambda: lab.inspect(replacement)["progress"] == "cancelled")
    remove(lab, replacement)
    lab.report["recovery"] = {
        "original_attempts": attempts,
        "queued_cancelled_without_instance": sorted(never_started),
        "result": cancelled,
    }
    lab.check(
        "the files of a cancelled job and old receipts survive a removal and a reused name"
    )


def retries_and_timeouts(lab):
    create = str(uuid.uuid4())
    replay_without_response(
        lab,
        "/v1/job-groups",
        {"request_id": create, "spec": {"name": "retry", "concurrency": 1}},
        lambda: any(
            row["spec"]["name"] == "retry"
            for row in lab.session.json("job-group", "ls")
        ),
    )
    group = lab.create("retry", concurrency=1, request=create)["group"]["id"]
    first = lab.submit(
        group,
        "retry-known",
        "if [ ! -e /tmp/failed ]; then touch /tmp/failed; /bin/busybox sync; echo first-failure; exit 7; fi; echo retry-success",
        retry="on_failure",
        attempts=2,
        discard_response=True,
    )
    lab.submit(group, "retry-peer", "echo peer-success")
    lab.wait(lambda: lab.inspect(group)["progress"] == "succeeded", timeout=120)
    completed = lab.inspect(group)
    member = next(row for row in completed["members"] if row["name"] == "retry-known")
    assert member["run"]["attempts"] == 2
    peer = next(row for row in completed["members"] if row["name"] == "retry-peer")
    assert member["queue_order"] > peer["queue_order"]
    assert (
        lab.monitor.seen[member["attempt"]]["first_observed"]
        > lab.monitor.seen[peer["attempt"]]["first_observed"]
    )
    assert member["run"]["last_failure"]["outcome"] == {"kind": "code", "value": 7}
    lab.session.execute("start", member["instance"], expected=FAILURE)
    rerun = str(uuid.uuid4())
    result = lab.session.json(
        "workload",
        "retry",
        first["workload"]["id"],
        "--request-id",
        rerun,
        "--detach",
    )
    repeated = lab.session.json(
        "workload",
        "retry",
        first["workload"]["id"],
        "--request-id",
        rerun,
        "--detach",
    )
    assert result["job_submission"]["id"] == repeated["job_submission"]["id"]
    assert result["job_submission"]["id"] != member["run"]["id"]
    lab.wait(lambda: lab.inspect(group)["progress"] == "succeeded", timeout=120)
    lab.submit(group, "timeout", "sleep 60", timeout_ms=3000)
    lab.wait(lambda: lab.inspect(group)["progress"] == "failed", timeout=90)
    timed = lab.inspect(group)
    member = next(row for row in timed["members"] if row["name"] == "timeout")
    assert member["run"]["state"]["result"]["kind"] == "timed_out"
    assert member["run"]["attempts"] == 1 and timed["occupied"] == 0
    lab.session.execute("--json", "job-group", "wait", group, expected=1)
    lab.report["retry"] = timed
    remove(lab, group)
    lab.check(
        "a retry, a rerun, and a timeout keep to one slot and to the original receipts"
    )


def restore_unknown(lab):
    group = lab.create("unknown", concurrency=1)["group"]["id"]
    lab.submit(
        group,
        "unknown-held",
        "echo held-start; while [ ! -e /tmp/release ]; do sleep 0.1; done; sleep 2; echo held-done",
        timeout_ms=180000,
    )
    lab.submit(group, "unknown-peer", "echo peer-done")
    original = next(row for row in lab.running(group, 1)["members"] if row["admitted"])
    index = next(
        index
        for index, worker in enumerate(lab.workers)
        if worker.node == original["worker"]
    )
    with lab.network.worker_partition(index):
        lab.wait(lambda: lab.inspect(group)["progress"] == "unknown", timeout=60)
        current = lab.inspect(group)
        assert current["occupied"] == current["queued"] == 1
        assert process(lab.monitor.seen[original["attempt"]])
    lab.online()
    resumed = lab.inspect(group)
    current = next(
        row for row in resumed["members"] if row["workload"] == original["workload"]
    )
    assert (
        current["attempt"] == original["attempt"]
        and current["run"]["attempts"] == 1
        and current["admitted"]
    )
    assert current["run"]["state"]["kind"] == "unknown"
    assert process(lab.monitor.seen[original["attempt"]])
    lab.session.execute(
        "workload", "retry", original["workload"], "--detach", expected=FAILURE
    )
    lab.session.command(
        "exec",
        original["instance"],
        "--attempt",
        original["attempt"],
        "--",
        "/bin/touch",
        "/tmp/release",
    )
    lab.wait(lambda: lab.inspect(group)["progress"] == "succeeded", timeout=120)
    result = lab.inspect(group)
    assert all(row["run"]["attempts"] == 1 for row in result["members"])
    assert sum(record["group"] == group for record in lab.monitor.seen.values()) == 2
    lab.report["unknown_recovery"] = result
    remove(lab, group)
    lab.check(
        "an unknown attempt that reconnects isn't retried, and its exit lets the next job start"
    )


def move_off_lost_worker(lab):
    # A second VM may run while the first can't be reached.
    group = lab.create("moved", concurrency=2)["group"]["id"]
    lab.submit(
        group,
        "moved-held",
        "echo held-start; while [ ! -e /tmp/release ]; do sleep 0.1; done; sleep 2",
        retry="on_failure",
        attempts=2,
        timeout_ms=180000,
    )
    (original,) = lab.running(group, 1)["members"]
    index = next(
        index
        for index, worker in enumerate(lab.workers)
        if worker.node == original["worker"]
    )

    def moved():
        (member,) = lab.inspect(group)["members"]
        running = member["run"]["state"]["kind"] == "watching"
        return member if running and member["worker"] != original["worker"] else None

    with lab.network.worker_partition(index):
        current = lab.wait(moved, timeout=90)
        assert current["run"]["attempts"] == 2 and current["admitted"], current
        assert process(lab.monitor.seen[original["attempt"]])
    lab.online()
    lab.wait(lambda: not process(lab.monitor.seen[original["attempt"]]), timeout=60)
    (after,) = lab.running(group, 1)["members"]
    assert after["attempt"] == current["attempt"], after
    lab.session.command(
        "exec", after["instance"], "--", "/bin/touch", "/tmp/release", timeout=60
    )
    lab.wait(lambda: lab.inspect(group)["progress"] == "succeeded", timeout=120)
    lab.report["moved"] = lab.inspect(group)
    remove(lab, group)
    lab.check("a retrying job moves off a lost worker, which later stops the old one")


def repeated_batches(lab):
    samples = []
    for batch in range(3):
        started = time.monotonic()
        groups = [
            lab.create(f"repeat-{batch}-{index}", concurrency=1)["group"]["id"]
            for index in range(2)
        ]
        for index in range(4):
            lab.submit(
                groups[index % 2],
                f"repeat-{batch}-{index}",
                f"echo repeat-{batch}-{index}; sleep 1",
            )
        standalone = lab.submit(
            None, f"standalone-{batch}", "echo standalone-success; sleep 1"
        )
        lab.session.command(
            "--json", "workload", "wait", standalone["workload"]["id"], timeout=120
        )
        lab.session.command(
            "--json", "workload", "rm", standalone["workload"]["id"], timeout=120
        )
        for group in groups:
            lab.wait(lambda: lab.inspect(group)["progress"] == "succeeded", timeout=120)
            result = lab.inspect(group)
            assert len(result["members"]) == 2 and all(
                row["run"]["attempts"] == 1 for row in result["members"]
            )
            remove(lab, group)
        with sqlite3.connect(
            f"file:{lab.session.root / 'controller.db'}?mode=ro", uri=True
        ) as connection:
            metadata = {
                table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in (
                    "job_groups",
                    "job_group_members",
                    "requests",
                    "job_runs",
                    "instances",
                )
            }
        samples.append(
            {
                "batch": batch,
                "elapsed_seconds": time.monotonic() - started,
                "controller": resources(lab.session.daemon.pid),
                "workers": [resources(worker.daemon.pid) for worker in lab.workers],
                "retained_records": metadata,
            }
        )
    lab.report["repeated_batches"] = samples
    deltas = []
    for previous, current in zip(samples, samples[1:], strict=False):
        for name, before, after in [
            ("controller", previous["controller"], current["controller"]),
            *[
                (f"worker-{index}", first, second)
                for index, (first, second) in enumerate(
                    zip(previous["workers"], current["workers"], strict=True)
                )
            ],
        ]:
            assert (before["pid"], before["start_ticks"]) == (
                after["pid"],
                after["start_ticks"],
            )
            deltas.append(
                {
                    "batch": current["batch"],
                    "process": name,
                    "rss_kib": after["rss_kib"] - before["rss_kib"],
                    "descriptors": after["descriptors"] - before["descriptors"],
                    "cpu_seconds": after["cpu_seconds"] - before["cpu_seconds"],
                }
            )
        assert (
            current["retained_records"]["job_group_members"]
            - previous["retained_records"]["job_group_members"]
            == 4
        )
        assert (
            current["retained_records"]["job_runs"]
            - previous["retained_records"]["job_runs"]
            == 5
        )
    lab.report["resource_deltas"] = deltas
    lab.check(
        "competing groups finish repeated batches and leave no application process behind"
    )


def receipt_limits(lab):
    group = lab.create("receipts", concurrency=1)["group"]["id"]
    submission = str(uuid.uuid4())
    accepted = lab.submit(
        group,
        "receipt-member",
        "echo receipt-start; while :; do sleep 1; done",
        request=submission,
        timeout_ms=180000,
    )
    member = lab.running(group, 1)["members"][0]
    path = lab.output / "receipt-member.toml"
    lab.session.execute(
        "deploy", path, "--request-id", str(uuid.uuid4()), "--detach", expected=FAILURE
    )
    replay = lab.session.json("deploy", path, "--request-id", submission, "--detach")
    assert replay["workload"]["id"] == accepted["workload"]["id"]
    stop = str(uuid.uuid4())
    lab.session.command("stop", member["instance"], "--request-id", stop)
    lab.wait(lambda: lab.inspect(group)["progress"] == "cancelled")
    denied = False
    for _ in range(2):
        connection = lab.session.send(
            f"/v1/instances/{member['instance']}/stop",
            {"request_id": str(uuid.uuid4())},
        )
        try:
            response = connection.getresponse()
            response.read()
            if response.status == 409:
                denied = True
                break
            assert response.status == 200
        finally:
            connection.close()
    assert denied, "terminal member stop receipts continued to grow"
    lab.session.command("stop", member["instance"], "--request-id", stop)
    removals = []
    for _ in range(32):
        request = str(uuid.uuid4())
        lab.session.command(
            "--json", "workload", "rm", member["workload"], "--request-id", request
        )
        removals.append(request)
    rejected = lab.session.execute(
        "workload",
        "rm",
        member["workload"],
        "--request-id",
        str(uuid.uuid4()),
        expected=FAILURE,
    )
    assert "receipt history is full" in rejected.stderr
    lab.session.command(
        "--json", "workload", "rm", member["workload"], "--request-id", removals[0]
    )
    remove(lab, group)
    with sqlite3.connect(
        f"file:{lab.session.root / 'controller.db'}?mode=ro", uri=True
    ) as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM requests WHERE kind='workload' AND json_extract(record,'$.workload')=?",
            [member["workload"]],
        ).fetchone()[0]
    assert count == 33
    assert sum(record["group"] == group for record in lab.monitor.seen.values()) == 1
    lab.report["member_receipts"] = {
        "group": group,
        "workload": member["workload"],
        "retained_receipts": count,
    }
    lab.check(
        "the receipts of a member stay bounded, and a full set can't block the cleanup of its group"
    )
