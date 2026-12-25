"""Recovery, cancellation, retry, and replay cases for the real-VM group lab."""

from acceptance_process import process


def remove(lab, group):
    lab.session.command("--json", "job-group", "rm", group)
    lab.wait(lambda: lab.inspect(group)["progress"] == "removed", timeout=120)
    assert all(
        not process(record)
        for record in lab.monitor.seen.values()
        if record["group"] == group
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
