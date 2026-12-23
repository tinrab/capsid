"""Lose the replies to an enrolled worker's accounting requests, after the controller
committed them, and check that no request of the sandbox is sent twice."""

import subprocess

from acceptance_process import stop

MUTATION = (
    "/bin/busybox wget -T 3 -Y off -O /state/accounting-result "
    '--post-data=fixture "$CAPSID_BROKER_URL/api/v1/stream"'
)


def run(lab):
    session, upstream, instance = lab.session, lab.upstream, lab.service
    processes = lab.processes(instance)
    observations = []

    def idle():
        value = lab.details(instance)
        return value["grant"] if not value["open_operations"] else None

    def operation(grant, name):
        page = session.json("egress", "operations", grant["id"])
        return next(each for each in page["operations"] if each["id"] == name)

    for stage, outcome in [
        ("reserve", "cancelled"),
        ("dispatch", "uncertain"),
        ("credit", "uncertain"),
        ("close", "completed"),
    ]:
        before = session.wait(idle, timeout=15)
        count = upstream.requests()
        # Only a request whose close reply was lost reached the upstream.
        reached_upstream = stage == "close"
        flag = session.pause(
            f"egress_{stage}_reply", root=lab.execution, hold_reply=True
        )
        client = session.spawn(
            *("exec", instance["id"], "--", "/bin/sh", "-c", MUTATION),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            reached = session.reached(flag)
            committed = operation(before, reached["binding"])
            flag.unlink()
            client.wait(timeout=15)
        finally:
            session.resume(flag)
            stop(client)
        assert (client.returncode == 0) == reached_upstream, stage
        after = session.wait(idle, timeout=15)
        settled = operation(after, reached["binding"])
        assert settled["state"] == {"kind": "closed", "outcome": outcome}, settled
        for key in ("id", "grant", "expires_at", "target"):
            assert settled[key] == committed[key], (stage, key)
        assert settled["bytes"] >= committed["bytes"]
        assert after["id"] == before["id"]
        assert after["usage"]["requests"] == before["usage"]["requests"] + 1
        assert after["usage"]["bytes"] >= before["usage"]["bytes"]
        session.wait(lambda: lab.reaches_page(instance), timeout=15)
        assert upstream.requests() == count + reached_upstream
        lab.shell(instance, MUTATION)
        assert upstream.requests() == count + reached_upstream + 1
        assert lab.processes(instance) == processes, stage
        current = session.inspect(instance["id"])
        assert current["attempt"] == instance["attempt"], current
        observations.append(
            {
                "stage": stage,
                "before": before,
                "after": after,
                "committed": committed,
                "settled": settled,
            }
        )
        lab.save("accounting-loss", observations)
        lab.report.check(
            f"a lost {stage} reply costs the grant one request, sent at most once"
        )
