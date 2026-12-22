"""Stop or remove a sandbox while its worker can't be reached."""

import subprocess
import uuid

from acceptance_process import holds, journal, process, stop
from proxy_fixture import command
from restricted_workloads import SERVICE


def run(lab, *, action):
    session, upstream, instance = lab.session, lab.upstream, lab.service
    owned = lab.processes(instance)
    grant = lab.details(instance)["grant"]["id"]
    workload = lab.inspect(SERVICE)["workload"]["id"]
    request = ("--request-id", str(uuid.uuid4()))
    arguments = (
        ("stop", instance["id"], *request)
        if action == "stop"
        else ("workload", "rm", workload, *request)
    )
    before, operation = lab.open_stall()
    count = upstream.requests()
    lab.peer_path.partition()
    client = None
    try:
        client = subprocess.Popen(
            [session.capsid, "--socket", session.socket_path, *arguments],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=session.environment,
        )

        def stopping():
            value = session.inspect(instance["id"])
            return value if value["desired"] == "stopped" else None

        # A removal first stops the instance, and removes it once it has ended.
        pending = session.wait(stopping, timeout=15)
        if action == "remove":
            state = lab.inspect(workload)["workload"]["state"]
            assert state["kind"] == "deleting", state
        session.wait(upstream.stall_closed, timeout=8)
        holds(lambda: all(map(process, owned)), 3, description="the owned processes")
        assert client.poll() != 0, "the command ended before the sandbox did"
        assert journal(lab.execution, instance["attempt"])["cleanup"] == "pending"
        blocked = session.json("egress", "grant", grant)
        assert blocked["usage"]["active"] > 0, blocked
        assert blocked["usage"]["requests"] == before["grant"]["usage"]["requests"]
        assert blocked["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
        lab.report.check(
            f"a {action} that can't reach the worker stays pending with everything it owns"
        )
        stop(client)
        session.crash_daemon()
        session.start()
        recovered = session.inspect(instance["id"])
        assert all(map(process, owned))
        lab.report.check(
            f"a pending {action} survives its client and the controller",
            (recovered["desired"], recovered["attempt"], recovered["operation"])
            == ("stopped", instance["attempt"], pending["operation"]),
        )
    finally:
        lab.peer_path.heal()
        if client is not None:
            stop(client)
    session.command(*arguments, timeout=60)
    session.wait(lambda: not any(map(process, owned)), timeout=15)
    if action == "remove":
        session.wait(
            lambda: all(
                each["id"] != workload for each in session.json("workload", "ls")
            ),
            timeout=30,
        )
    after = lab.ended_grant(grant)
    assert after["usage"]["requests"] == before["grant"]["usage"]["requests"], after
    assert after["usage"]["bytes"] >= before["grant"]["usage"]["bytes"], after
    retained = lab.uncertain(grant, operation)
    assert retained["expires_at"] == operation["expires_at"], retained
    table = "capsid_" + instance["attempt"].replace("-", "")
    assert table not in command(["nft", "-j", "list", "tables"]).stdout.decode()
    lab.report.check(
        f"the {action} completes once the worker is back, and repeats no request",
        upstream.requests() == count,
    )
    if action == "stop":
        lab.start_service()
        assert lab.service["id"] == instance["id"]
    else:
        lab.redeploy_service("after-remove")
        assert lab.service["id"] != instance["id"]
    assert lab.details(lab.service)["grant"]["id"] != grant
    assert upstream.requests() == count + 1
    lab.post(lab.service)
    assert upstream.requests() == count + 2
