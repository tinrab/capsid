"""Interrupt the controller, the worker, and the path between them during a broker
request, and check that the service's sandbox outlives it with its grant."""

import subprocess
import time

from proxy_fixture import wait_for

# A command in a sandbox may hang while its node reconnects, and is safe to repeat.
RETRIED = (OSError, subprocess.TimeoutExpired)


def run(lab):
    def crash_controller(while_down):
        lab.session.crash_daemon()
        while_down()
        lab.session.start()

    if lab.peer_path is not None:
        partition(lab)
    interrupt(lab, "controller", crash_controller)
    if lab.worker is not None:
        interrupt(lab, "worker", lab.restart_worker)


def recovered(lab, before, operation, processes):
    """Check what an interruption that has ended left of the request it cut, and that
    the same sandbox can do new work."""
    session, instance = lab.session, lab.service
    grant = before["grant"]
    count = lab.upstream.requests()

    def settled():
        value = lab.details(instance)
        closed = lab.uncertain(grant["id"], operation)
        return closed if closed and not value["open_operations"] else None

    closed = session.wait(settled, timeout=20)
    assert closed["expires_at"] == operation["expires_at"], closed
    after = lab.details(instance)["grant"]
    assert after["id"] == grant["id"] and after["policy"] == grant["policy"], after
    assert after["usage"]["requests"] >= grant["usage"]["requests"], after
    assert after["usage"]["bytes"] >= grant["usage"]["bytes"], after
    # The gateway asks for authority again after at most thirty seconds.
    session.wait(lambda: lab.reaches_page(instance), timeout=45, ignored=RETRIED)
    lab.post(instance)
    assert lab.upstream.requests() == count + 1
    current = session.inspect(instance["id"])
    assert current["attempt"] == instance["attempt"], current
    assert lab.processes(instance) == processes
    return after


def interrupt(lab, role, down):
    session, upstream = lab.session, lab.upstream
    processes = lab.processes(lab.service)
    lab.shell(lab.service, "rm -f /state/stall-status")
    before, operation = lab.open_stall()
    count = upstream.requests()

    def while_down():
        # The upstream gives up after twenty seconds, so an earlier end is the
        # gateway's, which can't renew its authority.
        wait_for(upstream.stall_closed, timeout=8)
        assert upstream.requests() == count

    down(while_down)

    def outcome():
        result = lab.attempt_shell(lab.service, "cat /state/stall-status")
        return result.stdout.strip() if result.returncode == 0 else None

    assert session.wait(outcome, timeout=30, ignored=RETRIED) != "0"
    after = recovered(lab, before, operation, processes)
    lab.report.check(
        f"a restart of the {role} ends the open request and repeats none, and the sandbox runs on under its grant",
        after["usage"]["requests"] == before["grant"]["usage"]["requests"],
    )


def partition(lab):
    """Cut the controller off from the worker until the grant has expired."""
    session, upstream = lab.session, lab.upstream
    instance, processes = lab.service, lab.processes(lab.service)

    def remaining():
        return lab.details(instance)["grant"]["expires_at"] / 1000 - time.time()

    session.wait(lambda: remaining() > 15, timeout=20)
    lab.shell(
        instance,
        "rm -f /state/partition-stop /state/outage-probes /state/stall-status; "
        "touch /state/partition-probe",
    )
    before, operation = lab.open_stall()
    count = upstream.requests()
    grant = before["grant"]
    expired_at = grant["expires_at"] / 1000
    assert expired_at - time.time() > 10
    lab.peer_path.partition()
    try:
        session.wait(upstream.stall_closed, timeout=8)
        session.wait(lambda: time.time() >= expired_at + 5, timeout=70)
        # The API answers through the partition, which cuts only the worker off.
        offline = lab.details(instance)["grant"]
        assert time.time() * 1000 > offline["expires_at"], offline
        assert offline["usage"]["requests"] == grant["usage"]["requests"], offline
        assert offline["usage"]["bytes"] >= grant["usage"]["bytes"], offline
        assert upstream.requests() == count
        assert lab.processes(instance) == processes
        healed_at = time.time()
    finally:
        lab.peer_path.heal()
    session.wait(
        lambda: (
            lab.attempt_shell(instance, "touch /state/partition-stop").returncode == 0
        ),
        timeout=60,
        ignored=RETRIED,
    )
    probes = [
        tuple(map(int, row.split()))
        for row in lab.shell(instance, "cat /state/outage-probes").splitlines()
    ]
    expired = [code for at, code in probes if expired_at < at < healed_at - 1]
    lab.report.check(
        "a sandbox reaches nothing while its worker is cut off after its grant expired",
        expired and 0 not in expired,
    )
    recovered(lab, before, operation, processes)
    lab.report.check(
        "once the path heals, the same sandbox works on under the same grant"
    )
