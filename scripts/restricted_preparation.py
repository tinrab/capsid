"""Hold or refuse what a job's worker needs before the job can start."""

import json
import subprocess

from acceptance_process import holds, stop
from cli_session import EXIT_CODES

JOB = "preparation-job"
WAITING_FOR_GRANT = {
    "kind": "pending",
    "stage": "preparation",
    "reason": "authority_unavailable",
}
WAITING_FOR_ROOM = {
    "kind": "pending",
    "stage": "admission",
    "reason": "resource_capacity",
}
# What the job may run for, which the time it waits isn't part of.
TIMEOUT_MS = 5000
# In no reply, log, or record, since only the injected failure says it.
CANARY = "REJECTION_CANARY"


def definition(lab):
    program = "set -e; /bin/busybox wget -Y on -O /tmp/page http://page.fixture.test/; echo PREPARED"
    return lab.definition(JOB, "job", program, timeout_ms=TIMEOUT_MS)


def grant_of(lab, instance):
    """The grant of a job's attempt, or None while it has none."""
    status = lab.session.json("egress", "status", instance["id"], expected=None)
    return status and status["grant"]


def held_admission(lab):
    """A worker that says it has no room."""
    wait_while_held(
        lab,
        lab.execution / "faults/worker_admission_busy",
        WAITING_FOR_ROOM,
        "worker resource capacity is unavailable",
    )
    lab.report.check(
        "a job that its worker has no room for keeps its attempt and its time to run"
    )


def lost_grant(lab):
    """A grant whose reply is lost after the controller committed it, also through a
    crash of the controller."""
    flag = lab.session.root / "faults/egress_launch_reply"
    message = "authenticated controller authority is unavailable"
    wait_while_held(lab, flag, WAITING_FOR_GRANT, message, crash=True)
    lab.report.check(
        "a job whose grant's reply is lost keeps its attempt, its grant, and its time to run"
    )


def wait_while_held(lab, flag, expected, message, *, crash=False):
    """Deploy the job while the fault `flag` holds it as `expected`, for longer than
    it may run, and check that it then completes in its first attempt."""
    session = lab.session
    flag.parent.mkdir(mode=0o700, exist_ok=True)
    if crash:
        # A lost reply is lost again until the flag goes.
        flag.with_suffix(".hold").touch()
    flag.touch()
    log = lab.directory / "preparation-wait.log"

    def watch():
        with log.open("a") as errors:
            child = subprocess.Popen(
                [
                    *(session.capsid, "--socket", session.socket_path),
                    *("workload", "wait", JOB, "--run", job),
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=errors,
                env=session.environment,
            )
        lab.report.defer(stop, child)
        return child

    def held():
        value = lab.inspect(JOB)
        waits = (value.get("instance") or {}).get("observed") == expected
        return value if waits else None

    try:
        lab.deploy(definition(lab))
        session.wait(flag.with_suffix(".reached").exists, timeout=120)
        pending = session.wait(held)
        instance, job = pending["instance"], pending["job"]["id"]
        granted = grant_of(lab, instance)
        assert (granted is None) == (expected is WAITING_FOR_ROOM), granted
        intent = lab.execution / "attempts" / instance["attempt"] / "launch.intent"
        waiter = watch()

        def unchanged():
            value = lab.inspect(JOB)
            return (
                value["job"]["attempts"] == 0
                and value["job"]["state"]["kind"] == "preparing"
                and value["instance"]["attempt"] == instance["attempt"]
                and grant_of(lab, instance) == granted
                and not intent.exists()
            )

        holds(unchanged, TIMEOUT_MS / 1000 + 1, 0.25)
        if crash:
            stop(waiter)
            session.crash_daemon()
            session.start()
            session.wait(held)
            assert unchanged()
            waiter = watch()
            session.wait(lambda: log.read_text().count(message) == 2)
        flag.unlink()
        assert waiter.wait(timeout=120) == 0, "see preparation-wait.log"
        lines = [line for line in log.read_text().splitlines() if message in line]
        assert len(lines) == 1 + crash, lines
        for key in ("id", "attempt", "operation"):
            assert instance[key] in lines[0], lines
        completed = session.json("workload", "wait", JOB, "--run", job)
        assert completed["attempts"] == 1, completed
        outcome = completed["state"]["result"]["outcome"]
        assert outcome == {"kind": "code", "value": 0}, completed
        grant = lab.details(instance)["grant"]
        assert granted is None or granted["id"] == grant["id"], grant
        assert grant["usage"]["requests"] == 1, grant
        assert grant["usage"]["active"] == 0, grant
        lab.grants.append(grant["id"])
    finally:
        flag.unlink(missing_ok=True)
        flag.with_suffix(".hold").unlink(missing_ok=True)
        lab.remove(JOB)


def refused_grant(lab, *, category):
    """A controller that refuses the grant after it committed it."""
    session = lab.session
    flag = session.root / "faults/egress_launch_rejected"
    flag.parent.mkdir(mode=0o700, exist_ok=True)
    flag.write_text(category + "\n")
    try:
        lab.deploy(definition(lab))
        session.wait(flag.with_suffix(".reached").exists, timeout=120)
        result = session.execute(
            "--json", "workload", "wait", JOB, expected=EXIT_CODES["internal"]
        )
        completed = json.loads(result.stdout)
        assert completed["attempts"] == 1, completed
        failure = completed["state"]["result"]
        assert failure["kind"] == "failed", completed
        value = lab.inspect(JOB)
        settings = value["revision"]["spec"]["job"]
        assert settings["retry"] == "on_failure" and settings["max_attempts"] == 2
        instance = value["instance"]
        assert instance["attempt"] == failure["attempt"], value
        observed = instance["observed"]
        assert observed["kind"] == "failed", observed
        assert observed["stage"] == "preparation", observed
        assert "restricted network authority rejected launch" in observed["reason"]
        operation = session.request("GET", f"/v1/operations/{instance['operation']}")
        assert operation["state"]["kind"] == "failed", operation
        categories = {
            each["category"] for each in (failure, observed, operation["state"])
        }
        lab.report.check(
            f"a job whose grant is refused fails once, as {category}",
            categories == {category},
        )
        directory = lab.execution / "attempts" / instance["attempt"]
        for name in ("launch.intent", "supervisor.json"):
            assert not (directory / name).exists(), name
        grant = lab.ended_grant(lab.details(instance)["grant"]["id"])
        lab.report.check(
            "the committed grant is revoked without use",
            grant["usage"] == {"requests": 0, "bytes": 0, "active": 0},
        )
        lab.grants.append(grant["id"])
        assert CANARY not in json.dumps([completed, value, operation]) + result.stderr
        for path in [
            *(
                each
                for state in (session.root, lab.execution)
                for each in state.rglob("*.json")
            ),
            *(
                each
                for state in (session.root, lab.execution)
                for each in state.rglob("*.db")
            ),
            *lab.directory.glob("*.log"),
        ]:
            assert CANARY.encode() not in path.read_bytes(), path
    finally:
        flag.unlink(missing_ok=True)
        lab.remove(JOB)
