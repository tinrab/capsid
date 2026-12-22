"""Stop or remove a job while its worker still waits for the egress grant."""

import json
import uuid

from acceptance_process import holds
from restricted_preparation import JOB, WAITING_FOR_GRANT, definition


def run(lab, *, action):
    session = lab.session
    flags = session.root / "faults"
    flags.mkdir(mode=0o700, exist_ok=True)
    launch = flags / "egress_launch_delayed"
    launch.with_suffix(".hold").touch()
    launch.touch()
    path, request = definition(lab), str(uuid.uuid4())
    armed = [launch]
    try:
        lab.deploy(path, request=request)
        session.wait(lambda: launch.with_suffix(".reached").exists(), timeout=120)

        def waiting():
            value = lab.inspect(JOB)
            instance = value.get("instance")
            held = instance and instance["observed"] == WAITING_FOR_GRANT
            return value if held else None

        pending = session.wait(waiting)
        instance = pending["instance"]
        workload, job_run = pending["workload"]["id"], pending["job"]["id"]
        grant = lab.details(instance)["grant"]
        assert grant["usage"] == {"requests": 0, "bytes": 0, "active": 0}, grant
        directory = lab.execution / "attempts" / instance["attempt"]

        def never_launched():
            assert lab.worker.poll() is None, "the worker exited; see worker.log"
            return (
                not (directory / "launch.intent").exists()
                and not (directory / "supervisor.json").exists()
            )

        def job():
            return session.request("GET", f"/v1/workloads/{workload}/runs/{job_run}")

        def revoked():
            value = session.json("egress", "grant", grant["id"])
            return value if value["state"]["kind"] == "revoked" else None

        cleanup = flags / f"egress_termination_reply-{instance['attempt']}"
        acknowledged = cleanup.with_suffix(".reached")
        cleanup.with_suffix(".hold").touch()
        cleanup.touch()
        armed.append(cleanup)
        target = (
            f"/v1/instances/{instance['id']}/stop"
            if action == "stop"
            else f"/v1/workloads/{workload}/remove"
        )
        accepted = session.request("POST", target, {"request_id": str(uuid.uuid4())})
        session.wait(acknowledged.exists)
        session.wait(revoked)
        session.wait(lambda: job()["state"]["kind"] in ("stopping", "finished"))
        assert job()["attempts"] == 0
        assert directory.exists(), "the attempt went before its cleanup was confirmed"
        first = json.loads(acknowledged.read_text())
        assert first["binding"] == instance["attempt"], first
        # The grant's late reply must not start what was cancelled.
        launch.unlink()
        holds(never_launched, 0.5)
        session.crash_daemon()
        acknowledged.unlink(missing_ok=True)
        holds(lambda: never_launched() and directory.exists(), 6)
        session.start()
        session.wait(acknowledged.exists, timeout=30)
        assert json.loads(acknowledged.read_text())["process"] != first["process"]
        assert directory.exists() and job()["attempts"] == 0
        lab.report.check(
            f"a job that a {action} ends while it waits for its grant never launches",
            never_launched(),
        )
        cleanup.unlink()

        expected = "stopped" if action == "stop" else "removed"
        session.wait(
            lambda: session.inspect(instance["id"])["observed"]["kind"] == expected,
            timeout=30,
        )
        session.wait(lambda: job()["state"]["kind"] == "finished")
        completed = job()
        assert completed["attempts"] == 0, completed
        assert completed["state"]["result"] == {
            "kind": "cancelled",
            "attempt": instance["attempt"],
        }, completed
        if action == "remove":
            session.wait(
                lambda: lab.inspect(workload)["workload"]["state"]["kind"] == "removed"
            )
            assert not directory.exists()
        else:
            operation = session.request("GET", f"/v1/operations/{accepted['id']}")
            assert operation["state"]["kind"] == "complete", operation
        assert revoked()["usage"] == grant["usage"]
        replay = lab.deploy(path, request=request)
        assert replay["workload"]["id"] == workload, replay
        assert replay["job_submission"]["id"] == job_run, replay
        lab.report.check(
            f"the {action} completes after a crash of the controller, and a replayed submission returns its result",
            never_launched()
            and replay["job_submission"]["state"] == completed["state"],
        )
        lab.grants.append(grant["id"])
    finally:
        for flag in armed:
            flag.unlink(missing_ok=True)
            flag.with_suffix(".hold").unlink(missing_ok=True)
        if not session.running:
            session.start()
        lab.remove(JOB)
