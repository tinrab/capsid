"""Cancel an unstarted attempt while grant and cleanup replies are held."""

import json
import time
import uuid

from cli_session import UnixHTTP


def run(session, execution_state, report, definition, policy, mode, worker):
    flags = session.root / "faults"
    flags.mkdir(mode=0o700, exist_ok=True)
    launch = flags / "egress_launch_delayed"
    cleanup = flags / "egress_termination_reply"
    launch.write_text("hold a committed successful grant reply\n")
    launch.with_suffix(".hold").touch()
    request_id = str(uuid.uuid4())
    cancellation_id = str(uuid.uuid4())
    snapshots = []

    def command(*args):
        return json.loads(session.command(*args))

    def request(method, path, value=None):
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                method,
                path,
                body=json.dumps(value) if value is not None else None,
                headers={"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            result = response.read()
            assert response.status == 200, (response.status, result)
            return json.loads(result)
        finally:
            connection.close()

    try:
        print(f"CANCELLATION: holding a grant reply before {mode}", flush=True)
        session.command(
            "deploy",
            definition,
            "--egress-policy",
            policy,
            "--request-id",
            request_id,
            "--detach",
            "--json",
        )
        session.wait(lambda: launch.with_suffix(".reached").exists(), timeout=120)
        pending = session.wait(
            lambda: (
                value
                if (value := command("workload", "inspect", "preparation-job"))["job"][
                    "state"
                ]["kind"]
                == "preparing"
                and value["instance"]["observed"]
                == {
                    "kind": "pending",
                    "stage": "preparation",
                    "reason": "authority_unavailable",
                }
                else None
            )
        )
        instance = pending["instance"]
        workload = pending["workload"]["id"]
        run_id = pending["job"]["id"]
        grant = command("egress", "status", instance["id"])["grant"]
        assert grant["usage"] == {"requests": 0, "bytes": 0, "active": 0}
        directory = execution_state / "attempts" / instance["attempt"]

        def no_launch():
            assert worker.poll() is None, "worker exited during cancellation"
            assert not (directory / "launch.intent").exists()
            assert not (directory / "supervisor.json").exists()

        def job():
            return request("GET", f"/v1/workloads/{workload}/runs/{run_id}")

        def retained_grant():
            return command("egress", "grant", grant["id"])

        cleanup = flags / f"egress_termination_reply-{instance['attempt']}"
        cleanup.write_text("lose cleanup acknowledgement after commitment\n")
        cleanup.with_suffix(".hold").touch()
        path = (
            f"/v1/instances/{instance['id']}/stop"
            if mode == "stop"
            else f"/v1/workloads/{workload}/remove"
        )
        accepted = request("POST", path, {"request_id": cancellation_id})
        session.wait(lambda: cleanup.with_suffix(".reached").exists())
        session.wait(lambda: retained_grant()["state"]["kind"] == "revoked")
        stopping = session.wait(
            lambda: (
                value
                if (value := job())["state"]["kind"] in ("stopping", "finished")
                else None
            )
        )
        assert stopping["attempts"] == 0
        no_launch()
        assert directory.exists(), "resources removed before cleanup acknowledgement"
        first_ack = json.loads(cleanup.with_suffix(".reached").read_text())
        assert first_ack["binding"] == instance["attempt"]
        # Releasing an old successful response must not resume the cancelled intent.
        launch.unlink()
        time.sleep(0.5)
        no_launch()
        session.crash_daemon()
        cleanup.with_suffix(".reached").unlink(missing_ok=True)
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            no_launch()
            assert directory.exists()
            snapshots.append(
                {"no_launch_intent": True, "cleanup_resources_retained": True}
            )
            time.sleep(0.25)
        session.start()
        session.wait(lambda: cleanup.with_suffix(".reached").exists(), timeout=30)
        second_ack = json.loads(cleanup.with_suffix(".reached").read_text())
        assert second_ack["process"] != first_ack["process"]
        no_launch()
        assert directory.exists()
        assert job()["attempts"] == 0
        cleanup.unlink()

        expected = "stopped" if mode == "stop" else "removed"
        final_instance = session.wait(
            lambda: (
                value
                if (value := command("inspect", instance["id"]))["observed"]["kind"]
                == expected
                else None
            ),
            timeout=30,
        )
        assert final_instance["attempt"] == instance["attempt"]
        completed = session.wait(
            lambda: value if (value := job())["state"]["kind"] == "finished" else None
        )
        assert completed["attempts"] == 0
        assert completed["state"]["result"] == {
            "kind": "cancelled",
            "attempt": instance["attempt"],
        }
        if mode == "remove":
            session.wait(
                lambda: (
                    command("workload", "inspect", workload)["workload"]["state"][
                        "kind"
                    ]
                    == "removed"
                )
            )
            assert not directory.exists()
        else:
            assert (
                request("GET", f"/v1/operations/{accepted['id']}")["state"]["kind"]
                == "complete"
            )
        replay = command(
            "deploy",
            definition,
            "--egress-policy",
            policy,
            "--request-id",
            request_id,
            "--detach",
            "--json",
        )
        assert replay["workload"]["id"] == workload
        assert replay["job_submission"]["id"] == run_id
        assert replay["job_submission"]["state"] == completed["state"]
        no_launch()
        retained = retained_grant()
        assert (
            retained["id"] == grant["id"]
            and retained["generation"] == grant["generation"]
        )
        assert (
            retained["state"]["kind"] == "revoked"
            and retained["usage"] == grant["usage"]
        )
        (report / "preparation-cancelled.json").write_text(
            json.dumps(
                {
                    "mode": mode,
                    "accepted": accepted,
                    "while_offline": snapshots,
                    "cleanup_before_restart": first_ack,
                    "cleanup_after_restart": second_ack,
                    "completed": completed,
                    "instance": final_instance,
                    "grant": retained,
                    "replayed_submission": replay["job_submission"],
                },
                indent=2,
            )
            + "\n"
        )
        print(
            "CANCELLATION: no VM, original run cancelled, cleanup acknowledged after restart",
            flush=True,
        )
        return grant["id"]
    finally:
        for flag in [launch, cleanup]:
            flag.unlink(missing_ok=True)
            flag.with_suffix(".hold").unlink(missing_ok=True)
        if session.daemon.poll() is not None:
            session.start()
        for workload in command("workload", "ls", "--json"):
            if workload["name"] == "preparation-job":
                session.command("workload", "rm", workload["id"])
