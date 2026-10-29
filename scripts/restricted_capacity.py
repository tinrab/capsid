"""Queue restricted jobs behind actual CPU reservations on a small local cluster."""

import json
import subprocess
import time
import uuid

from cli_session import UnixHTTP


def run(session, report, definition, policy):
    def command(*args):
        return json.loads(session.command(*args))

    def inspect(name):
        return command("workload", "inspect", name)

    def deploy(path):
        return command(
            "deploy",
            path,
            "--egress-policy",
            policy,
            "--detach",
            "--json",
            "--request-id",
            str(uuid.uuid4()),
        )

    def remove(name):
        for workload in command("workload", "ls", "--json"):
            if workload["name"] == name:
                session.command("workload", "rm", workload["id"])

    blocker = "capacity-blocker"
    cancelled = "capacity-cancelled"
    waiting = "preparation-job"
    observations = []
    processes = []
    standalone_request = str(uuid.uuid4())
    standalone_pending = None
    standalone_log = report / "capacity-standalone-wait.log"
    job_log = report / "capacity-job-wait.log"

    def watch(args, path, mode="w"):
        with path.open(mode) as diagnostics:
            process = subprocess.Popen(
                [session.cell, "--socket", session.socket_path, *args],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=diagnostics,
                text=True,
                env=session.environment,
            )
        processes.append(process)
        return process

    def stop(process):
        if process.poll() is None:
            process.kill()
        return process.communicate(timeout=5)

    def diagnostic(process, path, prefix):
        if process.poll() is not None:
            raise AssertionError(
                f"waiter exited before capacity was released: {path.read_text()}"
            )
        return prefix in path.read_text()

    def standalone():
        return command("inspect", standalone_request, "--request")

    print("CAPACITY: filling four admitted application CPUs", flush=True)
    try:
        # The restored service owns one CPU; fill the remaining three.
        deploy(
            definition(
                blocker,
                "service",
                "mkdir -p /state; touch /state/ready; while :; do sleep 1; done",
                cpu=3,
            )
        )
        ready = session.wait(
            lambda: (
                value
                if (value := inspect(blocker)).get("instance", {})
                and value["instance"]["observed"].get("application_ready")
                else None
            ),
            timeout=120,
        )
        owner = ready["instance"]
        blocker_grant = command("egress", "status", owner["id"])["grant"]["id"]
        program = "set -e; /bin/busybox wget -Y on -O /tmp/page http://page.fixture.test/; echo CAPACITY-READY"
        deploy(definition(waiting, "job", program, timeout_ms=5000))

        def queued(name):
            value = inspect(name)
            assert value["job"]["attempts"] == 0, value
            assert value.get("instance") is None, value
            assert value["job"]["state"]["kind"] == "pending", value
            return value

        pending = session.wait(
            lambda: (
                value
                if (value := queued(waiting))["workload"]["replicas"][0].get("blocked")
                else None
            ),
            timeout=30,
        )
        run_id = pending["job"]["id"]
        job_args = ["workload", "wait", waiting, "--run", run_id, "--json"]
        job_waiter = watch(job_args, job_log)
        job_prefix = f"job run {run_id} workload {pending['workload']['id']} request {pending['workload']['replicas'][0]['run_request']}: waiting for placement:"
        session.wait(lambda: diagnostic(job_waiter, job_log, job_prefix))
        standalone_args = [
            "run",
            "--name",
            "capacity-standalone",
            "--request-id",
            standalone_request,
            "--memory-mib",
            "512",
            "--writable-mib",
            "128",
            "--cpus",
            "1",
            "--egress-policy",
            policy,
            "--entrypoint",
            "/bin/sh",
            "--user",
            "0:0",
            "--detach",
            owner["creation_input"]["run"]["image"],
            "--",
            "-c",
            "set -e; /bin/busybox wget -Y on -O /tmp/page http://page.fixture.test/; echo CAPACITY-STANDALONE",
        ]
        if owner.get("worker") is not None:
            standalone_args[1:1] = ["--node", owner["worker"]]
        standalone_waiter = watch(standalone_args, standalone_log)
        standalone_prefix = f"run request {standalone_request}: waiting for "
        session.wait(
            lambda: diagnostic(standalone_waiter, standalone_log, standalone_prefix),
            timeout=30,
        )
        standalone_pending = standalone()
        assert standalone_pending.get("worker") == owner.get("worker")
        assert standalone_pending["state"] == {"kind": "pending", "stage": "capacity"}
        if owner.get("worker") is not None:
            assert (
                f"waiting for capacity on worker {owner['worker']}"
                in standalone_log.read_text()
            )
        deploy(definition(cancelled, "job", program, timeout_ms=5000))
        cancelled_id = session.wait(lambda: queued(cancelled), timeout=30)["workload"][
            "id"
        ]
        remove(cancelled)
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            value = queued(waiting)
            assert value["job"]["id"] == run_id
            current = standalone()
            assert current["state"] == {"kind": "pending", "stage": "capacity"}
            assert current["source"] == standalone_pending["source"]
            assert current.get("worker") == owner.get("worker")
            value["standalone"] = current
            observations.append(value)
            time.sleep(0.25)
        before_job_log = job_log.read_text()
        before_standalone_log = standalone_log.read_text()
        assert before_job_log.count(job_prefix) == 1, before_job_log
        assert before_standalone_log.count(standalone_prefix) == 1, (
            before_standalone_log
        )
        stop(job_waiter)
        stop(standalone_waiter)
        session.crash_daemon()
        session.start()
        resumed = queued(waiting)
        assert resumed["job"]["id"] == run_id
        assert inspect(blocker)["instance"]["attempt"] == owner["attempt"]
        after_restart = standalone()
        assert after_restart["source"] == standalone_pending["source"]
        assert after_restart.get("worker") == owner.get("worker")
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request(
                "POST",
                "/v1/runs",
                body=json.dumps(
                    {
                        "request_id": standalone_request,
                        "worker": owner.get("worker"),
                        "run": standalone_pending["run"],
                    }
                ),
                headers={"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            replay = json.loads(response.read())
            assert (
                response.status == 200
                and replay["source"] == standalone_pending["source"]
            ), replay
        finally:
            connection.close()
        job_waiter = watch(job_args, job_log, "a")
        standalone_waiter = watch(standalone_args, standalone_log, "a")
        remove(blocker)
        completed = session.wait(
            lambda: (
                value
                if (value := inspect(waiting))["job"]["state"]["kind"] == "finished"
                else None
            ),
            timeout=120,
        )
        assert completed["job"]["id"] == run_id
        assert completed["job"]["attempts"] == 1, completed
        assert completed["job"]["state"]["result"]["kind"] == "exited", completed
        assert completed["job"]["state"]["result"]["outcome"] == {
            "kind": "code",
            "value": 0,
        }, completed
        assert inspect(cancelled_id).get("instance") is None
        output, _ = standalone_waiter.communicate(timeout=120)
        assert standalone_waiter.returncode == 0, standalone_log.read_text()
        assert output.strip() == "capacity-standalone", output
        waited, _ = job_waiter.communicate(timeout=120)
        assert job_waiter.returncode == 0, job_log.read_text()
        assert json.loads(waited)["id"] == run_id
        creation = standalone()
        assert creation["instance"].get("worker") == owner.get("worker")
        standalone_instance = session.wait(
            lambda: (
                value
                if (value := session.inspect(creation["instance"]["id"]))[
                    "observed"
                ].get("outcome")
                == {"kind": "code", "value": 0}
                else None
            ),
            timeout=30,
        )
        assert standalone_instance["spec"]["image"] == owner["spec"]["image"]
        assert (
            session.command("logs", standalone_instance["id"]).count(
                "CAPACITY-STANDALONE"
            )
            == 1
        )
        standalone_grant = command("egress", "status", standalone_instance["id"])[
            "grant"
        ]
        assert standalone_grant["usage"]["requests"] == 1
        grant = command("egress", "status", completed["instance"]["id"])["grant"]
        assert grant["usage"]["requests"] == 1
        (report / "capacity-wait.json").write_text(
            json.dumps(
                {
                    "blocker": owner,
                    "pending": pending,
                    "while_waiting": observations,
                    "after_restart": resumed,
                    "completed": completed,
                    "grant": grant,
                    "cancelled": inspect(cancelled_id),
                    "standalone_pending": standalone_pending,
                    "standalone_after_restart": after_restart,
                    "standalone_completed": standalone_instance,
                    "standalone_grant": standalone_grant,
                    "job_wait_before_restart": before_job_log,
                    "standalone_wait_before_restart": before_standalone_log,
                },
                indent=2,
            )
            + "\n"
        )
        print(
            "CAPACITY: no instance while queued; original run completed once after release",
            flush=True,
        )
        return [blocker_grant, grant["id"], standalone_grant["id"]]
    finally:
        for process in processes:
            if process.poll() is None:
                stop(process)
        if standalone_pending is not None:
            current = standalone()
            if "instance" in current:
                session.command("rm", current["instance"]["id"])
            elif current["state"]["kind"] == "pending":
                session.command("cancel", standalone_request)
        remove(blocker)
        remove(cancelled)
