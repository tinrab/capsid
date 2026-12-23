"""Queue a job and a sandbox behind a service that holds the rest of a node's CPUs."""

import subprocess
import uuid

from acceptance_process import holds, stop

BLOCKER = "capacity-blocker"
CANCELLED = "capacity-cancelled"
WAITING = "waiting-job"
SANDBOX = "waiting-sandbox"
CPUS = 4
PROGRAM = "set -e; /bin/busybox wget -Y on -O /tmp/page http://page.fixture.test/; echo"


def run(lab):
    session = lab.session
    request = str(uuid.uuid4())

    def watch(log, *arguments):
        """Start a command that waits, and add what it reports to `log`."""
        with (lab.directory / log).open("a") as errors:
            child = subprocess.Popen(
                [session.capsid, "--socket", session.socket_path, *arguments],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=errors,
                text=True,
                env=session.environment,
            )
        lab.report.defer(stop, child)
        return child

    def reported(child, log, line):
        assert child.poll() is None, f"the command ended early; see {log}"
        return (lab.directory / log).read_text().count(line) == 1

    def waiting_run():
        return session.json("inspect", request, "--request")

    def queued(name):
        value = lab.inspect(name)
        assert value["job"]["attempts"] == 0, value
        assert value.get("instance") is None, value
        assert value["job"]["state"]["kind"] == "pending", value
        return value

    def job_definition(name):
        return lab.definition(name, "job", f"{PROGRAM} QUEUED", timeout_ms=5000)

    # The service that runs already has one CPU.
    lab.deploy(
        lab.definition(
            BLOCKER,
            "service",
            "mkdir -p /state; touch /state/ready; while :; do sleep 1; done",
            cpu=CPUS - 1,
        )
    )
    blocker = lab.ready_instance(BLOCKER)
    lab.grants.append(lab.details(blocker)["grant"]["id"])
    lab.deploy(job_definition(WAITING))
    session.wait(
        lambda: queued(WAITING)["workload"]["replicas"][0].get("blocked"), timeout=30
    )
    job = queued(WAITING)["job"]["id"]
    wait_job = ("workload", "wait", WAITING, "--run", job)
    waiting = watch("job-wait.log", *wait_job)
    session.wait(
        lambda: reported(waiting, "job-wait.log", "waiting for placement:"), timeout=30
    )
    start_sandbox = (
        *("run", "--name", SANDBOX, "--request-id", request, "--detach"),
        *("--memory-mib", "512", "--writable-mib", "128", "--cpus", "1"),
        *("--egress-policy", lab.policy, "--entrypoint", "/bin/sh", "--user", "0:0"),
        *(blocker["creation_input"]["run"]["image"], "--", "-c", f"{PROGRAM} QUEUED"),
    )
    starting = watch("sandbox-wait.log", *start_sandbox)
    notice = f"run request {request}: placement blocked:"
    session.wait(lambda: reported(starting, "sandbox-wait.log", notice), timeout=30)
    source = waiting_run()["source"]

    def still_queued():
        value = waiting_run()
        return (
            queued(WAITING)["job"]["id"] == job
            and value["state"]["kind"] == "pending"
            and value["state"]["stage"] == "capacity"
            and value["source"] == source
        )

    assert still_queued()
    lab.deploy(job_definition(CANCELLED))
    cancelled = session.wait(lambda: queued(CANCELLED), timeout=30)["workload"]["id"]
    lab.remove(CANCELLED)
    # Longer than the job may run: waiting isn't part of its time.
    holds(still_queued, 6, description="the queue for CPUs")
    lab.report.check(
        "a job and a sandbox without room wait without an instance, and say so once",
        reported(waiting, "job-wait.log", "waiting for placement:")
        and reported(starting, "sandbox-wait.log", notice),
    )
    stop(waiting)
    stop(starting)
    session.crash_daemon()
    session.start()
    assert still_queued()
    replay = session.request(
        "POST", "/v1/runs", {"request_id": request, "run": waiting_run()["run"]}
    )
    lab.report.check(
        "what waits for room keeps its place through a crash of the controller",
        replay["source"] == source
        and lab.inspect(BLOCKER)["instance"]["attempt"] == blocker["attempt"],
    )

    waiting = watch("job-wait.log", *wait_job)
    starting = watch("sandbox-wait.log", *start_sandbox)
    lab.remove(BLOCKER)
    waiting.communicate(timeout=120)
    assert waiting.returncode == 0, "see job-wait.log"
    completed = lab.inspect(WAITING)["job"]
    assert completed["id"] == job and completed["attempts"] == 1, completed
    result = completed["state"]["result"]
    assert result["outcome"] == {"kind": "code", "value": 0}, completed
    output, _ = starting.communicate(timeout=120)
    assert starting.returncode == 0 and output.strip() == SANDBOX, output
    sandbox = waiting_run()["instance"]
    session.wait(
        lambda: (
            session.inspect(sandbox["id"])["observed"].get("outcome")
            == {"kind": "code", "value": 0}
        ),
        timeout=30,
    )
    assert session.command("logs", sandbox["id"]).count("QUEUED") == 1
    for instance in (lab.inspect(WAITING)["instance"], session.inspect(sandbox["id"])):
        grant = lab.details(instance)["grant"]
        assert grant["usage"]["requests"] == 1, grant
        lab.grants.append(grant["id"])
    lab.report.check(
        "both run once when there is room, and a job removed from the queue never runs",
        lab.inspect(cancelled).get("instance") is None,
    )
    session.command("rm", sandbox["id"])
    lab.remove(WAITING)
