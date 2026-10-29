"""Hold admission or committed grant replies while a finite job waits to start."""

import json
import subprocess
import time
import uuid

from cli_session import UnixHTTP


def run(
    session,
    execution_state,
    report,
    definition,
    policy,
    admission_busy=False,
    preparation_rejected=None,
    restart_controller=False,
):
    if preparation_rejected:
        return rejected(
            session, execution_state, report, definition, policy, preparation_rejected
        )
    flags = (execution_state if admission_busy else session.root) / "faults"
    flags.mkdir(mode=0o700, exist_ok=True)
    flag = flags / (
        "worker_admission_busy" if admission_busy else "egress_launch_reply"
    )
    flag.write_text("hold admission or grant delivery\n")
    if not admission_busy:
        flag.with_suffix(".hold").touch()
    snapshots = []
    waiter = None

    def command(*args):
        return json.loads(session.command(*args))

    def inspect():
        return command("workload", "inspect", "preparation-job")

    try:
        print(f"PREPARATION: holding {flag.name}", flush=True)
        session.command(
            "deploy",
            definition,
            "--egress-policy",
            policy,
            "--detach",
            "--json",
            "--request-id",
            str(uuid.uuid4()),
        )
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=120)
        pending = session.wait(
            lambda: (
                value
                if (value := inspect())["job"]["state"]["kind"] == "preparing"
                and value["instance"]["observed"]
                == {
                    "kind": "pending",
                    "stage": "admission" if admission_busy else "preparation",
                    "reason": "resource_capacity"
                    if admission_busy
                    else "authority_unavailable",
                }
                else None
            )
        )
        instance = pending["instance"]
        diagnostic_path = report / "preparation-wait.log"

        def watch(mode):
            with diagnostic_path.open(mode) as diagnostics:
                return subprocess.Popen(
                    [
                        str(session.cell),
                        "--socket",
                        str(session.socket_path),
                        "workload",
                        "wait",
                        "preparation-job",
                        "--run",
                        pending["job"]["id"],
                        "--json",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=diagnostics,
                    text=True,
                    env=session.environment,
                )

        waiter = watch("w")
        grant = (
            None
            if admission_busy
            else command("egress", "status", instance["id"])["grant"]
        )
        if grant is not None:
            assert grant["usage"] == {"requests": 0, "bytes": 0, "active": 0}
        # Six seconds exceed both the three-second grant RPC deadline and this
        # job's five-second execution timeout. No application has started yet.
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            current = inspect()
            assert current["job"]["attempts"] == 0
            assert current["job"]["state"]["kind"] == "preparing"
            assert current["instance"]["attempt"] == instance["attempt"]
            assert not (
                execution_state / "attempts" / instance["attempt"] / "launch.intent"
            ).exists()
            if admission_busy:
                unavailable = session.execute(
                    "egress", "status", instance["id"], expected=1
                )
                assert (
                    "no restricted-network grant issued for the current attempt"
                    in unavailable.stderr
                ), unavailable.stderr
                retained = None
                assert current["instance"]["observed"] == {
                    "kind": "pending",
                    "stage": "admission",
                    "reason": "resource_capacity",
                }
            else:
                retained = command("egress", "status", instance["id"])["grant"]
                assert (
                    retained["id"] == grant["id"]
                    and retained["usage"] == grant["usage"]
                )
            snapshots.append({"job": current["job"], "grant": retained})
            time.sleep(0.25)
        if restart_controller and not admission_busy:
            waiter.kill()
            waiter.communicate(timeout=5)
            session.crash_daemon()
            session.start()
            resumed = session.wait(
                lambda: (
                    value
                    if (value := inspect())["instance"]["observed"]
                    == {
                        "kind": "pending",
                        "stage": "preparation",
                        "reason": "authority_unavailable",
                    }
                    else None
                )
            )
            assert resumed["job"]["attempts"] == 0
            assert resumed["instance"]["attempt"] == instance["attempt"]
            retained = command("egress", "status", instance["id"])["grant"]
            assert retained["id"] == grant["id"] and retained["usage"] == grant["usage"]
            waiter = watch("a")
            session.wait(
                lambda: (
                    diagnostic_path.read_text().count(
                        "authenticated controller authority is unavailable"
                    )
                    == 2
                )
            )
        flag.unlink()
        output, _ = waiter.communicate(timeout=120)
        assert waiter.returncode == 0, diagnostic_path.read_text()
        completed = json.loads(output)
        diagnostic = (
            "worker resource capacity is unavailable"
            if admission_busy
            else "authenticated controller authority is unavailable"
        )
        messages = diagnostic_path.read_text()
        assert messages.count(diagnostic) == (
            2 if restart_controller and not admission_busy else 1
        ), messages
        line = next(line for line in messages.splitlines() if diagnostic in line)
        assert all(instance[key] in line for key in ["id", "attempt", "operation"]), (
            line
        )
        assert completed["attempts"] == 1
        assert completed["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        finished = inspect()["instance"]
        assert finished["attempt"] == instance["attempt"]
        recovered = command("egress", "status", instance["id"])["grant"]
        assert recovered["scope"]["attempt"] == instance["attempt"]
        if grant is not None:
            assert recovered["id"] == grant["id"]
            assert recovered["generation"] == grant["generation"]
            assert (
                recovered["scope"] == grant["scope"]
                and recovered["policy"] == grant["policy"]
            )
        assert recovered["usage"]["requests"] == 1 and recovered["usage"]["active"] == 0
        (
            report
            / ("admission-busy.json" if admission_busy else "preparation-loss.json")
        ).write_text(
            json.dumps(
                {
                    "waiting": snapshots,
                    "completed": completed,
                    "grant": recovered,
                    "pending_diagnostic": line,
                    "controller_restarted_during_preparation": restart_controller
                    and not admission_busy,
                },
                indent=2,
            )
            + "\n"
        )
        print(
            "PREPARATION: completed the original waiting attempt exactly once",
            flush=True,
        )
        return recovered["id"]
    finally:
        if waiter is not None:
            if waiter.poll() is None:
                waiter.kill()
                waiter.communicate(timeout=5)
            if waiter.stdout is not None:
                waiter.stdout.close()
        flag.unlink(missing_ok=True)
        flag.with_suffix(".hold").unlink(missing_ok=True)
        for workload in command("workload", "ls", "--json"):
            if workload["name"] == "preparation-job":
                session.command("workload", "rm", workload["id"])


def rejected(session, execution_state, report, definition, policy, code):
    flags = session.root / "faults"
    flags.mkdir(mode=0o700, exist_ok=True)
    flag = flags / "egress_launch_rejected"
    flag.write_text(code + "\n")

    def command(*args):
        return json.loads(session.command(*args))

    try:
        print(f"PREPARATION: rejecting committed grant with {code}", flush=True)
        session.command(
            "deploy",
            definition,
            "--egress-policy",
            policy,
            "--detach",
            "--json",
            "--request-id",
            str(uuid.uuid4()),
        )
        session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=120)
        result = session.execute(
            "workload", "wait", "preparation-job", "--json", expected=125
        )
        completed = json.loads(result.stdout)
        assert completed["attempts"] == 1 and completed["state"]["kind"] == "finished"
        outcome = completed["state"]["result"]
        assert outcome["kind"] == "failed" and outcome["code"] == code
        inspection = command("workload", "inspect", "preparation-job")
        settings = inspection["revision"]["spec"]["job"]
        assert settings["retry"] == "on-failure" and settings["max_attempts"] == 2
        instance = inspection["instance"]
        assert instance["attempt"] == outcome["attempt"]
        observed = instance["observed"]
        assert observed["kind"] == "failed" and observed["stage"] == "preparation"
        assert observed["code"] == code
        assert "restricted network authority rejected launch" in observed["reason"]
        for name in ["launch.intent", "supervisor.json"]:
            assert not (
                execution_state / "attempts" / instance["attempt"] / name
            ).exists()
        connection = UnixHTTP(session.socket_path)
        try:
            connection.request("GET", f"/v1/operations/{instance['operation']}")
            response = connection.getresponse()
            assert response.status == 200
            operation = json.loads(response.read())
        finally:
            connection.close()
        assert (
            operation["state"]["kind"] == "failed"
            and operation["state"]["code"] == code
        )

        def collected():
            grant = command("egress", "status", instance["id"])["grant"]
            return grant if grant["state"]["kind"] == "revoked" else None

        grant = session.wait(collected)
        assert grant["usage"] == {"requests": 0, "bytes": 0, "active": 0}
        record = {
            "settings": settings,
            "completed": completed,
            "instance": instance,
            "operation": operation,
            "grant": grant,
        }
        assert "REJECTION_CANARY" not in json.dumps(record) + result.stderr
        for path in [
            *session.root.rglob("*.json"),
            *session.root.rglob("*.db"),
            *execution_state.rglob("*.json"),
            *execution_state.rglob("*.db"),
            *report.glob("*.log"),
        ]:
            assert b"REJECTION_CANARY" not in path.read_bytes(), path
        (report / "preparation-rejected.json").write_text(
            json.dumps(record, indent=2) + "\n"
        )
        print(
            "PREPARATION: rejection retained and committed grant collected without a VM",
            flush=True,
        )
        return grant["id"]
    finally:
        flag.unlink(missing_ok=True)
        for workload in command("workload", "ls", "--json"):
            if workload["name"] == "preparation-job":
                session.command("workload", "rm", workload["id"])
