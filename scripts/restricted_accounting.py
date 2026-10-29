"""Lose committed enrolled accounting replies without replaying guest mutations."""

import json
import subprocess

from test_egress_proxy import end


def run(session, root, report, instance, execution_state):
    flags = execution_state / "faults"
    flags.mkdir(mode=0o700, exist_ok=True)
    directory = execution_state / "attempts" / instance["attempt"]
    original_lease = json.loads((directory / "network.json").read_text())
    original_status = json.loads((directory / "status.json").read_text())
    observations, checks = [], []

    def command(*args):
        return json.loads(session.command(*args))

    def inspect():
        return command("egress", "status", instance["id"])

    def idle():
        value = inspect()
        return value if not value["open_operations"] else None

    def count():
        return json.loads((root / "broker-observed.json").read_text())["requests"]

    def arguments(program):
        return [
            session.cell,
            "--socket",
            session.socket_path,
            "exec",
            instance["id"],
            "--",
            "/bin/sh",
            "-c",
            program,
        ]

    def guest(program):
        return subprocess.run(
            arguments(program),
            capture_output=True,
            timeout=15,
            env=session.environment,
        )

    mutation = (
        "/bin/busybox wget -T 3 -Y off -O /state/accounting-result "
        '--post-data=fixture "$CELL_BROKER_URL/api/v1/stream"'
    )
    for stage, outcome in [
        ("reserve", "cancelled"),
        ("dispatch", "uncertain"),
        ("credit", "uncertain"),
        ("close", "completed"),
    ]:
        print(f"ACCOUNTING: losing committed {stage} reply", flush=True)
        before = session.wait(idle, timeout=15)
        observed = count()
        flag = flags / f"egress_{stage}_reply"
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.with_suffix(".hold").touch()
        flag.write_text("lose committed accounting response\n")
        client = subprocess.Popen(
            arguments(mutation),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=session.environment,
        )
        try:
            session.wait(lambda: flag.with_suffix(".reached").exists(), timeout=10)
            reached = json.loads(flag.with_suffix(".reached").read_text())
            operations = command("egress", "operations", before["grant"]["id"])[
                "operations"
            ]
            committed = next(
                value for value in operations if value["id"] == reached["binding"]
            )
            flag.unlink()
            client.communicate(timeout=15)
            code = client.returncode
        finally:
            flag.unlink(missing_ok=True)
            flag.with_suffix(".hold").unlink(missing_ok=True)
            end(client)
        assert (code == 0) == (stage == "close"), stage
        after = session.wait(idle, timeout=15)
        retained = command("egress", "operations", after["grant"]["id"])["operations"]
        operation = next(
            value for value in retained if value["id"] == reached["binding"]
        )
        assert operation["state"] == {"kind": "closed", "outcome": outcome}, operation
        for key in ("id", "grant", "generation", "deadline_millis", "target"):
            assert operation[key] == committed[key], (stage, key)
        assert operation["bytes"] >= committed["bytes"]
        assert after["grant"]["id"] == before["grant"]["id"]
        assert after["grant"]["generation"] == before["grant"]["generation"]
        assert (
            after["grant"]["usage"]["requests"]
            == before["grant"]["usage"]["requests"] + 1
        )
        assert after["grant"]["usage"]["bytes"] >= before["grant"]["usage"]["bytes"]
        assert count() == observed + (stage == "close")
        session.wait(
            lambda: (
                guest(
                    "/bin/busybox wget -T 3 -Y on -O /state/accounting-page "
                    "http://page.fixture.test/"
                ).returncode
                == 0
            ),
            timeout=15,
        )
        assert count() == observed + (stage == "close")
        assert guest(mutation).returncode == 0
        assert count() == observed + (stage == "close") + 1
        current_lease = json.loads((directory / "network.json").read_text())
        current_status = json.loads((directory / "status.json").read_text())
        for key in ("supervisor", "proxy", "dns", "gateway"):
            assert current_lease.get(key) == original_lease.get(key), (stage, key)
        assert current_status["vmm"] == original_status["vmm"]
        current = session.inspect(instance["id"])
        assert current["attempt"] == instance["attempt"]
        assert current["observed"]["kind"] == "running"
        observations.append(
            {
                "stage": stage,
                "before": before,
                "after_cleanup": after,
                "retained_operation": operation,
                "committed_operation": committed,
                "fault": reached,
                "broker_requests_after_explicit_mutation": count(),
            }
        )
        (report / "accounting-loss.json").write_text(
            json.dumps(observations, indent=2) + "\n"
        )
        checks.append(
            f"lost_enrolled_{stage}_reply_keeps_credit_and_identity_without_replay"
        )
    return checks
