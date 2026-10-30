"""Run an agent tree whose model calls go through a credential broker.

A planner with brokered egress (public access plus the policy's broker routes)
calls a fake streaming model, starts answerers that call it through their own
attempts' grants, follows one answerer's live output, and runs a command in it.
Runs inside test_restricted_network's namespace, whose fixture upstream serves
`page.fixture.test` with a test CA.
"""

import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

from acceptance_process import process as process_alive
from cli_session import CliSession

REPO = Path(__file__).resolve().parent.parent
QUESTIONS = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"]
ANSWERERS = 3


def free_endpoint():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


def enroll(session, root, execution, report):
    """Run one enrolled worker beside the controller, using the fixture DNS."""
    execution.mkdir(mode=0o700)
    session.command("cluster", "init", "--endpoint", free_endpoint())
    enrollment = root / "enrollment.json"
    session.command("cluster", "token", "--output", enrollment)
    joined = subprocess.run(
        [
            session.cell,
            "node",
            "join",
            "--state-dir",
            execution,
            "--enrollment-file",
            enrollment,
        ],
        capture_output=True,
        check=True,
        timeout=15,
        env=session.environment,
    )
    node = json.loads(joined.stdout)["node"]
    with (report / "worker.log").open("wb") as output:
        worker = subprocess.Popen(
            [
                session.cell,
                "worker",
                "--state-dir",
                execution,
                "--diagnostic-unjailed",
                "--ingress-endpoint",
                free_endpoint(),
                "--dns-upstream",
                "1.2.3.53",
            ],
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=output,
            env=session.environment,
        )

    def capable():
        if worker.poll() is not None:
            raise RuntimeError("enrolled worker exited; inspect worker.log")
        nodes = json.loads(session.command("cluster", "nodes", "--json"))
        return any(
            entry["id"] == node
            and entry["availability"] == "online"
            and "restricted_egress"
            in (entry.get("report") or {}).get("capabilities", [])
            for entry in nodes
        )

    session.wait(capable, 60)
    return worker


def replica_configs(execution, ordinal):
    """Attempt configurations of answerer replica `ordinal`."""
    for path in (execution / "attempts").glob("*/supervisor.json"):
        try:
            config = json.loads(path.read_bytes())
        except (FileNotFoundError, json.JSONDecodeError):
            continue
        replica = config.get("spec", {}).get("env", {}).get("CELL_REPLICA", "")
        if replica.startswith("answerers-") and replica.endswith(f"-{ordinal}"):
            yield path


def answerer_vm(execution, ordinal):
    """The running VMM of answerer replica `ordinal`, if any."""
    for path in replica_configs(execution, ordinal):
        try:
            status = json.loads((path.parent / "status.json").read_bytes())
        except (FileNotFoundError, json.JSONDecodeError):
            continue
        if status.get("vmm", {}).get("kind") == "running":
            pid = status["vmm"]["process"]["pid"]
            return {"pid": pid, "attempt": path.parent.name}
    return None


def run(root, report, image, assets, enrolled):
    state = root / "cell"
    state.mkdir(mode=0o700)
    key_path = root / "authority.key"
    session = CliSession(
        REPO / "target/debug/cell",
        state,
        report,
        True,
        assets,
        daemon_args=[
            "--dns-upstream",
            "1.2.3.53",
            "--secret-key-file",
            str(key_path),
        ],
        default_egress=None,
        environment={"SSL_CERT_FILE": str(root / "ca.pem")},
    )
    execution = root / "worker" if enrolled else state
    worker = None
    identities = {}
    token = (root / "broker.token").read_bytes()
    subprocess.run(
        [session.cell, "secret", "keygen", "--output", key_path],
        capture_output=True,
        check=True,
        timeout=10,
    )

    def command(*args, timeout=60):
        return json.loads(session.command(*args, timeout=timeout))

    def remember():
        for path in (execution / "attempts").glob("*/status.json"):
            try:
                value = json.loads(path.read_bytes())
            except (FileNotFoundError, json.JSONDecodeError):
                continue
            for record in [value["supervisor"]] + (
                [value["vmm"]["process"]]
                if value.get("vmm", {}).get("kind") == "running"
                else []
            ):
                identities[(record["pid"], record["start_ticks"])] = record

    def publish(name, definition):
        path = root / f"{name}.json"
        path.write_text(json.dumps(definition))
        return command("egress", "put", name, "--file", path)["reference"]

    try:
        session.start()
        if enrolled:
            worker = enroll(session, root, execution, report)
        secret = subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "secret",
                "put",
                "model-key",
                "--json",
            ],
            input=token,
            capture_output=True,
            check=True,
            timeout=10,
            env=session.environment,
        )
        limits = {
            "concurrent": 4,
            "requests": 64,
            "bytes": 1048576,
            "lifetime_seconds": 600,
            "idle_seconds": 30,
        }
        route = publish(
            "model",
            {
                "kind": "broker",
                "spec": {
                    "upstream": {"host": "page.fixture.test", "port": 443},
                    "methods": ["POST"],
                    "paths": ["/v1/messages"],
                    "secret": json.loads(secret.stdout)["reference"],
                    "credential_header": "authorization",
                    "credential_prefix": "Bearer ",
                    # The SDK's API version must reach the upstream.
                    "request_headers": ["anthropic-version"],
                    "response_headers": ["request-id"],
                    "limits": limits,
                },
            },
        )
        publish(
            "agents",
            {
                "kind": "policy",
                "spec": {
                    "brokers": {"model": route},
                    "permissions": [],
                    "limits": limits,
                },
            },
        )
        session.command(
            "image", "import", "--name", "ledger-examples", image, timeout=300
        )
        for name in ("tasks", "answers"):
            session.command("ledger", "create", name)
        planner = root / "planner.toml"
        planner.write_text(
            'name = "planner"\nkind = "job"\nimage = "ledger-examples"\n'
            "command = "
            + json.dumps(
                [
                    "python",
                    "/app/agents.py",
                    "plan",
                    "ledger-examples",
                    str(ANSWERERS),
                    *QUESTIONS,
                ]
            )
            + "\n"
            'ledgers = [{ name = "tasks", access = "append" }, { name = "answers", access = "append" }]\n'
            f'children = {{ max = 1, cpu = {ANSWERERS}, memory = "{ANSWERERS * 256}MiB", images = ["ledger-examples"] }}\n\n'
            '[resources]\ncpu = 1\nmemory = "256MiB"\nwritable = "64MiB"\n\n'
            "[job]\ntimeout_ms = 300000\n"
            + ('\n[placement]\nmode = "cluster"\n' if enrolled else "")
        )
        started = time.monotonic()
        session.command(
            "deploy", "-d", planner, "--egress-policy", "brokered:agents", timeout=400
        )
        # Kill one answerer's VM as soon as it runs. The planner can finish only
        # if that answerer restarts as the same replica and does its share.
        killed = session.wait(lambda: answerer_vm(execution, 1), 300)
        os.kill(killed["pid"], signal.SIGKILL)
        attempts = {killed["attempt"]}

        def finished():
            attempts.update(path.parent.name for path in replica_configs(execution, 1))
            job = command("workload", "inspect", "planner")
            state = (job.get("job") or {}).get("state", {})
            return job["job"] if state.get("kind") == "finished" else None

        run = {"job_submission": session.wait(finished, 400)}
        seconds = round(time.monotonic() - started, 2)
        assert len(attempts) >= 2, attempts
        remember()
        instance = command("workload", "inspect", "planner")["instance"]
        output = session.command("logs", instance["id"])
        assert run["job_submission"]["state"]["result"]["outcome"] == {
            "kind": "code",
            "value": 0,
        }, (run, output)
        summary = json.loads(
            next(line for line in output.splitlines() if line.startswith("{"))
        )
        (report / "agents.json").write_text(json.dumps(summary, indent=2) + "\n")
        assert summary["outline"].startswith("answer to plan:"), summary
        answers = summary["answers"]
        assert [item["reply"] for item in answers] == [
            f"answer to {question}" for question in QUESTIONS
        ], answers
        assert len({item["worker"] for item in answers}) == ANSWERERS, answers
        assert "answered" in summary["followed"], summary
        probe = summary["probe"]
        assert probe["state"] == "exited", probe
        assert probe["outcome"] == {"kind": "code", "value": 0}, probe
        assert len(probe["stdout"].split()) == len(QUESTIONS) // ANSWERERS, probe
        [model] = summary["brokers"]
        assert model["name"] == "model" and model["paths"] == ["/v1/messages"]
        # Brokered egress keeps public access; no proxy settings reach the guest.
        assert "CELL_BROKER_URL" in summary["environment"], summary
        assert "HTTP_PROXY" not in summary["environment"], summary
        observed = json.loads((root / "broker-observed.json").read_text())
        # The restarted answerer may ask again for a task it had started.
        assert observed["requests"] >= 1 + len(QUESTIONS), observed
        assert observed["credential_matches"], observed
        ledger_text = session.command("ledger", "read", "answers")
        for text in (output, ledger_text, json.dumps(summary)):
            assert token.decode() not in text
        for workload in json.loads(session.command("workload", "ls", "--json")):
            session.command("workload", "rm", workload["id"])
        session.wait(lambda: json.loads(session.command("ps", "--json")) == [], 120)
        session.wait(
            lambda: all(not process_alive(record) for record in identities.values()),
            60,
        )
        first_tokens = [item["first_token"] for item in answers]
        return {
            "scope": "diagnostic_firecracker_brokered_agent_tree",
            "execution": "enrolled" if enrolled else "local",
            "checks": [
                "planner_and_answerers_call_the_model_through_their_own_brokered_grants",
                "streamed_replies_arrive_through_the_broker",
                "children_inherit_the_parents_pinned_policy",
                "parent_follows_a_running_childs_output",
                "parent_runs_a_command_in_a_running_child",
                "killed_answerer_restarts_as_the_same_replica",
                "credential_absent_from_logs_ledgers_and_guest_replies",
                "public_egress_without_proxy_settings",
                "all_processes_ended",
            ],
            "seconds": seconds,
            "planner_first_token": summary["first_token"],
            "answer_first_token": [min(first_tokens), max(first_tokens)],
            "answer_seconds": [
                min(item["seconds"] for item in answers),
                max(item["seconds"] for item in answers),
            ],
        }
    finally:
        remember()
        if worker is not None:
            worker.terminate()
            worker.wait(timeout=30)
        session.stop_daemon()
