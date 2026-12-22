"""A tree of agents whose model calls go through a credential broker.

A planner with public access and one broker route calls a fake streaming model, starts
answerers that call it under grants of their own, follows the output of one, and runs a
command in it.
"""

import json
import signal

from acceptance_arguments import LEDGER_IMAGE
from acceptance_process import kill
from manifest import write_manifest
from restricted_lab import broker_route

QUESTIONS = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"]
ANSWERERS = 3
IMAGE = "ledger-examples"
LIMITS = {
    "concurrent": 4,
    "requests": 64,
    "bytes": 1048576,
    "lifetime_seconds": 600,
    "idle_seconds": 30,
}


def attempts_of(lab, ordinal):
    """The directories of the attempts of answerer replica `ordinal`."""
    for path in (lab.execution / "attempts").glob("*/supervisor.json"):
        try:
            environment = json.loads(path.read_bytes())["spec"]["environment"]
        except (FileNotFoundError, json.JSONDecodeError):
            continue
        replica = environment.get("CAPSID_REPLICA", "")
        if replica.startswith("answerers-") and replica.endswith(f"-{ordinal}"):
            yield path.parent


def running_vmm(lab, ordinal):
    """The VMM of answerer replica `ordinal`, with the name of its attempt."""
    for directory in attempts_of(lab, ordinal):
        try:
            runtime = json.loads((directory / "status.json").read_bytes())["runtime"]
        except (FileNotFoundError, json.JSONDecodeError):
            continue
        if runtime["kind"] == "running":
            return directory.name, runtime["process"]
    return None


def run(lab):
    session, check, token = lab.session, lab.report.check, lab.upstream.token
    secret = session.json("secret", "put", "model-key", input=token)["reference"]
    model = broker_route(
        secret,
        "/v1/messages",
        limits=LIMITS,
        # The SDK's API version must reach the upstream.
        request_headers=["anthropic-version"],
        response_headers=["request-id"],
    )
    brokers = {"model": lab.publish("model", model)}
    policy = {"brokers": brokers, "permissions": [], "limits": LIMITS}
    lab.publish("agents", {"kind": "policy", "spec": policy})
    session.import_image(LEDGER_IMAGE, IMAGE)
    for name in ("tasks", "answers"):
        session.command("ledger", "create", name)
    planner = write_manifest(
        lab.root,
        {
            "name": "planner",
            "kind": "job",
            "image": IMAGE,
            "argv": [
                *("python", "/app/agents.py", "plan"),
                *(IMAGE, str(ANSWERERS), *QUESTIONS),
            ],
            "ledgers": [
                {"name": "tasks", "access": "append"},
                {"name": "answers", "access": "append"},
            ],
            "children": {
                "max": 1,
                "vcpus": ANSWERERS,
                "memory_mib": ANSWERERS * 256,
                "images": [IMAGE],
            },
            "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
            "job": {"timeout_ms": 300000},
        },
    )
    session.command(
        *("deploy", "--detach", planner, "--egress-policy", "brokered:agents"),
        timeout=400,
    )
    # The planner can finish only if the answerer that loses its VM restarts as the
    # same replica and does its share.
    attempt, vmm = session.wait(lambda: running_vmm(lab, 1), 300)
    assert kill(vmm, signal.SIGKILL), vmm
    attempts = {attempt}

    def finished():
        attempts.update(directory.name for directory in attempts_of(lab, 1))
        value = session.json("workload", "inspect", "planner")
        job = value.get("job")
        return value if job and job["state"]["kind"] == "finished" else None

    value = session.wait(finished, 400)
    output = session.command("logs", value["instance"]["id"])
    outcome = value["job"]["state"]["result"]["outcome"]
    assert outcome == {"kind": "code", "value": 0}, (value, output)
    lines = output.splitlines()
    summary = json.loads(next(line for line in lines if line.startswith("{")))
    lab.save("agents", summary)
    assert summary["outline"].startswith("answer to plan:"), summary
    answers = summary["answers"]
    replies = [answer["reply"] for answer in answers]
    check(
        "a planner gets each answer from the model through its answerers",
        replies == [f"answer to {question}" for question in QUESTIONS]
        and len({answer["worker"] for answer in answers}) == ANSWERERS,
    )
    check(
        "an answerer whose VM was killed restarts as the same replica",
        len(attempts) > 1,
    )
    probe = summary["probe"]
    check(
        "a planner follows a running answerer's output and runs a command in it",
        "answered" in summary["followed"]
        and probe["state"] == "exited"
        and probe["outcome"] == {"kind": "code", "value": 0}
        and len(probe["stdout"].split()) == len(QUESTIONS) // ANSWERERS,
    )
    [broker] = summary["brokers"]
    assert broker["name"] == "model" and broker["paths"] == ["/v1/messages"], broker
    check(
        "brokered egress keeps public access, without proxy settings in the guest",
        "CAPSID_BROKER_URL" in summary["environment"]
        and "HTTP_PROXY" not in summary["environment"],
    )
    observed = lab.upstream.observed()
    # The restarted answerer may ask again for a task it had started.
    assert observed["requests"] >= 1 + len(QUESTIONS), observed
    texts = (output, session.command("ledger", "read", "answers"), json.dumps(summary))
    check(
        "the model gets the credential, which no log, ledger, or reply of a guest has",
        observed["credential_matches"] and not any(token in text for text in texts),
    )
    session.remove_everything()
    lab.finish(token)
