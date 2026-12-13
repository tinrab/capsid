#!/usr/bin/env python3
"""Run the examples as their users would.

`chat` needs a GPU, and the server's image from `just fixtures --large`. `batch` needs none.
`platform` pretends to have two kinds of GPU, which needs a fault-injection build.
`rooms` runs the chat rooms of `examples/rooms`: two WebSockets in one room
through an edge route, a room that sleeps and wakes, its history and the alarm
that clears it, the rate limit of one API key, and the Python durable that
counts a room's messages.
`ledgers` runs the key-value store of `examples/ledgers/kv.py`: writes through
each of its three replicas, a holder that crashes and another replica that
takes its claim, and a replica that rebuilds from an empty volume.
"""

import collections
import http.client
import json
import os
import re
import subprocess
import sys
import time

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_suite import REPO, Blocked, suite
from acceptance_websocket import Closed, Refused, WebSocket
from cli_session import CliSession
from cluster_fixture import free_endpoint, stop_attempts
from host_prerequisites import prerequisites, runsc
from pretended_gpus import A100, H100, listing, pretend

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

EXAMPLES = REPO / "examples"
FIXTURES = REPO / "fixtures"
SERVER = "ghcr.io/ggml-org/llama.cpp:server-cuda"


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("example", choices=sorted(CHECKS))
    parser.add_argument(
        "--accept-gpu-driver", help="a version that this runsc does not know"
    )
    args = parser.parse_args()
    # The chat rooms run in Firecracker, and the other examples under gVisor.
    requires = prerequisites if args.example in ("rooms", "ledgers") else runsc
    with suite(args, "cex", requires=requires, example=args.example) as report:
        os.environ["CAPSID_CONFIG_DIR"] = str(report.root / "client")
        state = report.root / "s"
        state.mkdir(mode=0o700)
        CHECKS[args.example](report, state, args)
        report.succeed()


def create_session(report, state, args, *daemon_args):
    session = CliSession(
        args.capsid.resolve(),
        state,
        report.directory,
        True,
        args.assets.resolve(),
        daemon_args=["--gpu-headroom", "0", *daemon_args],
    )
    report.defer(session.stop_daemon)
    return session


def python(report, session, program, *arguments, timeout=600, **environment):
    """Run an example's program with the CLI of this daemon."""
    wrapper = report.root / "capsid"
    if not wrapper.exists():
        # The examples use the active daemon, so this names the one of the suite.
        wrapper.write_text(
            "#!/bin/sh\n"
            f'[ -n "$CAPSID_CREDENTIALS" ] && exec {session.capsid} "$@"\n'
            f'exec {session.capsid} --socket {session.socket_path} "$@"\n'
        )
        wrapper.chmod(0o700)
    result = subprocess.run(
        [sys.executable, str(EXAMPLES / program), *map(str, arguments)],
        env={
            **session.environment,
            "CAPSID": str(wrapper),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "PYTHONDONTWRITEBYTECODE": "1",
            **environment,
        },
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    log = report.directory / f"{program.replace('/', '-')}.log"
    log.write_text(result.stdout + result.stderr)
    assert result.returncode == 0, result.stderr[-4000:]
    return result.stdout


def chat(report, state, args):
    edge = unused_port()
    accepted = args.accept_gpu_driver
    session = create_session(
        report,
        state,
        args,
        *("--edge", f"127.0.0.1:{edge}"),
        *(["--accept-gpu-driver", accepted] if accepted else []),
    )
    if not (FIXTURES / "oci/llama").exists():
        raise Blocked("the image of the server is missing; run `just fixtures --large`")
    session.start()
    try:
        session.wait(lambda: session.json("node", "gpus"), timeout=30)
    except (AssertionError, TimeoutError) as error:
        raise Blocked("this host has no GPU") from error
    if not any("gvisor" in gpu["runtimes"] for gpu in session.json("node", "gpus")):
        raise Blocked("no GPU of this host can be used under gVisor")

    session.command("dataset", "create", "smollm2")
    session.command(
        "dataset", "put", "smollm2", FIXTURES / "models/smollm2", timeout=300
    )
    session.command(
        *("image", "import", "--runtime", "gvisor", "--name", "llama"),
        FIXTURES / "oci/llama",
        timeout=1800,
    )
    manifest = (EXAMPLES / "chat/chat.toml").read_text()
    assert SERVER in manifest
    local = report.root / "chat.toml"
    local.write_text(manifest.replace(SERVER, "llama"))
    session.command("deploy", "-d", local)
    route = session.json(
        *("route", "put", "chat", "--service", "chat", "--port", "8080"),
        *("--wait-timeout", "5m"),
    )
    key = session.json("key", "create", "chat", "--route", "chat")["secret"]

    def served():
        """Whether the edge knows the route, which takes it a moment."""
        client = http.client.HTTPConnection("127.0.0.1", edge, timeout=10)
        try:
            client.request("GET", "/", headers={"Host": route["host"]})
            return client.getresponse().status == 401
        finally:
            client.close()

    session.wait(served, timeout=30)

    def holders():
        return [
            gpu["holder"] for gpu in session.json("node", "gpus") if "holder" in gpu
        ]

    def ask(question):
        started = time.monotonic()
        answer = python(
            report,
            session,
            "chat/chat.py",
            question,
            CHAT_KEY=key,
            CHAT_URL=f"http://127.0.0.1:{edge}",
            CHAT_HOST=route["host"],
        )
        return answer, time.monotonic() - started

    def used_mib():
        """What the host's driver says is in use, whoever uses it."""
        output = subprocess.run(
            ["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        return sum(int(line) for line in output.split())

    assert not holders()
    before = used_mib()
    answer, cold = ask("What is the capital of France? Answer in one sentence.")
    report["answer"] = answer
    assert "Paris" in answer, answer
    report.check("the_first_question_starts_the_model_and_is_answered")
    assert len(holders()) == 1, holders()
    log = session.command("logs", "service/chat")
    (report.directory / "server.log").write_text(log)
    report["gpu_mib"] = used_mib() - before
    # The weights alone have more than this.
    assert report["gpu_mib"] > 300, log[-2000:]
    report.check("the_model_is_on_the_gpu")
    answer, warm = ask("What is the capital of Italy? Answer in one sentence.")
    assert "Rome" in answer, answer
    report["seconds"] = {"cold": cold, "warm": warm}
    session.wait(lambda: not holders(), timeout=240)
    report.check("the_gpu_is_free_again_when_nobody_asks")
    session.command("workload", "rm", "chat")
    session.wait(lambda: not session.json("ps"), timeout=120)


def batch(report, state, args):
    session = create_session(report, state, args)
    session.start()
    session.command("dataset", "create", "potion")
    session.command("dataset", "put", "potion", FIXTURES / "models/potion", timeout=300)
    session.command(
        *("image", "import", "--runtime", "gvisor", "--name", "batch"),
        FIXTURES / "oci/batch.oci.tar",
        timeout=600,
    )
    output = python(report, session, "batch/batch.py")
    session.wait(lambda: not session.json("ps"), timeout=120)
    found = {
        model: tuple(map(int, numbers))
        for model, *numbers in re.findall(
            r"(\w+): (\d+) texts, (\d+) numbers each, (\d+) next", output
        )
    }
    report["found"] = found
    assert found.keys() == {"small", "large"}, output
    assert all(texts == 1000 for texts, _, _ in found.values()), output
    report.check("every_text_has_a_vector")
    assert found["small"][1] < found["large"][1], output
    report.check("a_parameter_picks_the_model")
    assert all(right > 900 for _, _, right in found.values()), output
    report.check("texts_are_next_to_their_topic")


def platform(report, state, args):
    # Nobody has these GPUs.
    pretend(state, listing("pretended", [H100, A100]))
    session = create_session(report, state, args)
    session.start()
    session.command(
        *("cluster", "init", "--endpoint", free_endpoint()),
        *("--api-listen", f"127.0.0.1:{unused_port()}"),
    )
    kinds = session.wait(
        lambda: sorted({gpu["kind"] for gpu in session.json("node", "gpus")}),
        timeout=60,
    )
    report["kinds"] = kinds
    a100, h100 = kinds
    session.command("pull", "--runtime", "gvisor", DEFAULT_IMAGE, timeout=900)
    output = python(
        report,
        session,
        "platform/provider.py",
        h100,
        a100,
        PLATFORM_IMAGE=DEFAULT_IMAGE,
    )
    report["output"] = output.splitlines()
    for name in ("north", "lab", "south"):
        assert f"{name}: trained for 5.0 seconds" in output, output
    report.check("every_customer_works_with_the_gpu_they_bought")
    assert re.search(rf"south wants a {h100}: .*{h100}", output), output
    report.check("a_customer_gets_no_other_kind")
    assert re.search(r"south wants more: .*budget", output), output
    report.check("a_spent_budget_refuses_the_next_job")
    amounts = {
        name: float(amount)
        for name, amount in re.findall(r"(\w+(?: \w+)*): ([\d.]+)$", output, re.M)
    }
    report["amounts"] = amounts
    bills = amounts["the provider bills north"] + amounts["the provider bills south"]
    assert bills > 0 and abs(bills - amounts["the provider earns"]) < 0.02, amounts
    assert 0 < amounts["north bills lab"], amounts
    report.check("the_bills_add_up")


def rooms(report, state, args):
    edge = unused_port()
    report.defer(lambda: stop_attempts(state))
    session = create_session(report, state, args, "--edge", f"127.0.0.1:{edge}")
    session.start()

    @report.defer
    def remove():
        """Keep the logs of a failed run, and remove what the suite deployed."""
        if session.daemon is None or session.daemon.poll() is not None:
            return
        if not report.passed:
            for instance in session.json("ps", expected=None) or []:
                logs = session.execute("logs", instance["id"], expected=None)
                path = report.directory / f"{instance['id']}.log"
                path.write_text(logs.stdout + logs.stderr)
            logs = session.execute("script", "logs", "chat", expected=None)
            (report.directory / "chat.log").write_text(logs.stdout + logs.stderr)
        session.execute("durable", "class", "rm", "chat-digest", expected=None)
        session.execute("function", "rm", "chat-summarize", expected=None)
        for name in ("rooms", "limits"):
            session.execute("durable", "class", "rm", name, expected=None)
        session.execute("script", "rm", "chat", expected=None)

    # The room keeps messages for two minutes, long enough for the checks
    # before the alarm clears them, and a key sends 10 a minute.
    example = EXAMPLES / "rooms"
    settings = (example / "chat/script.toml").read_text()
    assert 'KEEP_SECONDS = "120"' in settings, settings
    assert 'MESSAGES_PER_MINUTE = "10"' in settings, settings
    session.command("pull", DEFAULT_IMAGE, timeout=900)

    session.command("durable", "class", "create", example / "rooms.toml")
    session.command("durable", "class", "create", example / "limits.toml")
    deployed = session.json(
        "script", "deploy", example / "chat", "--timeout", "300s", timeout=360
    )
    report.check(
        "the_script_and_its_two_classes_deploy_and_capsid_runs_their_host",
        deployed["state"] == "ready",
    )
    route = session.json("route", "put", "chat", "--durable", "rooms")
    keys = {
        name: session.json("key", "create", name, "--route", "chat")["secret"]
        for name in ("ana", "bob")
    }

    def digest():
        """Run the Python example, and return the counts it prints."""
        output = python(report, session, "rooms/digest.py", "lobby", timeout=900)
        return json.loads(output.strip().splitlines()[-1])

    report.check("the_python_durable_counts_nothing_in_an_empty_room", digest() == {})

    def request(method, path, name, body=None):
        """The status and JSON body of a request through the edge."""
        client = http.client.HTTPConnection("127.0.0.1", edge, timeout=60)
        headers = {"Host": route["host"], "Authorization": f"Bearer {keys[name]}"}
        try:
            client.request(method, path, body=body, headers=headers)
            response = client.getresponse()
            return response.status, json.loads(response.read() or b"null")
        finally:
            client.close()

    def history():
        status, messages = request("GET", "/lobby/history", "ana")
        assert status == 200, (status, messages)
        return messages

    def join(name):
        try:
            return WebSocket(
                edge,
                f"/lobby?name={name}",
                {"Host": route["host"], "Authorization": f"Bearer {keys[name]}"},
            )
        except (OSError, Closed, Refused) as error:
            report[f"join_{name}"] = str(error)
            return None

    def heard(socket):
        return json.loads(socket.receive())

    ana = session.wait(lambda: join("ana"), timeout=60)
    assert heard(ana) == {"joined": "ana"}
    bob = join("bob")
    joined = [heard(ana), heard(bob)]
    ana.send("hi")
    first = [heard(ana), heard(bob)]
    bob.send("hello")
    second = [heard(ana), heard(bob)]
    report["room"] = {"joined": joined, "first": first, "second": second}
    report.check(
        "two_clients_in_one_room_hear_each_other_through_the_edge_route",
        joined == [{"joined": "bob"}] * 2
        and all(m["name"] == "ana" and m["text"] == "hi" for m in first)
        and all(m["name"] == "bob" and m["text"] == "hello" for m in second),
    )

    def inspect():
        return session.json("durable", "inspect", "rooms/lobby")

    def sleeping():
        state = inspect()
        return None if state["awake"] else state

    asleep = session.wait(sleeping, timeout=60)
    bob.send("still here")
    woken = [heard(ana), heard(bob)]
    report["sleep"] = {"asleep": asleep, "woken": woken}
    report.check(
        "the_room_sleeps_with_both_sockets_open_and_wakes_on_the_next_message",
        asleep["sockets"] == 2
        and asleep.get("alarm_at") is not None
        and all(m["name"] == "bob" and m["text"] == "still here" for m in woken)
        and inspect()["awake"],
    )

    kept = history()
    report.check(
        "the_rooms_history_comes_from_its_sqlite_database",
        [(m["name"], m["text"]) for m in kept]
        == [("ana", "hi"), ("bob", "hello"), ("bob", "still here")],
    )

    # Ana's bucket refilled to 10 since her one message, and refills by one
    # every 6 seconds, which these requests take far less than.
    statuses = [
        request("POST", "/lobby/messages?name=ana", "ana", f"spam {index}")[0]
        for index in range(12)
    ]
    for socket in (ana, bob):
        for _ in range(statuses.count(200)):
            heard(socket)
    refused, answer = request("POST", "/lobby/messages?name=ana", "ana", "more")
    other, _ = request("POST", "/lobby/messages?name=bob", "bob", "my turn")
    report["limit"] = {"statuses": statuses, "refused": answer}
    report.check(
        "one_api_key_hits_its_rate_limit_and_another_still_sends",
        10 <= statuses.count(200) <= 11
        and statuses[-1] == refused == 429
        and answer["error"] == "too many messages"
        and other == 200,
    )
    ana.send("over the limit")
    report.check(
        "a_refused_socket_message_comes_back_only_to_its_sender",
        heard(ana)["name"] == "bob" and heard(ana)["error"] == "too many messages",
    )
    heard(bob)

    expected = dict(collections.Counter(m["name"] for m in history()))
    counted = digest()
    report["digest"] = counted
    report.check(
        "a_python_function_reads_the_room_and_counts_it_in_a_python_durable",
        counted == expected,
    )

    cleared = session.wait(lambda: history() == [], timeout=180)
    report.check("the_rooms_alarm_deletes_the_messages_it_no_longer_keeps", cleared)
    report.check(
        "the_python_durable_keeps_its_counts_after_the_room_deleted_the_messages",
        digest() == expected,
    )

    ana.close()
    bob.close()
    session.command("route", "rm", "chat")
    session.command("key", "rm", "ana")
    session.command("key", "rm", "bob")
    session.command("durable", "rm", "chat-digest/lobby")
    session.wait(
        lambda: (
            session.execute(
                "durable", "class", "rm", "chat-digest", expected=None
            ).returncode
            == 0
        ),
        timeout=120,
    )
    session.command("function", "rm", "chat-summarize")
    session.command("durable", "class", "rm", "rooms")
    session.command("durable", "class", "rm", "limits")
    session.command("script", "rm", "chat", timeout=60)
    session.wait(lambda: session.json("ps") == [], timeout=180)
    report.check("nothing_is_left_running")


def ledgers(report, state, args):
    report.defer(lambda: stop_attempts(state))
    session = create_session(report, state, args)
    session.start()

    @report.defer
    def keep_logs():
        """Keep the replicas' logs and the workload of a failed run."""
        if report.passed or session.daemon is None or session.daemon.poll() is not None:
            return
        inspected = session.execute(
            "--json", "workload", "inspect", "kv", expected=None
        )
        (report.directory / "workload.json").write_text(
            inspected.stdout + inspected.stderr
        )
        for instance in session.json("ps", expected=None) or []:
            logs = session.execute("logs", instance["id"], expected=None)
            path = report.directory / f"{instance['id']}.log"
            path.write_text(logs.stdout + logs.stderr)

    session.command(
        "image",
        "import",
        "--name",
        "ledger-examples",
        FIXTURES / "oci/ledger.oci.tar",
        timeout=600,
    )
    for name in ("kv", "kv-requests"):
        session.command("ledger", "create", name)
    # Snapshots every 20 entries, so the suite sees trims without writing
    # thousands of keys.
    manifest = (EXAMPLES / "ledgers/kv.toml").read_text()
    manifest += '\n[environment]\nKV_SNAPSHOT_EVERY = "20"\n'
    path = report.root / "kv.toml"
    path.write_text(manifest)
    session.command("deploy", path, "-d", timeout=300)

    def running(count=3):
        live = {}
        for entry in session.json("workload", "inspect", "kv")["replicas"]:
            instance = entry.get("instance") or {}
            observed = instance.get("observed", {})
            if observed.get("kind") == "running" and observed.get("application_ready"):
                live[entry["replica"]["ordinal"]] = instance["id"]
        return live if len(live) == count else None

    live = session.wait(running, timeout=600, description="three ready replicas")

    def kv(ordinal, *argv, expected=0):
        return session.execute(
            "exec",
            live[ordinal],
            "--",
            "python",
            "/app/kv.py",
            *argv,
            expected=expected,
            timeout=300,
        ).stdout.strip()

    def holder():
        roles = {ordinal: kv(ordinal, "role") for ordinal in live}
        holders = [ordinal for ordinal, role in roles.items() if role == "holder"]
        # A tuple, since ordinal 0 is false.
        return (holders[0],) if len(holders) == 1 else None

    (first,) = session.wait(
        holder, timeout=120, description="one replica holding the claim"
    )
    expected = {}
    for ordinal in live:
        kv(ordinal, "fill", f"r{ordinal}-", 15)
        expected.update({f"r{ordinal}-{n}": f"r{ordinal}-{n}" for n in range(15)})
    dumps = {ordinal: json.loads(kv(ordinal, "dump")) for ordinal in live}
    report.check(
        "writes through each replica are read back from every replica",
        all(dump == expected for dump in dumps.values()),
    )
    trimmed = session.json("ledger", "inspect", "kv")
    report.check(
        "the holder stores snapshots and trims the ledger",
        trimmed.get("snapshot") is not None and trimmed["reported"]["first"] > 1,
    )

    # The holder's process dies; the sandbox restarts it in a new attempt, so
    # the claim's holder is stopped and a replica claims again.
    epoch = session.json("ledger", "tail", "kv")["epoch"]
    kv(first, "crash", expected=None)
    session.wait(
        lambda: session.json("ledger", "tail", "kv")["epoch"] > epoch,
        timeout=180,
        description="a new claim after the holder crashed",
    )
    live = session.wait(running, timeout=300, description="three ready replicas again")
    (second,) = session.wait(
        holder, timeout=120, description="a holder after the crash"
    )
    other = next(ordinal for ordinal in live if ordinal != second)
    kv(other, "fill", "after-", 10)
    expected.update({f"after-{n}": f"after-{n}" for n in range(10)})
    report.check(
        "another replica claims after the holder crashes and writes go on",
        all(json.loads(kv(ordinal, "dump")) == expected for ordinal in live),
    )

    # The highest ordinal goes on scale-down and comes back with its volume,
    # which the suite emptied first.
    kv(2, "wipe", expected=None)
    session.command("scale", "kv", "--replicas", "2", timeout=300)
    session.wait(lambda: running(2), timeout=300, description="two replicas")
    session.command("scale", "kv", "--replicas", "3", timeout=300)
    live = session.wait(running, timeout=600, description="the third replica again")
    report.check(
        "a replica with an empty volume rebuilds from the snapshot and the entries after it",
        json.loads(kv(2, "dump")) == expected,
    )
    session.command("workload", "rm", "kv", timeout=300)
    session.wait(lambda: session.json("ps") == [], timeout=300)


CHECKS = {
    "chat": chat,
    "batch": batch,
    "platform": platform,
    "rooms": rooms,
    "ledgers": ledgers,
}


if __name__ == "__main__":
    main()
