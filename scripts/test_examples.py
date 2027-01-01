#!/usr/bin/env python3
"""Run the examples as their users would.

`chat` needs a GPU, and the server's image from `just fixtures --large`. `batch` needs none.
`platform` pretends to have two kinds of GPU, which needs a fault-injection build.
`rooms` runs the chat rooms of `examples/rooms`: two WebSockets in one room
through an edge route, a room that sleeps and wakes, its history and the alarm
that clears it, the rate limit of one API key, and the Python durable that
counts a room's messages.
`databases` runs the SQL service of `examples/databases`: writes through each
replica, read back with their index from every replica, snapshots and trims, a
holder that crashes and another replica that takes its claim, and a fork of the
ledger that a second workload serves. `test_faults.py` tests the key-value store.
`quorum` cuts the power of the store without a leader, and of a version that
doesn't sync. `test_check.py` tests both stores under the other faults.
"""

import collections
import http.client
import json
import re
import subprocess
import sys
import tomllib
import uuid

import planted_bugs
from acceptance_arguments import DATABASE_IMAGE, DEFAULT_IMAGE, suite_parser
from acceptance_http import unused_port
from acceptance_suite import Blocked, suite
from acceptance_websocket import Closed, Refused, WebSocket
from cli_session import CliSession
from host_gpus import add_driver_argument, driver_arguments, nvidia_driver, usable_gpus
from host_prerequisites import prerequisites, runsc
from manifest import write_manifest
from node_observer import NodeObserver
from pretended_gpus import A100, H100, listing, pretend
from repository import REPO

EXAMPLES = REPO / "examples"
FIXTURES = REPO / "fixtures"


def create_session(report, state, args, *daemon_args):
    session = CliSession(
        args.capsid,
        state,
        report.directory,
        args.assets,
        daemon_args=("--gpu-headroom", "0", *daemon_args),
    )
    report.defer(NodeObserver(session).close)
    report.defer(session.stop_daemon)
    report.defer(session.remove_everything)
    report.keep_logs(session)

    return session


def example(path, **changes):
    """The manifest of an example, with the fields that `changes` names replaced."""
    return {**tomllib.loads((EXAMPLES / path).read_text()), **changes}


def python(report, session, program, *arguments, **environment):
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
        timeout=900,
        check=False,
    )
    log = report.directory / f"{program.replace('/', '-')}.log"
    log.write_text(result.stdout + result.stderr)
    assert result.returncode == 0, result.stderr[-4000:]
    return result.stdout


def chat(report, state, args):
    edge = unused_port()
    session = create_session(
        report,
        state,
        args,
        *("--edge", f"127.0.0.1:{edge}"),
        *driver_arguments(args),
    )
    if not (FIXTURES / "oci/llama").exists():
        raise Blocked("the image of the server is missing; run `just fixtures --large`")
    if nvidia_driver() is None:
        raise Blocked("this host has no NVIDIA GPU")
    session.start()
    usable_gpus(session, "gvisor")

    session.command("dataset", "create", "smollm2")
    session.command("dataset", "put", "smollm2", FIXTURES / "models/smollm2")
    session.import_image(FIXTURES / "oci/llama", "llama", timeout=1800)
    manifest = example("chat/chat.toml", image="llama")
    session.command("deploy", "-d", write_manifest(report.root, manifest))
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
        return python(
            report,
            session,
            "chat/chat.py",
            question,
            CHAT_KEY=key,
            CHAT_URL=f"http://127.0.0.1:{edge}",
            CHAT_HOST=route["host"],
        )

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
    answer = ask("What is the capital of France? Answer in one sentence.")
    report["answer"] = answer
    assert "Paris" in answer, answer
    report.check("the first question starts the model and is answered")
    assert len(holders()) == 1, holders()
    log = session.command("logs", "service/chat")
    (report.directory / "server.log").write_text(log)
    report["gpu_mib"] = used_mib() - before
    # The weights alone have more than this.
    assert report["gpu_mib"] > 300, log[-2000:]
    report.check("the model is on the GPU")
    answer = ask("What is the capital of Italy? Answer in one sentence.")
    assert "Rome" in answer, answer
    session.wait(lambda: not holders(), timeout=240)
    report.check("the GPU is free again when nobody asks")


def batch(report, state, args):
    session = create_session(report, state, args)
    session.start()
    session.command("dataset", "create", "potion")
    session.command("dataset", "put", "potion", FIXTURES / "models/potion")
    session.import_image(FIXTURES / "oci/batch.oci.tar", "batch")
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
    report.check("every text has a vector")
    assert found["small"][1] < found["large"][1], output
    report.check("a parameter picks the model")
    assert all(right > 900 for _, _, right in found.values()), output
    report.check("texts are next to their topic")


def platform(report, state, args):
    # Nobody has these GPUs.
    pretend(state, listing("pretended", [H100, A100]))
    session = create_session(report, state, args)
    session.start()
    session.initialize_cluster(api_listen=f"127.0.0.1:{unused_port()}")
    kinds = session.wait(
        lambda: sorted({gpu["kind"] for gpu in session.json("node", "gpus")}),
        timeout=60,
    )
    report["kinds"] = kinds
    a100, h100 = kinds
    session.command("pull", DEFAULT_IMAGE, timeout=900)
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
    report.check("every customer works with the GPU they bought")
    assert re.search(rf"south wants a {h100}: .*{h100}", output), output
    report.check("a customer gets no other kind")
    assert re.search(r"south wants more: .*budget", output), output
    report.check("a spent budget refuses the next job")


def rooms(report, state, args):
    edge = unused_port()
    session = create_session(report, state, args, "--edge", f"127.0.0.1:{edge}")
    session.start()

    @report.defer
    def keep_script_logs():
        if not report.passed and session.running:
            logs = session.execute("script", "logs", "chat", expected=None)
            (report.directory / "chat.log").write_text(logs.stdout + logs.stderr)

    # The room keeps messages for two minutes, long enough for the checks
    # before the alarm clears them, and a key sends 10 a minute.
    directory = EXAMPLES / "rooms"
    settings = (directory / "chat/script.toml").read_text()
    assert 'KEEP_SECONDS = "120"' in settings, settings
    assert 'MESSAGES_PER_MINUTE = "10"' in settings, settings
    session.command("pull", DEFAULT_IMAGE, timeout=900)

    session.command("durable", "class", "create", directory / "rooms.toml")
    session.command("durable", "class", "create", directory / "limits.toml")
    deployed = session.json("script", "deploy", directory / "chat", "--timeout", "300s")
    report.check(
        "the script and its two classes deploy, and Capsid runs their host",
        deployed["state"] == "ready",
    )
    route = session.json("route", "put", "chat", "--durable", "rooms")
    keys = {
        name: session.json("key", "create", name, "--route", "chat")["secret"]
        for name in ("ana", "bob")
    }

    def digest():
        """Run the Python example, and return the counts it prints."""
        output = python(report, session, "rooms/digest.py", "lobby")
        return json.loads(output.strip().splitlines()[-1])

    report.check("the Python durable counts nothing in an empty room", digest() == {})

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
        "two clients in one room hear each other through the edge route",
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
        "the room sleeps with both sockets open and wakes on the next message",
        asleep["sockets"] == 2
        and asleep.get("alarm_at") is not None
        and all(m["name"] == "bob" and m["text"] == "still here" for m in woken)
        and inspect()["awake"],
    )

    kept = history()
    report.check(
        "the room's history comes from its SQLite database",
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
        "one API key hits its rate limit and another still sends",
        10 <= statuses.count(200) <= 11
        and statuses[-1] == refused == 429
        and answer["error"] == "too many messages"
        and other == 200,
    )

    expected = dict(collections.Counter(m["name"] for m in history()))
    counted = digest()
    report["digest"] = counted
    report.check(
        "a Python function reads the room and counts it in a Python durable",
        counted == expected,
    )

    cleared = session.wait(lambda: history() == [], timeout=180)
    report.check("the room's alarm deletes the messages it no longer keeps", cleared)
    report.check(
        "the Python durable keeps its counts after the room deleted the messages",
        digest() == expected,
    )

    ana.close()
    bob.close()


# Sends one HTTP request from inside a replica and prints its status and body.
CLIENT = """
import sys, urllib.error, urllib.request
data = sys.argv[3].encode() if len(sys.argv) > 3 else None
request = urllib.request.Request(sys.argv[2], data=data, method=sys.argv[1])
try:
    with urllib.request.urlopen(request, timeout=120) as answer:
        print(answer.status)
        print(answer.read().decode())
except urllib.error.HTTPError as error:
    print(error.code)
    print(error.read().decode())
"""

# The suite sees trims without many writes.
SNAPSHOT_EVERY = "10"

# Every replica loses what it didn't sync, as in a power cut.
POWER_CUT = {
    "quiet_ms": 2000,
    "kind": "lose_writes",
    "target": "all",
    "duration_ms": 4000,
}
POWER_CUTS = 3


def databases(report, state, args):
    session = create_session(report, state, args)
    report.diagnose(
        session,
        {name: ("workload", "inspect", name) for name in ("sql", "sql-copy")},
    )
    session.start()
    session.import_image(DATABASE_IMAGE, "database-examples")
    session.command("ledger", "create", "sql")
    session.command("network", "create", "store", "--service", "sql:8080")

    def deploy(manifest):
        path = write_manifest(report.root, manifest)
        session.command("deploy", path, "-d")

    environment = {"SQL_SNAPSHOT_EVERY": SNAPSHOT_EVERY}
    deploy(example("databases/sql.toml", environment=environment))

    def running(name, count=3):
        live = {}
        for entry in session.json("workload", "inspect", name)["replicas"]:
            instance = entry.get("instance") or {}
            observed = instance.get("observed", {})
            if observed.get("kind") == "running" and observed.get("application_ready"):
                live[entry["replica"]["ordinal"]] = instance["id"]
        return live if len(live) == count else None

    def call(instance, method, path, body=None):
        argv = ["python", "-c", CLIENT, method, f"http://localhost:8080{path}"]
        if body is not None:
            argv.append(json.dumps(body))
        result = session.execute("exec", instance, "--", *argv)
        status, _, text = result.stdout.partition("\n")
        return int(status), text.strip()

    def holder(live):
        roles = {o: call(i, "GET", "/role")[1] for o, i in live.items()}
        holders = [o for o, role in roles.items() if "holder" in role]
        # A tuple, since ordinal 0 is false.
        return (holders[0],) if len(holders) == 1 else None

    sql = session.wait(
        lambda: running("sql"), timeout=600, description="three sql replicas"
    )
    session.wait(lambda: holder(sql), timeout=120, description="a sql holder")

    def ask(instance, path, body):
        """The answer to a request, sent again while the replica has no copy or
        no replica holds the ledger, or nobody knows how it went."""

        def sent():
            answer = call(instance, "POST", path, body)
            return None if answer[0] in (503, 504) else answer

        status, text = session.wait(sent, 60, 1, description=f"an answer to {path}")
        assert status == 200, (status, text)
        return json.loads(text)

    def execute(instance, *statements):
        body = {"statements": statements, "request": str(uuid.uuid4())}
        return ask(instance, "/exec", body)["index"]

    def rows(instance, index):
        query = {"sql": "SELECT k, v FROM t ORDER BY k", "index": index}
        return [tuple(row) for row in ask(instance, "/query", query)["rows"]]

    index = execute(sql[1], ["CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT)", []])
    for ordinal, instance in sql.items():
        for number in range(6):
            key = f"s{ordinal}-{number}"
            index = execute(instance, ["INSERT INTO t VALUES (?, ?)", [key, key]])
    index = execute(sql[2], ["UPDATE t SET v = 'late' WHERE k = 's0-0'", []])
    everywhere = [rows(instance, index) for instance in sql.values()]
    report.check(
        "SQL copies of one file answer the same rows on every replica",
        len(everywhere[0]) == 18
        and all(found == everywhere[0] for found in everywhere),
    )

    def trimmed():
        """Whether entries are gone. A trim keeps those of the last minute, so
        it takes more writes, and the trims after them."""
        change = "UPDATE t SET v = ? WHERE k = 's1-1'"
        execute(sql[1], [change, [str(uuid.uuid4())]])
        return session.json("ledger", "tail", "sql")["first"] > 1

    session.wait(
        trimmed,
        timeout=180,
        interval=2,
        description="a trim after a snapshot",
    )
    report.check("the holder stores snapshots and trims the ledger")

    # The holder's process dies; its claim's holder is stopped, so another
    # replica claims and writes go on.
    (first,) = holder(sql)
    epoch = session.json("ledger", "tail", "sql")["epoch"]
    # The process ends before it answers, so the request fails.
    session.execute(
        "exec",
        sql[first],
        "--",
        *("python", "-c", CLIENT, "POST", "http://localhost:8080/crash"),
        expected=None,
    )
    session.wait(
        lambda: session.json("ledger", "tail", "sql")["epoch"] > epoch,
        timeout=180,
        description="a new claim after the holder crashed",
    )
    sql = session.wait(lambda: running("sql"), timeout=300, description="sql again")
    other = next(ordinal for ordinal in sql if ordinal != first)
    index = execute(sql[other], ["INSERT INTO t VALUES ('after', 'crash')", []])
    report.check(
        "another replica claims after the holder crashes and writes go on",
        len(rows(sql[first], index)) == 19,
    )

    # A fork at an index is a copy that a second workload serves; it holds
    # nothing written after the index.
    fork_at, before_fork = index, rows(sql[0], index)
    session.command("ledger", "fork", "sql", "sql-copy", "--at", str(fork_at))
    execute(sql[0], ["INSERT INTO t VALUES ('later', 'not in the copy')", []])
    session.command("network", "create", "preview", "--service", "sql:8080")
    manifest = example(
        "databases/sql.toml",
        name="sql-copy",
        replicas=1,
        ledgers=[{"name": "sql-copy", "access": "append", "assign": True}],
        environment={"SQL_LEDGER": "sql-copy"},
    )
    manifest["private_network"]["network"] = "preview"
    deploy(manifest)
    copy = session.wait(
        lambda: running("sql-copy", 1), timeout=600, description="the copy"
    )
    report.check(
        "a fork at an index is served by a second workload",
        rows(copy[0], fork_at) == before_fork,
    )


def quorum(report, state, args):
    session = create_session(report, state, args)
    report.diagnose(session, {"quorum": ("workload", "inspect", "quorum")})
    session.start()
    session.import_image(DATABASE_IMAGE, "database-examples")
    session.command("network", "create", "quorum", "--service", "quorum:8080")
    steps = report.root / "power-cuts.jsonl"
    steps.write_text(f"{json.dumps(POWER_CUT)}\n" * POWER_CUTS)

    def without_power(name, **changes):
        """The verdict on one version of the store."""
        manifest = example("databases/quorum.toml", **changes)
        session.command("deploy", write_manifest(report.root, manifest), timeout=600)
        checked = session.execute(
            *("--json", "check", "run", "quorum:8080", "--steps", steps),
            *("--out", report.directory / name),
            expected=None,
            timeout=600,
        )
        assert checked.stdout, checked.stderr
        (report.directory / name / "report.json").write_text(checked.stdout)
        session.command("workload", "rm", "quorum", "--volumes", "--yes")
        return json.loads(checked.stdout)["reports"][-1]["verdict"]

    report.check(
        "the store without a leader keeps its writes when all replicas lose power",
        without_power("quorum") == "pass",
    )
    program = planted_bugs.write_python(
        report.root / "unsynced", "quorum.py", planted_bugs.UNSYNCED
    )
    bundle = session.json("bundle", "import", program.parent)["id"]
    report.check(
        "a version that answers before the sync loses some",
        without_power(
            "unsynced",
            argv=["python", "/unsynced/quorum.py"],
            bundles=[{"bundle": bundle, "target": "/unsynced"}],
        )
        == "violation",
    )


CHECKS = {
    "chat": chat,
    "batch": batch,
    "platform": platform,
    "rooms": rooms,
    "databases": databases,
    "quorum": quorum,
}


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("example", choices=sorted(CHECKS))
    add_driver_argument(parser)
    args = parser.parse_args()
    # These run in Firecracker, and the other examples under gVisor.
    virtual_machines = args.example in ("rooms", "databases", "quorum")
    requires = prerequisites if virtual_machines else runsc
    with suite(args, requires=requires, example=args.example) as report:
        CHECKS[args.example](report, report.state(), args)
        report.succeed()


if __name__ == "__main__":
    main()
