#!/usr/bin/env python3
"""Run the examples as their users would.

`chat` needs a GPU, and the server's image from `just fixtures --large`. `batch` needs none.
`platform` pretends to have two kinds of GPU, which needs a fault-injection build.
`rooms` runs the chat rooms of `examples/rooms`: two WebSockets in one room
through an edge route, a room that sleeps and wakes, its history and the alarm
that clears it, the rate limit of one API key, and the Python durable that
counts a room's messages.
`databases` runs the stores of `examples/databases`: writes through each
replica of both, read back with their index from every replica, snapshots and
trims, a holder that crashes and another replica that takes its claim, a
replica that hands over before it stops and comes back on an empty disk, and a
fork of the SQL ledger that a second workload serves.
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
    requires = prerequisites if args.example in ("rooms", "databases") else runsc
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

UNSET_NETWORK = "00000000-0000-0000-0000-000000000000"


def databases(report, state, args):
    report.defer(lambda: stop_attempts(state))
    session = create_session(report, state, args)
    session.start()

    @report.defer
    def keep_logs():
        """Keep the replicas' logs and the workloads of a failed run."""
        if report.passed or session.daemon is None or session.daemon.poll() is not None:
            return
        for name in ("kv", "sql", "sql-copy"):
            inspected = session.execute(
                "--json", "workload", "inspect", name, expected=None
            )
            path = report.directory / f"{name}.json"
            path.write_text(inspected.stdout + inspected.stderr)
        for instance in session.json("ps", expected=None) or []:
            logs = session.execute("logs", instance["id"], expected=None)
            path = report.directory / f"{instance['id']}.log"
            path.write_text(logs.stdout + logs.stderr)

    session.command(
        "image",
        "import",
        "--name",
        "database-examples",
        FIXTURES / "oci/database.oci.tar",
        timeout=600,
    )
    for name in ("kv", "sql"):
        session.command("ledger", "create", name)
    store = session.json(
        "network",
        "create",
        "store",
        *("--service", "kv:8080", "--ordinals", "kv=3", "--holder", "kv=kv"),
        *("--service", "sql:8080", "--ordinals", "sql=3", "--holder", "sql=sql"),
        timeout=300,
    )

    def deploy(name, manifest):
        path = report.root / f"{name}.toml"
        path.write_text(manifest)
        session.command("deploy", path, "-d", timeout=300)

    # Snapshots every 10 entries, so the suite sees trims without many writes.
    for name in ("kv", "sql"):
        manifest = (EXAMPLES / f"databases/{name}.toml").read_text()
        manifest = manifest.replace(UNSET_NETWORK, store["id"])
        deploy(
            name, manifest + f'\n[environment]\n{name.upper()}_SNAPSHOT_EVERY = "10"\n'
        )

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
            argv.append(body if isinstance(body, str) else json.dumps(body))
        result = session.execute("exec", instance, "--", *argv, timeout=300)
        status, _, text = result.stdout.partition("\n")
        return int(status), text.strip()

    def write(instance, method, path, body):
        """A write, sent again while no replica holds the ledger or the holder
        name hasn't followed the holder yet."""
        deadline = time.monotonic() + 60
        while True:
            status, text = call(instance, method, path, body)
            if status != 503 or time.monotonic() > deadline:
                return status, text
            time.sleep(1)

    def holder(live):
        roles = {o: call(i, "GET", "/role")[1] for o, i in live.items()}
        holders = [o for o, role in roles.items() if "holder" in role]
        # A tuple, since ordinal 0 is false.
        return (holders[0],) if len(holders) == 1 else None

    kv = session.wait(
        lambda: running("kv"), timeout=600, description="three kv replicas"
    )
    sql = session.wait(
        lambda: running("sql"), timeout=600, description="three sql replicas"
    )
    session.wait(lambda: holder(kv), timeout=120, description="a kv holder")
    session.wait(lambda: holder(sql), timeout=120, description="a sql holder")

    # Writes through every replica reach the holder through holder.kv, and a
    # read with the last index sees them all on every replica.
    expected, last = {}, 0
    for ordinal, instance in kv.items():
        for number in range(8):
            key = f"r{ordinal}-{number}"
            status, index = write(instance, "PUT", f"/{key}", key)
            assert status == 200, (status, index)
            expected[key], last = key, max(last, int(index))
    dumps = [json.loads(call(i, "GET", f"/?index={last}")[1]) for i in kv.values()]
    report.check(
        "kv_writes_through_each_replica_are_read_with_their_index_from_every_replica",
        all(dump == expected for dump in dumps),
    )

    def execute(instance, *statements):
        status, text = write(instance, "POST", "/exec", {"statements": statements})
        assert status == 200, (status, text)
        return json.loads(text)["index"]

    def rows(instance, index):
        query = {"sql": "SELECT k, v FROM t ORDER BY k", "index": index}
        status, text = call(instance, "POST", "/query", query)
        assert status == 200, (status, text)
        return [tuple(row) for row in json.loads(text)["rows"]]

    index = execute(sql[1], ["CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT)", []])
    for ordinal, instance in sql.items():
        for number in range(6):
            key = f"s{ordinal}-{number}"
            index = execute(instance, ["INSERT INTO t VALUES (?, ?)", [key, key]])
    index = execute(sql[2], ["UPDATE t SET v = 'late' WHERE k = 's0-0'", []])
    everywhere = [rows(instance, index) for instance in sql.values()]
    report.check(
        "sql_copies_of_one_file_answer_the_same_rows_on_every_replica",
        len(everywhere[0]) == 18
        and all(found == everywhere[0] for found in everywhere),
    )
    # The ledger's worker reports what it keeps every 2 seconds.
    session.wait(
        lambda: session.json("ledger", "inspect", "sql")["reported"]["first"] > 1,
        timeout=60,
        description="a trim after a snapshot",
    )
    report.check("the_holder_stores_snapshots_and_trims_the_ledger")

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
        timeout=300,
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
        "another_replica_claims_after_the_holder_crashes_and_writes_go_on",
        len(rows(sql[first], index)) == 19,
    )

    # The highest ordinal stops after it hands over, and comes back on an
    # empty disk, from the snapshot and the entries after it.
    started = time.monotonic()
    session.command("scale", "sql", "--replicas", "2", timeout=300)
    handed = time.monotonic() - started
    session.command("scale", "sql", "--replicas", "3", timeout=300)
    sql = session.wait(lambda: running("sql"), timeout=600, description="sql again")
    report.check(
        "a_replica_hands_over_before_it_stops_and_one_starts_again_from_the_snapshot",
        handed < 30 and len(rows(sql[2], index)) == 19,
    )

    # A fork at an index is a copy that a second workload serves; it holds
    # nothing written after the index.
    fork_at, before_fork = index, rows(sql[0], index)
    session.command("ledger", "fork", "sql", "sql-copy", "--at", str(fork_at))
    execute(sql[0], ["INSERT INTO t VALUES ('later', 'not in the copy')", []])
    preview = session.json(
        "network",
        "create",
        "preview",
        *("--service", "sql:8080", "--ordinals", "sql=1", "--holder", "sql=sql-copy"),
        timeout=300,
    )
    manifest = (EXAMPLES / "databases/sql.toml").read_text()
    for old, new in (
        ('name = "sql"', 'name = "sql-copy"'),
        ("replicas = 3", "replicas = 1"),
        ('name = "sql", access', 'name = "sql-copy", access'),
        ('ledger = "sql"', 'ledger = "sql-copy"'),
        (UNSET_NETWORK, preview["id"]),
    ):
        manifest = manifest.replace(old, new)
    deploy("sql-copy", manifest + '\n[environment]\nSQL_LEDGER = "sql-copy"\n')
    copy = session.wait(
        lambda: running("sql-copy", 1), timeout=600, description="the copy"
    )
    report.check(
        "a_fork_at_an_index_is_served_by_a_second_workload",
        rows(copy[0], fork_at) == before_fork,
    )
    for name in ("sql-copy", "sql", "kv"):
        session.command("workload", "rm", name, timeout=300)
    session.wait(lambda: session.json("ps") == [], timeout=300)


CHECKS = {
    "chat": chat,
    "batch": batch,
    "platform": platform,
    "rooms": rooms,
    "databases": databases,
}


if __name__ == "__main__":
    main()
