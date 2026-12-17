#!/usr/bin/env python3
"""Run functions in real sandboxes through the SDK in `sdk/python` and the CLI.

A project script deploys an app for as long as it runs, makes calls through a
disposable daemon, and prints what it saw as JSON. Then the suite deploys an app
to stay, calls it by name from other programs, changes its code while a call
runs, and removes it. Last, classes hold state between calls, stream what
they yield, and answer over a route. `--packages` also commits an image with pip
packages installed, which needs public egress and so root; run it in the test VM.
`--models` checks only the classes, and `--runtime` picks their runtime.
A durable class of an app keeps a count per key in its storage, which survives
its sandbox stopping, and a function calls it; `--durables` checks only that.

`--cluster` starts three controllers and two workers instead, and maps over
1,000 inputs while one worker and the leading controller are lost.
"""

import contextlib
import http.client
import json
import os
import socket
import subprocess
import sys
import time
from functools import partial

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_network import stop
from acceptance_process import terminal, wait_until
from acceptance_suite import REPO, suite
from cli_session import FAILURE, CliSession
from cluster_fixture import free_endpoint, join, start_worker, stop_attempts
from committed_image import commit
from terminal_session import interactive

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

HOST_TAINT = "host=controller"
INPUTS = 1000

TASKS = """
import os
import time

import capsid

# The sandbox imports this module too, where neither variable is set.
app = capsid.App("accept", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")
SMALL = {"image": IMAGE, "memory_mib": 256, "writable_mib": 256}


@app.function(**SMALL)
def add(left, right):
    print(f"adding {left} and {right}", flush=True)
    return left + right


@app.function(**SMALL)
def fail(message):
    raise ValueError(message)


@app.function(**SMALL)
def size(data):
    return len(data)


@app.function(**SMALL)
def where():
    return {"cwd": os.getcwd(), "instance": capsid.identity()["name"]}


@app.function(**SMALL, warm=2)
def warm_add(left, right):
    return {"sum": left + right, "instance": capsid.identity()["instance"]}


@app.function(**SMALL, retries=1)
def crash():
    os._exit(3)


@app.function(**SMALL)
def read_data():
    with open("data.txt") as data:
        return data.read()


@app.function(**SMALL, timeout=5)
def slow():
    time.sleep(120)


def mark():
    seen = os.path.exists("/tmp/mark")
    open("/tmp/mark", "w").close()
    return seen


@app.function(**SMALL)
def fresh(_):
    return mark()


@app.function(**SMALL, reuse=True, max_sandboxes=1)
def reused(_):
    return mark()


@app.function(**SMALL, reuse=True, calls_per_sandbox=4, max_sandboxes=1)
def together(number):
    started = time.monotonic()
    time.sleep(3)
    return number, capsid.identity()["instance"], started, time.monotonic()


@app.function(**SMALL)
def total(sizes):
    return add.remote(sum(size.map([b"x" * count for count in sizes])), 100)


@app.function(image=capsid.Image(IMAGE).pip("six==1.17.0"), memory_mib=256, writable_mib=512)
def packaged():
    import six

    return six.__version__
"""

MAIN = """
import json
import os
import sys
import time

import capsid
import tasks


class Pair:
    def __init__(self, left, right):
        self.left, self.right = left, right


@tasks.app.function(**tasks.SMALL)
def swap(pair):
    return Pair(pair.right, pair.left)


def record(call):
    return tasks.app.cli.client().call("GET", f"/calls/{call.id}")


if __name__ == "__main__":
    seen = {}
    if os.environ.get("TEST_PACKAGES"):
        with tasks.app.run():
            seen["packaged"] = tasks.packaged.remote()
        print(json.dumps(seen))
        sys.exit(0)
    del tasks.app.functions["packaged"]
    with tasks.app.run():
        seen["code"] = tasks.app._code
        call = tasks.add.spawn(2, 3)
        seen["add"] = [call.get(), capsid.Call(call.id, cli=tasks.app.cli).get()]
        seen["logs"] = call.logs()
        try:
            tasks.fail.remote("broken input")
        except ValueError as error:
            seen["fail"] = [str(error), "".join(error.__notes__)]
        seen["size"] = tasks.size.remote(os.urandom(512 * 1024))
        seen["where"] = tasks.where.remote()
        swapped = swap.remote(Pair(1, 2))
        seen["swap"] = [type(swapped).__name__, swapped.left, swapped.right]
        seen["total"] = tasks.total.remote([1, 2, 3])
        try:
            tasks.slow.remote()
        except TimeoutError as error:
            seen["timeout"] = str(error)
        cancelled = tasks.slow.spawn()
        cancelled.cancel()
        try:
            cancelled.get(timeout=30)
        except capsid.RemoteError as error:
            seen["cancelled"] = error.kind
        seen["warm"] = [tasks.warm_add.remote(n, n) for n in range(4)]
        crash = tasks.crash.spawn()
        try:
            crash.get()
        except capsid.RemoteError as error:
            seen["crash"] = [error.kind, str(error), record(crash).get("errors")]
        seen["fresh"] = list(tasks.fresh.map(range(8)))
        seen["reused"] = list(tasks.reused.map(range(4)))
        seen["together"] = list(tasks.together.map(range(4)))
        seen["data"] = tasks.read_data.remote()
        started = time.monotonic()
        items = [b"a" * n for n in range(1, 101)]
        seen["map100"] = list(tasks.size.map(items)) == list(range(1, 101))
        seen["map100_seconds"] = round(time.monotonic() - started, 3)
    with tasks.app.run():
        seen["code_again"] = tasks.app._code
    with open("data.txt", "w") as data:
        data.write("two")
    with tasks.app.run():
        seen["code_changed"] = tasks.app._code
        seen["data_changed"] = tasks.read_data.remote()
    print(json.dumps(seen))
"""

KEPT = """
import os
import time

import capsid

app = capsid.App("kept", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def version(seconds=0, suffix=""):
    print("running {version}", flush=True)
    time.sleep(seconds)
    return "{version}" + suffix


if __name__ == "__main__":
    app.deploy()
    print("{{}}")
"""

MODEL = """
import asyncio
import json
import os
import threading
import time

import capsid

app = capsid.App("served", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")
RUNTIME = os.environ.get("TEST_RUNTIME") or "firecracker"
BUILT = capsid.Image(IMAGE or "base").run(
    "echo one > /built", memory_mib=256, writable_mib=256, egress="none"
).run("echo two >> /built", memory_mib=256, writable_mib=256, egress="none")
SMALL = dict(image=BUILT, memory_mib=256, writable_mib=256, runtime=RUNTIME)


@app.cls(**SMALL, calls_per_sandbox=4, max_sandboxes=4, timeout=6, stop_grace=8)
class Model:
    size: str = capsid.parameter(default="7b")

    @capsid.enter
    def load(self):
        time.sleep(2)
        self.loads = 1
        print("loaded", self.size, flush=True)

    @capsid.method
    async def where(self, seconds=0):
        await asyncio.sleep(seconds)
        return [self.size, capsid.identity()["instance"]]

    @capsid.method
    def built(self):
        return open("/built").read().split()

    @capsid.method
    def words(self, count, seconds=0):
        for number in range(count):
            yield f"w{number} "
            time.sleep(seconds)

    @capsid.method
    def blocks(self, count):
        for number in range(count):
            yield bytes([number]) * 300_000

    @capsid.method
    def turn(self, text):
        return text[::-1]

    @capsid.method
    def refuse(self):
        raise ValueError("only for the project")

    @capsid.method
    def stuck(self):
        while True:
            time.sleep(0.05)

    @capsid.exit
    def close(self):
        print("closed", self.size, flush=True)


@app.cls(**SMALL)
class Broken:
    @capsid.enter
    def load(self):
        raise OSError("no weights here")

    @capsid.method
    def run(self):
        return 1


@app.function(**SMALL, timeout=120)
def turned(data):
    return data[::-1]


@app.function(**SMALL, batch=8, batch_wait=1, max_sandboxes=1)
def halves(numbers):
    return [
        [number // 2, len(numbers)] if number % 2 == 0 else ValueError(str(number))
        for number in numbers
    ]


def train(text):
    with open("/out/model", "w") as file:
        file.write(text)
    if text == "bad":
        raise ValueError(text)
    return len(text)


# The sandbox doesn't know the runtime, and needs only the function itself.
trained = capsid.Dataset("trained", cli=app._cli)
if RUNTIME == "gvisor":
    train = app.function(**SMALL, datasets={"/out": trained.new()})(train)


if __name__ == "__main__":
    if RUNTIME == "gvisor":
        trained.create()
    app.deploy()
    seen = {}
    if RUNTIME == "gvisor":
        seen["trained"] = [train.remote("good")]
        try:
            train.remote("bad")
        except ValueError as error:
            seen["trained"].append(str(error))
    model = Model()
    seen["first"] = list(model.where.map([0.5] * 4))
    seen["built"] = model.built.remote()
    seen["large"] = Model(size="70b").where.remote()
    arrived = []
    for word in model.words.stream(4, 0.5):
        arrived.append([word, time.monotonic()])
    seen["words"] = [word for word, _ in arrived]
    seen["spread"] = arrived[-1][1] - arrived[0][1]
    blocks = []
    for block in model.blocks.stream(12):
        time.sleep(0.05)
        blocks.append(len(block) == 300_000 and block[0])
    seen["blocks"] = blocks
    seen["halves"] = [
        str(value) if isinstance(value, Exception) else value
        for value in halves.map(range(16), return_exceptions=True)
    ]
    data = os.urandom(5_000_000)
    seen["turned"] = turned.remote(data) == data[::-1]
    # One call ends at its timeout while another of the same sandbox goes on.
    stuck = model.stuck.spawn()
    beside = model.where.spawn(5)
    try:
        stuck.get()
    except TimeoutError:
        seen["timeout"] = True
    seen["beside"] = beside.get()
    seen["after"] = model.where.remote()
    print(json.dumps(seen))
"""

LOOKUP = """
import json
import os

import capsid

cli = capsid.Cli(socket=os.environ["TEST_CAPSID_SOCKET"])
version = capsid.Function.lookup("kept", "version", cli=cli)
print(json.dumps(version.remote(suffix="!")))
"""

CLUSTER = """
import json
import os
import time

import capsid

app = capsid.App(
    "swarm",
    labels={"pool": "functions"},
    cli=capsid.Cli(credentials=os.environ.get("TEST_CREDENTIALS")),
)
IMAGE = os.environ.get("TEST_IMAGE", "")


@app.function(
    image=IMAGE, memory_mib=256, writable_mib=256, reuse=True, max_sandboxes=12
)
def square(number):
    time.sleep(0.5)
    return number, number * number, capsid.identity()["instance"]


if __name__ == "__main__":
    results = []
    with app.run():
        for result in square.map(range(int(os.environ["TEST_INPUTS"])), order=False):
            results.append(result)
            with open("progress.new", "w") as progress:
                progress.write(str(len(results)))
            os.rename("progress.new", "progress")
    print(json.dumps({"results": results}))
"""


def cluster_commit(session, root, output, image, report):
    """Run job group members from an image committed on the controller."""
    session.command(
        "run",
        "-d",
        "--name",
        "source",
        "--memory-mib",
        256,
        "--writable-mib",
        256,
        "--egress",
        "none",
        image,
        "--pull",
        "never",
        "--",
        "sh",
        "-c",
        "echo prepared > /root/state; sleep 600",
        timeout=180,
    )
    # The source writes its state as it starts; commit once it has.
    committed = commit(session, "source", "prepared", written="/root/state")
    prepared = committed["state"]["image"]["id"].removeprefix("sha256:")
    session.command("stop", "source", timeout=120)
    session.command("rm", "source", timeout=120)
    session.json("job-group", "create", "committed", "--concurrency", 1)
    names = [f"committed-{index}" for index in range(4)]
    for name in names:
        path = output / f"{name}.toml"
        path.write_text(
            f'name="{name}"\nkind="job"\nimage="prepared"\negress="none"\n'
            'argv=["sh","-c","cat /root/state"]\n'
            "[resources]\nvcpus=1\nmemory_mib=256\nwritable_mib=256\n"
            '[placement.labels]\npool="functions"\n'
            '[job]\nretry="never"\nmax_attempts=1\n'
        )
        session.json("job-group", "submit", "committed", path)

    def members():
        inspection = session.json("job-group", "inspect", "committed")
        return {member["name"]: member for member in inspection["members"]}

    session.wait(
        lambda: (
            all(
                member["run"]["state"]["kind"] == "finished"
                for member in members().values()
            )
            and len(members()) == len(names)
        ),
        600,
    )
    finished = members()
    report["committed"] = finished
    outputs = [
        session.command("logs", finished[name]["instance"], timeout=60).strip()
        for name in names
    ]
    report.check(
        "workers run members from an image committed on the controller",
        outputs == ["prepared"] * len(names),
    )
    fetched = list(root.glob(f"worker*/images/{prepared}/prepared.json"))
    report.check(
        "a worker that ran a member fetched the committed image", len(fetched) >= 1
    )
    restored = [
        json.loads(path.read_text()).get("snapshot", {}).get("kind")
        for path in root.glob("worker*/attempts/*/startup.json")
    ]
    report["worker_snapshots"] = restored
    report.check(
        "a worker restores the committed image's boot snapshot", "restored" in restored
    )
    session.json("job-group", "rm", "committed")
    worker = finished[names[0]]["worker"]
    session.command(
        "run",
        "-d",
        "--name",
        "targeted",
        "--node",
        worker,
        "--memory-mib",
        256,
        "--writable-mib",
        256,
        "--egress",
        "none",
        "prepared",
        "--",
        "sh",
        "-c",
        "cat /root/state",
        timeout=300,
    )
    session.wait(
        lambda: session.inspect("targeted")["observed"]["kind"] == "stopped", 300
    )
    report.check(
        "a run of a committed image starts on the node it targets",
        session.command("logs", "targeted", timeout=60).strip() == "prepared"
        and session.inspect("targeted")["worker"] == worker,
    )


KEEPER = """
import json
import os
import sys

import capsid

app = capsid.App("keeper", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")
SMALL = {"image": IMAGE, "memory_mib": 256, "writable_mib": 256}


@app.durable(**SMALL, storage_mib=16, idle=4)
class Counter:
    def __init__(self):
        self.storage.sql("CREATE TABLE IF NOT EXISTS hits (n INTEGER)")

    def hit(self):
        self.storage.sql("INSERT INTO hits VALUES (1)")
        [row] = self.storage.sql("SELECT count(*) AS n FROM hits")
        return {"key": self.key, "count": row["n"], "attempt": capsid.identity()["attempt"]}


@app.function(**SMALL)
def visit(key):
    return Counter.get(key).hit.remote()


if __name__ == "__main__":
    if sys.argv[1:] == ["deploy"]:
        app.deploy()
        seen = {"name": Counter.deployed_name}
        seen["a"] = [Counter.get("a").hit.remote() for _ in range(2)]
        seen["b"] = Counter.get("b").hit.remote()
        seen["visit"] = visit.remote("a")
    else:
        seen = capsid.Durable("keeper-counter", "a", cli=app.cli).hit.remote()
    print(json.dumps(seen))
"""


def check_durables(report, session, args):
    """A durable class of an app: a count per key that outlives its sandbox."""
    (report.root / "project" / "keeper.py").write_text(KEEPER)
    seen = run(report, session, args, "keeper.py", "deploy")
    report["durables"] = seen
    report.check(
        "a durable class keeps a count per key in its storage",
        [hit["count"] for hit in seen["a"]] == [1, 2]
        and seen["b"]["count"] == 1
        and {seen["a"][0]["key"], seen["b"]["key"]} == {"a", "b"},
    )
    report.check(
        "a function calls the durable from its sandbox",
        seen["visit"]["count"] == 3 and seen["visit"]["key"] == "a",
    )
    name = seen["name"]
    session.wait(
        lambda: (
            session.json("durable", "inspect", f"{name}/a")["durable"]["state"]
            == "stopped"
        ),
        timeout=120,
    )
    again = run(report, session, args, "keeper.py")
    report.check(
        "the count survives its sandbox stopping",
        again["count"] == 4 and again["attempt"] != seen["a"][0]["attempt"],
    )
    for key in ("a", "b"):
        session.command("durable", "rm", f"{name}/{key}")
    session.wait(
        lambda: (
            session.execute("durable", "class", "rm", name, expected=None).returncode
            == 0
        ),
        timeout=120,
    )
    session.command("function", "rm", "keeper-visit")
    session.wait(lambda: session.json("function", "ls") == [], 120)


def environment(session, args, **extra):
    return {
        **os.environ,
        "CAPSID": str(session.capsid),
        "PYTHONPATH": str(REPO / "sdk/python"),
        "TEST_CAPSID_SOCKET": str(session.socket_path),
        "TEST_IMAGE": args.image,
        **extra,
    }


def run(report, session, args, script, *argv, **extra):
    """Run a script of the project, and return the JSON in the last line of its output."""
    result = subprocess.run(
        [sys.executable, script, *argv],
        cwd=report.root / "project",
        env=environment(session, args, **extra),
        capture_output=True,
        text=True,
        timeout=1200,
        check=False,
    )
    log = report.directory / f"{script}.log"
    with log.open("a") as output:
        output.write(result.stdout + result.stderr)
    assert result.returncode == 0, result.stderr[-4000:]
    return json.loads(result.stdout.strip().splitlines()[-1])


def check_calls(report, seen):
    """What the calls of a temporary app saw."""
    report.check(
        "a call's result is there for its caller and others", seen["add"] == [5, 5]
    )
    report.check("a call's output is kept", "adding 2 and 3" in seen["logs"])
    report.check(
        "a remote exception is raised with its type and remote traceback",
        seen["fail"][0] == "broken input" and "raise ValueError" in seen["fail"][1],
    )
    report.check("large arguments arrive intact", seen["size"] == 512 * 1024)
    report.check(
        "the call runs in a sandbox of the function, from the code bundle",
        seen["where"]["cwd"] == "/srv/capsid"
        and seen["where"]["instance"].startswith("accept-where-"),
    )
    report.check(
        "classes from the caller's script cross both ways",
        seen["swap"] == ["Pair", 2, 1],
    )
    report.check("a function calls others from its sandbox", seen["total"] == 106)
    report.check(
        "a call past its timeout is stopped", "longer than 5 s" in seen["timeout"]
    )
    report.check("a call is cancelled", seen["cancelled"] == "capsid.Cancelled")
    report.check(
        "a crashed call runs again in a new sandbox, then says why it failed",
        seen["crash"][0] == "capsid.Failed" and seen["crash"][2] == 2,
    )
    warm = seen["warm"]
    report.check(
        "warm calls return their values from distinct sandboxes",
        [value["sum"] for value in warm] == [0, 2, 4, 6]
        and len({value["instance"] for value in warm}) == 4,
    )
    report.check(
        "without reuse, no call sees a file of another", not any(seen["fresh"])
    )
    report.check(
        "with reuse, a sandbox takes the next call",
        seen["reused"] == [False, True, True, True],
    )
    together = seen["together"]
    report.check(
        "a sandbox runs several calls at the same time",
        [entry[0] for entry in together] == [0, 1, 2, 3]
        and len({entry[1] for entry in together}) == 1
        and max(entry[2] for entry in together) < min(entry[3] for entry in together),
    )
    report.check("map runs 100 calls in input order", seen["map100"])
    report.check("unchanged code keeps its bundle", seen["code"] == seen["code_again"])
    report.check(
        "a changed file gets a new bundle that the next call reads",
        seen["code_changed"] != seen["code"]
        and (seen["data"], seen["data_changed"]) == ("one", "two"),
    )


def check_deployed(report, session, args):
    """An app that stays, called by name from the CLI and from another program."""
    project = report.root / "project"

    def deploy(version):
        (project / "kept.py").write_text(KEPT.format(version=version))
        run(report, session, args, "kept.py")

    deploy("v1")
    running = session.json("function", "call", "kept-version", "15", "--detach")["call"]
    session.wait(
        lambda: (
            "running v1"
            in session.execute("function", "logs", running, expected=None).stdout
        ),
        120,
    )
    deploy("v2")
    report.check(
        "a running call keeps the code that it was sent to",
        session.command("function", "result", running, timeout=120).strip() == "v1",
    )
    (project / "lookup.py").write_text(LOOKUP)
    report.check(
        "another program calls a deployed function by name",
        run(report, session, args, "lookup.py") == "v2!",
    )
    called = session.json(
        "function", "call", "kept-version", "--arg", 'suffix="?"', timeout=120
    )
    report.check("the CLI calls it with JSON", called == "v2?")
    refused = session.execute(
        "function",
        "call",
        "kept-version",
        "--arg",
        "wrong=1",
        expected=FAILURE,
        timeout=120,
    )
    report.check("the CLI shows what it raised", "TypeError" in refused.stderr)
    [listed] = session.json("function", "ls")
    report.check(
        "the function is listed with its revision",
        (listed["name"], listed["revision"]) == ("kept-version", 2),
    )

    definition = report.root / "broken.toml"
    definition.write_text(
        f'name = "broken"\nimage = "{args.image}"\nargv = ["/bin/false"]\n'
        'egress = "none"\n[resources]\nvcpus = 1\nmemory_mib = 256\nwritable_mib = 256\n'
    )
    session.command("function", "deploy", definition)
    failed = session.execute(
        "function", "call", "broken", expected=FAILURE, timeout=300
    )
    report["broken"] = failed.stderr
    report.check("calls fail when no sandbox starts", "failed" in failed.stderr)
    for name in ("kept-version", "broken"):
        session.command("function", "rm", name)
    session.wait(lambda: session.json("function", "ls") == [], 120)
    report.check("removed functions are gone")


def holder(session, function, call):
    """The sandbox that runs a call."""
    for entry in session.json("function", "inspect", function)["calls"]:
        if entry["id"] == call and entry["state"]["kind"] == "running":
            return entry["place"]["instance"]
    return None


def check_route(report, session, edge):
    """Call a class over HTTP, as a client without an SDK does."""
    route = ["--function", "served-model", "--host", "model.example", "--path", "/m"]
    session.command("route", "put", "model", *route)
    key = session.json("key", "create", "client")["secret"]
    other = session.json("key", "create", "other")["secret"]

    def send(method, path, body=None, secret=key, **headers):
        client = http.client.HTTPConnection("127.0.0.1", edge, timeout=90)
        sent = {"Host": "model.example", "Authorization": f"Bearer {secret}"}
        sent |= {name.replace("_", "-"): value for name, value in headers.items()}
        data = None if body is None else json.dumps(body)
        client.request(method, path, body=data, headers=sent)
        return client, client.getresponse()

    def ask(*arguments, **options):
        client, response = send(*arguments, **options)
        with contextlib.closing(client):
            return response.status, response.read().decode(), response.headers

    session.wait(lambda: ask("POST", "/m/where", {})[0] == 200, 60)
    status, body, _ = ask("POST", "/m/turn", {"text": "abc"})
    report.check(
        "a route calls a method with the fields of a JSON object",
        (status, json.loads(body)) == (200, "cba"),
    )
    text = "0123456789" * 300_000
    status, body, _ = ask("POST", "/m/turn", {"text": text})
    report.check(
        "values of 3 MB go through a route",
        status == 200 and json.loads(body) == text[::-1],
    )
    status, body, _ = ask("POST", "/m/refuse", {})
    report.check(
        "a function's error stays in its project",
        status == 500 and "only for" not in body,
    )

    status, _, headers = ask(
        "POST", "/m/turn", {"text": "later"}, Prefer="respond-async"
    )
    place = headers["Location"]
    ended = session.wait(
        lambda: (found := ask("GET", place))[0] != 202 and found[:2], 60
    )
    report.check(
        "only the caller reads the result of a call that it sent off",
        (status, ended) == (202, (200, '"retal"'))
        and ask("GET", place, secret=other)[0] == 404,
    )

    client, response = send(
        "POST", "/m/words", {"count": 3, "seconds": 1}, Accept="text/event-stream"
    )
    arrived = []
    with contextlib.closing(client):
        while line := response.readline():
            if line.strip():
                arrived.append((time.monotonic(), line.decode().strip()))
    report["events"] = arrived
    report.check(
        "what a method yields arrives as events while it runs",
        [line for _, line in arrived] == [f'data: "w{n} "' for n in range(3)]
        and arrived[-1][0] - arrived[0][0] > 1,
    )

    client, response = send(
        "POST", "/m/words", {"count": 99, "seconds": 0.5}, Accept="text/event-stream"
    )
    call = response.headers["capsid-call"]
    assert response.readline()
    # Both hold the connection.
    response.close()
    client.close()

    def outcome():
        for entry in session.json("function", "inspect", "served-model")["calls"]:
            if entry["id"] == call:
                return entry["state"]
        return None

    ended = session.wait(
        lambda: (
            (state := outcome()) is None
            or state["kind"] == "finished"
            and state["outcome"]
        ),
        5,
    )
    report["left"] = ended
    report.check(
        "a call ends when its client leaves",
        ended is True or ended["kind"] == "cancelled",
    )

    def counted():
        """The edge tells what it answered every 10 seconds."""
        samples = session.metrics("/v1/project-metrics")
        of = 'project="default",route="model"'
        errors = samples.get(f'capsid_route_requests_total{{{of},status="500"}}')
        return samples if errors else None

    samples = session.wait(counted, 30)
    of = 'project="default",function="served-model"'
    ended_as = {
        result: samples.get(
            f'capsid_function_calls_ended_total{{{of},result="{result}"}}', 0
        )
        for result in ("returned", "raised", "cancelled")
    }
    report["ended"] = ended_as
    report.check(
        "a project's metrics count its calls and the answers of its routes",
        min(ended_as.values()) >= 1
        and samples[f"capsid_function_setup_seconds_count{{{of}}}"] >= 1
        and samples[
            'capsid_route_request_seconds_count{project="default",route="model"}'
        ]
        >= 6
        and not any(name.startswith("capsid_api_requests") for name in samples),
    )
    session.command("route", "rm", "model")
    for name in ("client", "other"):
        session.command("key", "rm", name)


def check_models(report, session, args, edge):
    """Classes that hold state between calls."""
    project = report.root / "project"
    (project / "model.py").write_text(MODEL)
    seen = run(report, session, args, "model.py", TEST_RUNTIME=args.runtime)
    report["models"] = seen
    sandbox = seen["first"][0][1]
    report.check(
        "calls share an object that was set up once",
        seen["first"] == [["7b", sandbox]] * 4,
    )
    report.check("an image has what each step left", seen["built"] == ["one", "two"])
    report.check(
        "other parameters have sandboxes of their own",
        seen["large"][0] == "70b" and seen["large"][1] != sandbox,
    )
    report.check(
        "a stream arrives while its call runs",
        seen["words"] == ["w0 ", "w1 ", "w2 ", "w3 "] and seen["spread"] > 1,
    )
    report.check(
        "a stream larger than its buffer waits for a slow reader",
        seen["blocks"] == list(range(12)),
    )
    report.check("values of 5 MB go both ways", seen["turned"])
    halves = seen["halves"]
    report.check(
        "calls of a batch have results of their own",
        [value if type(value) is str else value[0] for value in halves]
        == [str(n) if n % 2 else n // 2 for n in range(16)]
        and max(value[1] for value in halves[::2]) > 1,
    )
    report.check(
        "a call that times out ends alone",
        seen["timeout"] and seen["beside"][1] == seen["after"][1] == sandbox,
    )

    if args.runtime == "gvisor":
        versions = session.wait(
            lambda: session.json("dataset", "inspect", "trained")["versions"], 60
        )
        report["trained"] = versions
        report.check(
            "a call that returns publishes the version it wrote",
            seen["trained"] == [4, "bad"] and len(versions) == 1,
        )

    check_route(report, session, edge)

    # A stopped sandbox gives back what it can't finish.
    name = "served-model"
    called = session.json(
        "function", "call", name, "3", "--method", "where", "--detach"
    )
    call = called["call"]
    held = session.wait(lambda: holder(session, name, call), 60)
    session.command("stop", held, timeout=60)
    result = session.json("function", "result", call, timeout=120)
    report["stopped"] = {"held": held, "result": result}
    report.check("a sandbox that stops finishes its call first", result == ["7b", held])
    # One that can't be finished in time goes to another sandbox.
    called = session.json("function", "call", name, "--method", "stuck", "--detach")
    call = called["call"]
    held = session.wait(lambda: holder(session, name, call), 60)
    stopped = time.monotonic()
    session.command("stop", held, timeout=60)
    session.wait(lambda: holder(session, name, call) not in (None, held), 60)
    record = session.json("function", "inspect", name)["calls"]
    report["handed_back"] = {
        "seconds": time.monotonic() - stopped,
        "call": next(entry for entry in record if entry["id"] == call),
    }
    report.check("a call that takes too long moves to another sandbox")
    session.command("function", "cancel", call)

    streamed = session.command(
        "function", "call", name, "3", "--method", "words", "--stream", timeout=120
    )
    report.check("the CLI prints a stream", streamed == "w0 w1 w2 ")
    broken = subprocess.Popen(
        [str(session.capsid), "--socket", str(session.socket_path), "function", "call"]
        + [name, "100", "0.1", "--method", "words", "--stream"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=session.environment,
    )
    first = broken.stdout.read(6)
    [latest] = [
        entry
        for entry in session.json("function", "inspect", name)["calls"]
        if entry["state"]["kind"] == "running"
    ]
    session.command("stop", latest["place"]["instance"], expected=None, timeout=60)
    _, stderr = broken.communicate(timeout=120)
    report["broken_stream"] = [first.decode(), stderr.decode()]
    report.check(
        "a stream that was read doesn't start over",
        broken.returncode in FAILURE and b"broke off" in stderr,
    )

    status, shown = interactive(
        session, "function", "shell", name, "--", "/bin/sh", "-c", "cat /built; ls"
    )
    report["shell"] = shown
    report.check(
        "a shell has the function's image and code",
        status == 0 and "two" in shown and "model.py" in shown,
    )

    scaled = session.json("function", "scale", name, "--warm", 1, "--max", 2)
    report.check(
        "a function scales without a new revision",
        (scaled["revision"], scaled["warm"], scaled["max_sandboxes"]) == (1, 1, 2),
    )
    before = session.json("function", "inspect", name)["revision"]["spec"]["timeout_ms"]
    (project / "model.py").write_text(MODEL.replace("timeout=6", "timeout=7"))
    run(report, session, args, "model.py", TEST_RUNTIME=args.runtime)
    session.json("function", "rollback", name)
    after = session.json("function", "inspect", name)["revision"]["spec"]["timeout_ms"]
    report.check("an earlier revision is deployed again", before == after == 6000)

    failed = session.execute(
        "function",
        "call",
        "served-broken",
        "--method",
        "run",
        expected=FAILURE,
        timeout=300,
    )
    report["broken_setup"] = failed.stderr
    report.check(
        "calls of a class that can't be set up fail with its traceback",
        "no weights here" in failed.stderr and "in load" in failed.stderr,
    )
    blocked = session.json("function", "inspect", "served-broken")["function"]
    report.check(
        "inspect shows the traceback", "no weights here" in blocked.get("blocked", "")
    )
    for function in session.json("function", "ls"):
        session.command("function", "rm", function["name"])
    session.wait(lambda: session.json("function", "ls") == [], 120)


def single(args, report):
    root = report.root
    edge = unused_port()
    session = CliSession(
        args.capsid.resolve(),
        root,
        report.directory,
        args.diagnostic_unjailed,
        args.assets.resolve(),
        daemon_args=("--edge", f"127.0.0.1:{edge}"),
    )
    # After the daemon, which would start them again.
    report.defer(lambda: stop_attempts(root))
    report.defer(session.stop_daemon)
    session.start()
    session.command("pull", args.image, timeout=900)
    if args.runtime != "firecracker":
        session.command("pull", "--runtime", args.runtime, args.image, timeout=900)
    project = root / "project"
    project.mkdir()
    (project / "tasks.py").write_text(TASKS)
    (project / "main.py").write_text(MAIN)
    (project / "data.txt").write_text("one")
    if args.models:
        check_models(report, session, args, edge)
    elif args.durables:
        check_durables(report, session, args)
    elif args.packages:
        seen = run(report, session, args, "main.py", TEST_PACKAGES="1")
        report["seen"] = seen
        report.check(
            "pip packages are installed into a reusable committed image",
            seen["packaged"] == "1.17.0",
        )
        images = [entry["name"] for entry in session.json("image", "ls")]
        packaged = any(name.startswith("build-") for name in images)
        report.check("the package image is kept", packaged)
    else:
        seen = run(report, session, args, "main.py")
        report["seen"] = seen
        check_calls(report, seen)
        session.wait(lambda: session.json("function", "ls") == [], 120)
        report.check("the functions go when app.run() ends")
        check_deployed(report, session, args)
        check_models(report, session, args, edge)
        check_durables(report, session, args)
    session.wait(lambda: session.json("ps") == [], 120)
    session.wait(lambda: terminal(root), 60)
    report.check("no sandbox outlives its function")


def start_controllers(args, report):
    """Three controllers whose own workers take no functions, and credentials for all of them."""
    root = report.root
    controllers = []

    # The leader first: the last of them can't commit what it has begun.
    @report.defer
    def stop_controllers():
        for controller in controllers:
            controller.stop_daemon()

    for index in range(3):
        state, logs = root / f"c{index}", report.directory / f"c{index}"
        state.mkdir(mode=0o700)
        logs.mkdir(mode=0o700)
        controller = CliSession(
            args.capsid.resolve(),
            state,
            logs,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--taint", HOST_TAINT),
        )
        controller.address, controller.api = free_endpoint(), free_endpoint()
        controllers.append(controller)
    first = controllers[0]
    first.start()
    first.command(
        "cluster", "init", "--endpoint", first.address, "--api-listen", first.api
    )
    for controller in controllers[1:]:
        enrollment = root / f"{controller.root.name}.json"
        first.command(
            "cluster", "token", "--role", "controller", "--output", enrollment
        )
        subprocess.run(
            [
                controller.capsid,
                "node",
                "join-controller",
                "--state-dir",
                controller.root,
                "--enrollment-file",
                enrollment,
                "--address",
                controller.address,
                "--api-listen",
                controller.api,
            ],
            capture_output=True,
            check=True,
            timeout=30,
            env=controller.environment,
        )
        controller.start()
    first.wait(lambda: len(first.json("cluster", "controllers")["voters"]) == 3, 120)

    def listening(controller):
        host, port = controller.api.rsplit(":", 1)
        with socket.socket() as connection:
            return connection.connect_ex((host, int(port))) == 0

    servers = []
    for controller in controllers:
        controller.wait(partial(listening, controller), 30)
        node = controller.json("whoami")["controller"]
        servers += ["--server", f"{node}={controller.api}"]
    credentials = root / "credentials.json"
    first.command(
        "token",
        "create",
        "functions",
        "--role",
        "cluster-admin",
        "--on",
        "cluster",
        "--credentials",
        credentials,
        *servers,
    )
    return controllers, credentials


def cluster(args, report):
    root = report.root
    controllers, credentials = start_controllers(args, report)
    first = controllers[0]
    workers = []

    @report.defer
    def stop_workers():
        for _, _, worker in workers:
            stop(worker)

    def start(index, node=None):
        return start_worker(
            first,
            root / f"worker{index}",
            report.directory / f"worker{index}-{len(workers)}.log",
            node=node,
            labels=["pool=functions"],
            ingress=False,
            arguments=["--guest-assets", args.assets.resolve(), "--control-only"],
            expect_online=False,
        )

    for index in range(2):
        state, grant = root / f"worker{index}", root / f"worker{index}-grant.json"
        first.command("cluster", "token", "--output", grant)
        node = join(first, state, grant, timeout=120)
        workers.append((index, node, start(index, node)))
    anywhere = first.with_credentials(credentials)

    def online():
        nodes = anywhere.json("cluster", "nodes")
        return {node["id"] for node in nodes if node["availability"] == "online"}

    nodes = {node for _, node, _ in workers}
    first.wait(lambda: nodes <= online(), 60)
    anywhere.command("pull", args.image, timeout=900)

    project = root / "project"
    project.mkdir()
    (project / "main.py").write_text(CLUSTER)
    with (report.directory / "map.log").open("w") as errors:
        mapping = subprocess.Popen(
            [sys.executable, "main.py"],
            cwd=project,
            env=environment(
                first, args, TEST_CREDENTIALS=str(credentials), TEST_INPUTS=str(INPUTS)
            ),
            stdout=subprocess.PIPE,
            stderr=errors,
            text=True,
        )

    @report.defer
    def stop_mapping():
        if mapping.poll() is None:
            mapping.kill()
            mapping.wait()

    placed = {}

    def results():
        assert mapping.poll() in (None, 0), (report.directory / "map.log").read_text()
        for instance in anywhere.json("ps"):
            placed[instance["id"]] = instance.get("worker")
        progress = project / "progress"
        return int(progress.read_text()) if progress.exists() else 0

    def leader():
        for controller in controllers:
            if controller.daemon.poll() is None and (
                controller.json("cluster", "controllers")["role"] == "leader"
            ):
                return controller
        return None

    ignored = (AssertionError, OSError, http.client.HTTPException)
    wait_until(lambda: results() >= 150, 300)
    index, lost, worker = workers[0]
    worker.kill()
    worker.wait()
    at_loss = results()
    wait_until(lambda: results() >= at_loss + 150, 300)
    at_change = results()
    old = wait_until(leader, 30, ignored=ignored)
    old.crash_daemon()
    new = wait_until(leader, 60, ignored=ignored)
    report["leaders"] = [old.root.name, new.root.name]
    old.start()
    printed, _ = mapping.communicate(timeout=900)
    assert mapping.returncode == 0, (report.directory / "map.log").read_text()[-4000:]
    seen = json.loads(printed.strip().splitlines()[-1])
    report["progress"] = {"at_loss": at_loss, "at_change": at_change}
    report.check(
        "the worker and the leader are lost in the middle",
        150 <= at_loss < at_change < INPUTS,
    )
    report.check(
        "every input has one result",
        sorted(number for number, _, _ in seen["results"]) == list(range(INPUTS))
        and all(square == number**2 for number, square, _ in seen["results"]),
    )
    used = {placed.get(instance) for _, _, instance in seen["results"]} - {None}
    report["used"] = sorted(used)
    report.check("the calls ran on both workers", used == nodes)

    workers[0] = index, lost, start(index, lost)
    wait_until(lambda: nodes <= online(), 120, ignored=ignored)
    current = wait_until(leader, 60, ignored=ignored)
    wait_until(lambda: anywhere.json("ps") == [], 300, ignored=ignored)
    wait_until(lambda: anywhere.json("function", "ls") == [], 60, ignored=ignored)
    for index, _, _ in workers:
        state = root / f"worker{index}"
        wait_until(lambda state=state: terminal(state), 120)
    report.check("nothing is left, also on the worker that came back")
    # The archive that a commit adds to is on the controller that pulled it.
    current.command("pull", args.image, timeout=900)
    cluster_commit(current, root, report.directory, args.image, report)


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--packages", action="store_true")
    parser.add_argument("--models", action="store_true", help="check only classes")
    parser.add_argument(
        "--durables", action="store_true", help="check only durable classes"
    )
    parser.add_argument("--runtime", default="firecracker")
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()
    with suite(args, "cfn", image=args.image) as report:
        if args.cluster:
            cluster(args, report)
        else:
            single(args, report)
        report.succeed()


if __name__ == "__main__":
    main()
