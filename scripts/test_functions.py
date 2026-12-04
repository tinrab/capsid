#!/usr/bin/env python3
"""Call Python functions in real sandboxes through the SDK in `sdk/python`.

A project script imports the SDK, makes remote calls through a disposable
daemon, and prints what it saw as JSON; this suite checks that output and that
no sandbox outlives its call. `--packages` also builds a pip template, which
needs public egress and so root; run it in the test VM. `--cluster` makes the
daemon a controller with two workers and places calls on them through job
groups; with `--packages` too, a worker builds the template.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from acceptance_http import unused_port
from acceptance_network import stop
from cli_session import CliSession
from smoke import prerequisites
from test_templates import terminal

REPO = Path(__file__).resolve().parent.parent
PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"

TASKS = """
import os
import time

import capsid

# The sandbox imports this module too, where neither variable is set.
app = capsid.App("accept", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))
IMAGE = os.environ.get("TEST_IMAGE", "")


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def add(left, right):
    print(f"adding {left} and {right}", flush=True)
    return left + right


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def fail(message):
    raise ValueError(message)


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def size(data):
    return len(data)


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def where():
    return {"cwd": os.getcwd(), "instance": capsid.identity()["name"]}


@app.function(image=IMAGE, memory_mib=256, writable_mib=256, warm=2)
def warm_add(left, right):
    return {"sum": left + right, "instance": capsid.identity()["instance"]}


@app.function(image=IMAGE, memory_mib=256, writable_mib=256, retries=1)
def crash():
    os._exit(3)


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def read_data():
    with open("data.txt") as data:
        return data.read()


@app.function(image=IMAGE, memory_mib=256, writable_mib=256, timeout=15)
def slow():
    time.sleep(120)


@app.function(image=IMAGE, packages=["six==1.17.0"], memory_mib=256, writable_mib=512)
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


@tasks.app.function(image=tasks.IMAGE, memory_mib=256, writable_mib=256)
def swap(pair):
    return Pair(pair.right, pair.left)


def timed(function, *args):
    started = time.monotonic()
    value = function(*args)
    return value, round(time.monotonic() - started, 3)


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
        seen["add"], seen["add_seconds"] = timed(tasks.add.remote, 2, 3)
        try:
            tasks.fail.remote("broken input")
        except ValueError as error:
            seen["fail"] = [str(error), "".join(getattr(error, "__notes__", []))]
        data = os.urandom(256 * 1024)
        seen["size"] = tasks.size.remote(data)
        seen["where"] = tasks.where.remote()
        swapped = swap.remote(Pair(1, 2))
        seen["swap"] = [type(swapped).__name__, swapped.left, swapped.right]
        call = tasks.add.spawn(4, 5)
        seen["spawn"] = call.get()
        started = time.monotonic()
        seen["map"] = list(tasks.size.map([b"a" * n for n in range(1, 5)], concurrency=4))
        seen["map_seconds"] = round(time.monotonic() - started, 3)
        try:
            tasks.slow.remote()
        except TimeoutError as error:
            seen["timeout"] = str(error)
        seen["warm"] = [timed(tasks.warm_add.remote, n, n) for n in range(4)]
        streams = []
        stream = tasks.app.cli.stream
        tasks.app.cli.stream = lambda *argv, **options: (
            streams.append(argv[0]) or stream(*argv, **options)
        )
        try:
            tasks.crash.remote()
        except capsid.RemoteError as error:
            seen["crash"] = [error.kind, streams.count("run")]
        tasks.app.cli.stream = stream
        seen["data"] = tasks.read_data.remote()
        started = time.monotonic()
        items = [b"a" * n for n in range(1, 101)]
        seen["map100"] = list(tasks.size.map(items, concurrency=8)) == list(range(1, 101))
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


CLUSTER = """
import json
import os
import time

import capsid

app = capsid.App(
    "accept-cluster",
    cluster=True,
    labels={"pool": "functions"},
    cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")),
)
IMAGE = os.environ.get("TEST_IMAGE", "")


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def where(n):
    print(f"where {n} on {capsid.identity()['instance']}", flush=True)
    time.sleep(1)
    return {"n": n, "cwd": os.getcwd(), "instance": capsid.identity()["instance"]}


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def fail(message):
    raise ValueError(message)


@app.function(image=IMAGE, memory_mib=256, writable_mib=256, retries=1)
def flaky(message):
    raise ValueError(message)


@app.function(image=IMAGE, memory_mib=256, writable_mib=256)
def size(data):
    return len(data)


@app.function(image=IMAGE, packages=["six==1.17.0"], memory_mib=256, writable_mib=512)
def packaged():
    import six

    return {"version": six.__version__, "instance": capsid.identity()["instance"]}


if __name__ == "__main__":
    seen = {"workers": [], "attempts": {}}
    if os.environ.get("TEST_PACKAGES"):
        with app.run():
            seen["packaged"] = packaged.remote()
        print(json.dumps(seen))
        raise SystemExit(0)
    del app.functions["packaged"]
    inspect = app.cli.json

    def recorded(*argv, **options):
        value = inspect(*argv, **options)
        if argv[:2] == ("job-group", "inspect"):
            seen["workers"] += [m["worker"] for m in value["members"] if m["worker"]]
            for member in value["members"]:
                seen["attempts"][member["name"]] = member["run"]["attempts"]
        return value

    app.cli.json = recorded
    with app.run():
        seen["where"] = where.remote(0)
        try:
            fail.remote("broken input")
        except ValueError as error:
            seen["fail"] = str(error)
        try:
            flaky.remote("still broken")
        except ValueError as error:
            seen["flaky"] = str(error)
        seen["size"] = size.remote(os.urandom(256 * 1024))
        seen["spawn"] = where.spawn(1).get()["n"]
        seen["map"] = [value["n"] for value in where.map(range(8), concurrency=4)]
        unordered = where.map(range(4), concurrency=4, order=False)
        seen["unordered"] = sorted(value["n"] for value in unordered)
    seen["workers"] = sorted(set(seen["workers"]))
    print(json.dumps(seen))
"""


def start_cluster(session, root, output, assets, workers, ingress=False):
    """Join two workers; with `ingress`, each serves cluster services on its own loopback address."""
    endpoint = f"127.0.0.1:{unused_port()}"
    session.initialize_cluster(endpoint)
    nodes = []
    for index in range(2):
        state = root / f"worker{index}"
        grant = root / f"worker{index}-grant.json"
        session.command("cluster", "token", "--output", grant)
        # `node join` acts on the invoking host and refuses a daemon socket.
        joined = subprocess.run(
            [
                str(session.capsid),
                "--json",
                "node",
                "join",
                "--state-dir",
                str(state),
                "--enrollment-file",
                str(grant),
            ],
            env=session.environment,
            capture_output=True,
            text=True,
            timeout=120,
            check=True,
        )
        nodes.append(json.loads(joined.stdout)["node"])
        with (output / f"worker{index}.log").open("wb") as log:
            workers.append(
                subprocess.Popen(
                    [
                        str(session.capsid),
                        "worker",
                        "--state-dir",
                        str(state),
                        "--guest-assets",
                        str(assets),
                        "--diagnostic-unjailed",
                        "--label",
                        "pool=functions",
                        *(
                            [
                                "--ingress-endpoint",
                                f"127.0.0.{index + 2}:{unused_port()}",
                            ]
                            if ingress
                            else ["--control-only"]
                        ),
                    ],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    env=session.environment,
                )
            )

    def online():
        listed = session.json("cluster", "nodes")
        return sum(
            node["id"] in nodes and node["availability"] == "online" for node in listed
        ) == len(nodes)

    session.wait(online, 60)
    return nodes


def cluster_templates(session, root, output, image, check, report):
    """Run job group members from a template captured on the controller."""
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
    session.command("stop", "source", timeout=120)
    session.json("template", "create", "prepared", "--from", "source", timeout=180)
    session.json("job-group", "create", "templated", "--concurrency", 1)
    names = [f"templated-{index}" for index in range(4)]
    for name in names:
        path = output / f"{name}.toml"
        path.write_text(
            f'name="{name}"\nkind="job"\ntemplate="prepared"\negress="none"\n'
            'argv=["sh","-c","cat /root/state"]\n'
            "[resources]\nvcpus=1\nmemory_mib=256\nwritable_mib=256\n"
            '[placement]\nmode="cluster"\n[placement.labels]\npool="functions"\n'
            '[job]\nretry="never"\nmax_attempts=1\n'
        )
        session.json("job-group", "submit", "templated", path)

    def members():
        inspection = session.json("job-group", "inspect", "templated")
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
    report["templated"] = finished
    outputs = [
        session.command("logs", finished[name]["instance"], timeout=60).strip()
        for name in names
    ]
    check(
        "workers run members from a template captured on the controller",
        outputs == ["prepared"] * len(names),
    )
    fetched = [
        path
        for path in root.glob("worker*/templates/*")
        if (path / "fetched").is_file()
    ]
    check("each worker that ran a member fetched the template once", len(fetched) >= 1)
    restored = [
        json.loads(path.read_text()).get("snapshot", {}).get("kind")
        for path in root.glob("worker*/attempts/*/startup.json")
    ]
    report["worker_snapshots"] = restored
    check("a worker restores the template's boot snapshot", "restored" in restored)
    session.json("job-group", "rm", "templated")
    worker = finished[names[0]]["worker"]
    session.command(
        "run",
        "-d",
        "--name",
        "targeted",
        "--template",
        "prepared",
        "--node",
        worker,
        "--memory-mib",
        256,
        "--writable-mib",
        256,
        "--egress",
        "none",
        "--",
        "sh",
        "-c",
        "cat /root/state",
        timeout=300,
    )
    session.wait(
        lambda: session.inspect("targeted")["observed"]["kind"] == "stopped", 300
    )
    check(
        "a run with a template starts on the node it targets",
        session.command("logs", "targeted", timeout=60).strip() == "prepared"
        and session.inspect("targeted")["worker"] == worker,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--image", default=f"docker.io/library/python:{PYTHON}-slim")
    parser.add_argument("--packages", action="store_true")
    parser.add_argument("--cluster", action="store_true")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="cfn", dir="/var/tmp"))
    session = CliSession(
        args.capsid.resolve(),
        root,
        output,
        args.diagnostic_unjailed,
        args.assets.resolve(),
    )
    checks = []
    report = {"ok": False, "checks": checks, "image": args.image}
    workers = []

    def check(name, condition=True):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def project(packages):
        environment = {
            **os.environ,
            "CAPSID": str(session.capsid),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "TEST_CAPSID_SOCKET": str(session.socket_path),
            "TEST_IMAGE": args.image,
        }
        if packages:
            environment["TEST_PACKAGES"] = "1"
        result = subprocess.run(
            [sys.executable, "main.py"],
            cwd=root / "project",
            env=environment,
            capture_output=True,
            text=True,
            timeout=1200,
            check=False,
        )
        (output / "project.log").write_text(result.stdout + result.stderr)
        assert result.returncode == 0, result.stderr[-4000:]
        return json.loads(result.stdout.strip().splitlines()[-1]), result.stdout

    try:
        session.start()
        session.command("pull", args.image, timeout=900)
        if args.cluster:
            nodes = start_cluster(session, root, output, args.assets.resolve(), workers)
            (root / "project").mkdir()
            (root / "project/main.py").write_text(CLUSTER)
            if args.packages:
                seen, _ = project(True)
                report["seen"] = seen
                check(
                    "a cluster app installs pip packages into a template built on a worker",
                    seen["packaged"]["version"] == "1.17.0",
                )
                templates = session.json("template", "ls")
                check(
                    "the package template is kept on the controller",
                    any(t["name"].startswith("py-") for t in templates),
                )
                report["ok"] = True
                return 0
            seen, printed = project(False)
            report["seen"] = seen
            check("a cluster call returns its value", seen["where"]["n"] == 0)
            check(
                "a cluster call's output streams to the caller",
                f"where 0 on {seen['where']['instance']}" in printed,
            )
            check(
                "a cluster call runs from the code bundle on a worker",
                seen["where"]["cwd"] == "/srv/capsid" and len(seen["workers"]) >= 1,
            )
            check(
                "a remote exception crosses the cluster", seen["fail"] == "broken input"
            )
            flaky = [
                count for name, count in seen["attempts"].items() if "flaky" in name
            ]
            check(
                "a cluster call that raised is rerun once with retries=1",
                seen.get("flaky") == "still broken" and flaky and max(flaky) == 2,
            )
            check(
                "large arguments reach a worker as a bundle",
                seen["size"] == 256 * 1024,
            )
            check("a spawned cluster call is collected", seen["spawn"] == 1)
            check("a cluster map yields in input order", seen["map"] == list(range(8)))
            check(
                "an unordered cluster map yields every result",
                seen["unordered"] == list(range(4)),
            )
            check(
                "the calls ran on both workers",
                sorted(seen["workers"]) == sorted(nodes),
            )
            session.wait(lambda: session.json("job-group", "ls") == [], 120)
            check("no job group outlives app.run()")
            cluster_templates(session, root, output, args.image, check, report)
            report["ok"] = True
            return 0
        (root / "project").mkdir()
        (root / "project/tasks.py").write_text(TASKS)
        (root / "project/main.py").write_text(MAIN)
        (root / "project/data.txt").write_text("one")
        if args.packages:
            seen, _ = project(True)
            report["seen"] = seen
            check(
                "pip packages are installed into a reusable template",
                seen["packaged"] == "1.17.0",
            )
            # The warm pool has a template of its own, so find the packaged
            # function's by the name the SDK derives from its source.
            key = json.dumps([args.image, PYTHON, ["six==1.17.0"]])
            packaged = "py-" + hashlib.sha256(key.encode()).hexdigest()[:16]
            templates = [t["name"] for t in session.json("template", "ls")]
            check("the package template is kept", packaged in templates)
        else:
            seen, stdout = project(False)
            report["seen"] = seen
            check("a remote call returns its value", seen["add"] == 5)
            check("the call's output reaches the caller", "adding 2 and 3" in stdout)
            check(
                "a remote exception is raised with its type and remote traceback",
                seen["fail"][0] == "broken input"
                and "raise ValueError" in seen["fail"][1],
            )
            check("large arguments arrive intact", seen["size"] == 256 * 1024)
            check(
                "the call runs in its own sandbox from the code bundle",
                seen["where"]["cwd"] == "/srv/capsid"
                and seen["where"]["instance"].startswith("accept-where-"),
            )
            check(
                "classes from the caller's script cross both ways",
                seen["swap"] == ["Pair", 2, 1],
            )
            check("a spawned call is collected later", seen["spawn"] == 9)
            check("map returns results in input order", seen["map"] == [1, 2, 3, 4])
            check(
                "a call past its timeout is stopped",
                "longer than 15" in seen["timeout"],
            )
            check("unchanged code keeps its bundle", seen["code"] == seen["code_again"])
            check(
                "a changed file gets a new bundle that the next call reads",
                seen["code_changed"] != seen["code"]
                and (seen["data"], seen["data_changed"]) == ("one", "two"),
            )
            check(
                "a crashed call is retried in a new sandbox, then reported",
                seen["crash"] == ["capsid.NoResult", 2],
            )
            check("map runs 100 calls in input order", seen["map100"])
            warm = seen["warm"]
            check(
                "warm calls return their values from distinct sandboxes",
                [value["sum"] for value, _ in warm] == [0, 2, 4, 6]
                and len({value["instance"] for value, _ in warm}) == 4,
            )
            pools = session.json("pool", "ls")
            check(
                "the warm pool is removed when app.run() ends",
                all(pool["state"] != "active" for pool in pools),
            )
            session.wait(lambda: session.json("ps") == [], 120)
            check("no sandbox outlives its call")
        session.wait(lambda: terminal(root), 60)
        report["ok"] = True
    finally:
        for worker in workers:
            stop(worker)
        session.stop_daemon()
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        if report["ok"]:
            shutil.rmtree(root)
    return 0


if __name__ == "__main__":
    sys.exit(main())
