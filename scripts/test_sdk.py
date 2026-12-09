#!/usr/bin/env python3
"""Check the Python SDK against a fake `capsid` binary that runs calls as local processes.

The fake keeps its state in `FAKE_CAPSID_STATE`, copies pushed bundles there,
maps bundle targets to those copies, and serves `/v1/result` on a Unix socket,
so the real runner and the real host code run end to end without a daemon.
"""

import hashlib
import http.server
import json
import os
import shutil
import socketserver
import stat
import subprocess
import sys
import tempfile
import textwrap
import threading
import tomllib
import unittest
import uuid
from pathlib import Path

from acceptance_suite import REPO

SDK = REPO / "sdk/python"
sys.path.insert(0, str(SDK))

import capsid  # noqa: E402
from capsid import function, options  # noqa: E402

TASKS = """
import os
import time

import capsid

app = capsid.App("tests")


class Point:
    def __init__(self, x, y):
        self.x, self.y = x, y


@app.function()
def add(left, right):
    print(f"adding {left} and {right}")
    return left + right


@app.function()
def fail(message):
    raise ValueError(message)


@app.function()
def size(data):
    return len(data)


@app.function(retries=2)
def flaky(counter, failures):
    count = int(open(counter).read()) + 1 if os.path.exists(counter) else 1
    open(counter, "w").write(str(count))
    if count <= failures:
        raise RuntimeError(f"failure {count}")
    return count


@app.function(timeout=0.5)
def slow():
    time.sleep(3)


@app.function()
def point(x, y):
    return Point(x, y)


@app.function()
def unsent():
    os._exit(3)
"""

WARM = """
import capsid

app = capsid.App("warm")


@app.function(warm=2, env={"MODE": "warm"})
def add(left, right):
    return left + right
"""

PACKAGES = """
import capsid

app = capsid.App("packages", packages=["pkg-b==2"])


@app.function(packages=["pkg-a==1"])
def version():
    return "installed"
"""

SCRIPT = """
import capsid

app = capsid.App("script")


class Pair:
    def __init__(self, left, right):
        self.left, self.right = left, right


@app.function()
def swap(pair):
    return Pair(pair.right, pair.left)


if __name__ == "__main__":
    with app.run():
        swapped = swap.remote(Pair(1, 2))
        assert type(swapped) is Pair, type(swapped)
        print(swapped.left, swapped.right)
"""


def fake(argv):
    state = Path(os.environ["FAKE_CAPSID_STATE"])
    assert argv[0] == "--json", argv
    argv = argv[1:]
    with (state / "calls.jsonl").open("a") as calls:
        calls.write(json.dumps(argv) + "\n")
    command, rest = argv[0], argv[1:]
    if command == "bundle" and rest[0] == "push":
        return push(state, Path(rest[1]))
    if command == "image" and rest[0] == "ls":
        print(json.dumps(images(state)))
        return 0
    if command == "commit":
        names = images(state) + [{"name": rest[1]}]
        (state / "images.json").write_text(json.dumps(names))
        return 0
    if command == "run":
        return run(state, rest)
    if command == "exec":
        return exec_(state, rest)
    if command == "pool":
        return pool(state, rest)
    if command == "logs":
        sys.stdout.write((state / "runs" / rest[-1] / "output").read_text())
        return 0
    if command == "result":
        path = state / "runs" / rest[0] / "result"
        if not path.exists():
            print("capsid: attempt has posted no result", file=sys.stderr)
            return 1
        sys.stdout.buffer.write(path.read_bytes())
        return 0
    if command == "inspect":
        print(json.dumps({"name": rest[0], "observed": {"kind": "running"}}))
        return 0
    if command in ("rm", "stop", "pull"):
        return 0
    print(f"capsid: fake has no {command}", file=sys.stderr)
    return 2


def images(state):
    path = state / "images.json"
    return json.loads(path.read_text()) if path.exists() else []


def push(state, source):
    digest = hashlib.sha256()
    for path in sorted(source.rglob("*")):
        relative = path.relative_to(source).as_posix()
        mode = stat.S_IMODE(path.stat().st_mode)
        content = path.read_bytes() if path.is_file() else b""
        digest.update(f"{relative}\0{mode:o}\0{len(content)}\0".encode() + content)
    identity = digest.hexdigest()
    target = state / "bundles" / identity
    if not target.exists():
        shutil.copytree(source, target)
    print(json.dumps({"id": f"sha256:{identity}", "size_bytes": 0}))
    return 0


def parse(options):
    values = {"--bundle": [], "--env": [], "--secret-env": []}
    named, index = {}, 0
    while index < len(options):
        option = options[index]
        if not option.startswith("--"):
            index += 1
            continue
        if option in values:
            values[option].append(options[index + 1])
        else:
            named[option] = options[index + 1]
        index += 2
    return values, named


def run(state, argv):
    split = argv.index("--")
    values, named = parse(argv[:split])
    command = argv[split + 1 :]
    directory = state / "runs" / named["--name"]
    directory.mkdir(parents=True)
    # A detached package builder, which the SDK execs in and commits.
    if "--workdir" not in named:
        (directory / "output").write_text("prepared\n")
        (directory / "status").write_text("0")
        return 0
    return execute(state, directory, values, named["--workdir"], command)


def execute(state, directory, values, workdir, command):
    targets = {}
    for value in values["--bundle"]:
        identity, _, target = value.partition(":/")
        targets["/" + target] = state / "bundles" / identity.removeprefix("sha256:")

    def local(value):
        for target in sorted(targets, key=len, reverse=True):
            value = value.replace(target, str(targets[target]))
        return value

    environment = {"PATH": os.environ["PATH"], "CAPSID_SOCKET": str(directory / "s")}
    for value in values["--env"]:
        key, _, setting = value.partition("=")
        environment[key] = local(setting)
    server = Results(str(directory / "s"), Handler)
    server.result = directory / "result"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    process = subprocess.run(
        [sys.executable, *command[1:]],
        cwd=local(workdir),
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    server.shutdown()
    output = process.stdout + process.stderr
    (directory / "output").write_text(output)
    (directory / "status").write_text(str(process.returncode))
    sys.stdout.write(output)
    return process.returncode


def pool(state, argv):
    action, rest = argv[0], argv[1:]
    if action == "create":
        definition = tomllib.loads(Path(rest[0]).read_text())
        (state / "pools").mkdir(exist_ok=True)
        (state / "pools" / definition["name"]).write_text(json.dumps(definition))
        return 0
    if action == "claim":
        _, named = parse(rest)
        if os.environ.get("FAKE_POOL_BUSY"):
            print(
                "capsid: claim remains pending; inspect its request ID", file=sys.stderr
            )
            return 1
        instance = str(uuid.uuid4())
        (state / "members").mkdir(exist_ok=True)
        (state / "members" / instance).write_text(rest[0])
        selection = {"instance": instance, "attempt": str(uuid.uuid4())}
        claim = {
            "id": named["--request-id"],
            "state": {"kind": "active", "selection": selection},
        }
        print(json.dumps(claim))
        return 0
    return 0


def exec_(state, argv):
    split = argv.index("--")
    values, named = parse(argv[:split])
    command = argv[split + 1 :]
    instance = argv[0]
    # A package install in a sandbox that the SDK then commits.
    if "--workdir" not in named:
        print(json.dumps({"kind": "exit", "outcome": {"kind": "code", "value": 0}}))
        return 0
    assert (state / "members" / instance).exists(), instance
    directory = state / "runs" / instance
    directory.mkdir(parents=True)
    return execute(state, directory, values, named["--workdir"], command)


class Results(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


class Handler(http.server.BaseHTTPRequestHandler):
    def address_string(self):
        return "guest"

    def log_message(self, *_):
        pass

    def do_POST(self):
        assert self.path == "/v1/result", self.path
        body = self.rfile.read(int(self.headers["content-length"]))
        self.server.result.write_bytes(body)
        reply = json.dumps({"size_bytes": len(body)}).encode()
        self.send_response(200)
        self.send_header("content-length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)


class Sdk(unittest.TestCase):
    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix="capsid-sdk-"))
        self.state = self.directory / "state"
        self.state.mkdir()
        binary = self.directory / "capsid"
        binary.write_text(
            f'#!/bin/sh\nexec "{sys.executable}" "{Path(__file__).resolve()}" '
            'fake-capsid "$@"\n'
        )
        binary.chmod(0o755)
        self.project = self.directory / "project"
        self.project.mkdir()
        self.environment = {**os.environ, "CAPSID": str(binary)}
        self.environment["FAKE_CAPSID_STATE"] = str(self.state)
        self.saved = dict(os.environ)
        os.environ.update(self.environment)
        sys.path.insert(0, str(self.project))

    def tearDown(self):
        sys.path.remove(str(self.project))
        for module in ("tasks", "packages"):
            sys.modules.pop(module, None)
        os.environ.clear()
        os.environ.update(self.saved)
        shutil.rmtree(self.directory)

    def module(self, name, source):
        (self.project / f"{name}.py").write_text(textwrap.dedent(source))
        return __import__(name)

    def calls(self):
        lines = (self.state / "calls.jsonl").read_text().splitlines()
        return [json.loads(line) for line in lines]

    def test_a_remote_call_returns_the_value_and_removes_its_sandbox(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            self.assertEqual(tasks.add.remote(2, 3), 5)
        self.assertEqual(tasks.add(2, 3), 5)
        commands = [call[0] for call in self.calls()]
        self.assertEqual(commands, ["bundle", "run", "result", "rm"])
        run = self.calls()[1]
        self.assertIn("docker.io/library/python:", " ".join(run))
        self.assertIn("CAPSID_FUNCTION=tasks:add", run)

    def test_a_remote_exception_is_raised_with_its_remote_traceback(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run(), self.assertRaises(ValueError) as raised:
            tasks.fail.remote("broken input")
        self.assertEqual(str(raised.exception), "broken input")
        notes = "".join(getattr(raised.exception, "__notes__", []))
        self.assertIn("raise ValueError(message)", notes)

    def test_large_arguments_travel_in_a_second_bundle(self):
        tasks = self.module("tasks", TASKS)
        data = os.urandom(64 * 1024)
        with tasks.app.run():
            self.assertEqual(tasks.size.remote(data), len(data))
            self.assertEqual(tasks.size.remote(b"small"), 5)
        runs = [call for call in self.calls() if call[0] == "run"]
        self.assertEqual(runs[0].count("--bundle"), 2)
        self.assertEqual(runs[1].count("--bundle"), 1)

    def test_retries_rerun_a_failed_call_in_a_new_sandbox(self):
        tasks = self.module("tasks", TASKS)
        counter = self.directory / "counter"
        with tasks.app.run():
            self.assertEqual(tasks.flaky.remote(str(counter), 2), 3)
            counter.unlink()
            with self.assertRaises(RuntimeError):
                tasks.flaky.remote(str(counter), 3)
        names = [call[2] for call in self.calls() if call[0] == "run"]
        self.assertEqual(len(set(names)), 6)

    def test_a_call_past_its_timeout_is_stopped(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run(), self.assertRaises(TimeoutError):
            tasks.slow.remote()
        self.assertIn("stop", [call[0] for call in self.calls()])

    def test_a_call_that_posts_nothing_reports_its_exit(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run(), self.assertRaises(capsid.RemoteError) as raised:
            tasks.unsent.remote()
        self.assertEqual(raised.exception.kind, "capsid.NoResult")

    def test_a_different_python_minor_version_is_refused_without_retries(self):
        tasks = self.module("tasks", TASKS)
        saved = function.PYTHON
        function.PYTHON = "3.0"
        try:
            with tasks.app.run(), self.assertRaises(capsid.RemoteError) as raised:
                tasks.flaky.remote(str(self.directory / "counter"), 0)
        finally:
            function.PYTHON = saved
        self.assertEqual(raised.exception.kind, "capsid.VersionMismatch")
        self.assertIn("same minor version", str(raised.exception))
        self.assertEqual([call[0] for call in self.calls()].count("run"), 1)

    def test_spawn_map_and_classes_from_the_module(self):
        tasks = self.module("tasks", TASKS)
        with tasks.app.run():
            call = tasks.add.spawn(4, 5)
            self.assertEqual(call.get(), 9)
            self.assertEqual(call.get(), 9)
            sizes = tasks.size.map([b"a", b"bb", b"ccc"], concurrency=2)
            self.assertEqual(list(sizes), [1, 2, 3])
            unordered = tasks.size.map([b"a", b"bb", b"ccc"], order=False)
            self.assertEqual(sorted(unordered), [1, 2, 3])
            point = tasks.point.remote(1, 2)
            self.assertEqual((type(point), point.x, point.y), (tasks.Point, 1, 2))

    def test_warm_calls_run_in_claimed_pool_members(self):
        tasks = self.module("tasks", WARM)
        with tasks.app.run():
            self.assertEqual(tasks.add.remote(1, 2), 3)
            self.assertEqual(tasks.add.spawn(3, 4).get(), 7)
        calls = self.calls()
        commands = [call[0] for call in calls]
        self.assertEqual(commands.count("exec"), 2)
        self.assertNotIn(
            "CAPSID_FUNCTION=tasks:add",
            [part for c in calls if c[0] == "run" for part in c],
        )
        released = [call for call in calls if call[:2] == ["pool", "release"]]
        self.assertEqual(len(released), 2)
        self.assertIn(["pool", "create"], [call[:2] for call in calls])
        self.assertIn(["pool", "rm"], [call[:2] for call in calls])
        # Without packages a pool runs the function's image, which the app
        # pulls since pools never do; nothing is committed.
        self.assertIn(["pull", options.DEFAULT_IMAGE], calls)
        self.assertNotIn("commit", commands)
        [pool] = (self.state / "pools").iterdir()
        self.assertEqual(json.loads(pool.read_text())["image"], options.DEFAULT_IMAGE)

    def test_a_busy_pool_falls_back_to_a_cold_run(self):
        os.environ["FAKE_POOL_BUSY"] = "1"
        tasks = self.module("tasks", WARM)
        with tasks.app.run():
            self.assertEqual(tasks.add.remote(1, 2), 3)
        calls = self.calls()
        self.assertIn(["pool", "cancel"], [call[:2] for call in calls])
        cold = [
            call
            for call in calls
            if call[0] == "run" and "CAPSID_FUNCTION=tasks:add" in call
        ]
        self.assertEqual(len(cold), 1)
        self.assertIn(options.DEFAULT_IMAGE, cold[0])

    def test_calls_outside_app_run_are_refused(self):
        tasks = self.module("tasks", TASKS)
        with self.assertRaises(RuntimeError):
            tasks.add.remote(1, 2)

    def test_cluster_apps_refuse_what_stays_on_one_host(self):
        with self.assertRaises(ValueError):
            capsid.App("labels", labels={"pool": "a"})
        app = capsid.App("cluster", cluster=True, packages=["six==1.17.0"])
        app.function(egress="none")(len)
        app = capsid.App("cluster", cluster=True)
        with self.assertRaises(ValueError):
            app.function(warm=1)(len)

    def test_a_cluster_member_is_a_job_that_starts_from_its_package_image(self):
        import tomllib

        definitions = []

        class Recorder:
            def json(self, *argv, timeout=None):
                if argv[:2] == ("job-group", "submit"):
                    definitions.append(tomllib.loads(Path(argv[3]).read_text()))
                return {}

        app = capsid.App(
            "cluster",
            cluster=True,
            labels={"pool": "batch"},
            packages=["six==1.17.0"],
            cli=Recorder(),
        )
        declared = app.function(retries=2, timeout=30)(len)
        app._images[declared.options.source] = "py-0123456789abcdef"
        group = function._Group(declared, 4)
        code = "sha256:" + "a" * 64
        group.submit([f"{code}:/srv/capsid"], {"CAPSID_FUNCTION": "tasks:size"})
        [definition] = definitions
        self.assertEqual(definition["kind"], "job")
        self.assertEqual(definition["image"], "py-0123456789abcdef")
        self.assertEqual(definition["argv"], options.RUNNER)
        self.assertEqual(
            definition["bundles"], [{"bundle": code, "target": "/srv/capsid"}]
        )
        self.assertEqual(definition["environment"]["CAPSID_FUNCTION"], "tasks:size")
        self.assertEqual(
            definition["placement"], {"mode": "cluster", "labels": {"pool": "batch"}}
        )
        self.assertEqual(
            (definition["job"]["max_attempts"], definition["job"]["timeout_ms"]),
            (3, 30000),
        )

    def test_unchanged_code_keeps_its_bundle_and_skips_unwanted_files(self):
        tasks = self.module("tasks", TASKS)
        (self.project / ".venv").mkdir()
        (self.project / ".venv/lib.py").write_text("x = 1\n")
        (self.project / "data.bin").write_bytes(b"0" * (bundle_limit() + 1))
        with self.assertWarns(UserWarning), tasks.app.run():
            first = tasks.app._code
        with self.assertWarns(UserWarning), tasks.app.run():
            self.assertEqual(tasks.app._code, first)
        stored = self.state / "bundles" / first.removeprefix("sha256:")
        self.assertTrue((stored / "tasks.py").exists())
        self.assertTrue((stored / ".capsid-sdk/capsid/runner.py").exists())
        self.assertFalse((stored / ".venv").exists())
        self.assertFalse((stored / "data.bin").exists())

    def test_packages_commit_one_image_per_base_image_and_package_list(self):
        packages = self.module("packages", PACKAGES)
        with packages.app.run():
            self.assertEqual(packages.version.remote(), "installed")
        with packages.app.run():
            self.assertEqual(packages.version.remote(), "installed")
        calls = self.calls()
        commits = [call for call in calls if call[0] == "commit"]
        self.assertEqual(len(commits), 1)
        builder = commits[0][1]
        install = next(call for call in calls if "pip" in call)
        self.assertEqual(install[:2], ["exec", builder])
        self.assertEqual(install[-2:], ["pkg-a==1", "pkg-b==2"])
        self.assertIn(["stop", builder], calls)
        self.assertIn(["rm", builder], calls)
        # The builder runs detached; each call is a cold run of the committed image.
        runs = [call for call in calls if call[0] == "run" and "-d" not in call]
        self.assertEqual(len(runs), 2)
        self.assertTrue(all(call[3] == commits[0][2] for call in runs))

    def test_deploying_an_app_builds_its_package_image(self):
        packages = self.module("packages", PACKAGES)
        self.assertEqual(packages.app.deploy(), {})
        self.assertEqual(
            len([call for call in self.calls() if call[0] == "commit"]), 1
        )

    def test_a_script_exchanges_its_own_classes_with_remote_calls(self):
        script = self.project / "script.py"
        script.write_text(SCRIPT)
        environment = {**self.environment, "PYTHONPATH": str(SDK)}
        result = subprocess.run(
            [sys.executable, str(script)],
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip().splitlines()[-1], "2 1")


def bundle_limit():
    return capsid.bundle.MAX_FILE_BYTES


if __name__ == "__main__":
    if sys.argv[1:2] == ["fake-capsid"]:
        sys.exit(fake(sys.argv[2:]))
    unittest.main()
