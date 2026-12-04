#!/usr/bin/env python3
"""Drive long-lived sandboxes from the Python SDK in real Firecracker guests.

The suite imports `capsid.Sandbox` from `sdk/python` and runs it against a
disposable daemon: commands that share files and a working directory, separate
output streams and exit statuses, standard input, timeouts, background
processes, file copies, more commands than the guest retains, reattaching by
name, a lifetime that stops a forgotten sandbox, and forks of a running one.
With `--cluster`, sandboxes also fork onto the other worker, move there and
back, and move off a draining worker.
"""

import argparse
import contextlib
import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from acceptance_network import stop
from cli_session import CliSession
from smoke import prerequisites
from test_functions import start_cluster
from test_templates import terminal

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "sdk/python"))

import capsid  # noqa: E402

SERVER_PROBE = (
    "import urllib.request;"
    "print(urllib.request.urlopen('http://127.0.0.1:8000/served.txt', timeout=2).read().decode())"
)


def ticking(sandbox):
    first = sandbox.read("/root/tick")
    time.sleep(1)
    return sandbox.read("/root/tick") != first


def machine(sandbox):
    return sandbox.exec("sh", "-c", "cat /etc/machine-id 2>/dev/null").text.strip()


def cluster(
    cli, nodes, image, check, report, *, workers, wait_online, root, output, environment
):
    """Run a sandbox on a worker: commands, files, background processes, forks, and its lifetime."""
    box = capsid.Sandbox.create(
        image,
        memory_mib=256,
        writable_mib=256,
        workdir="/root",
        node=nodes[0],
        cli=cli,
    )
    check(
        "a sandbox starts on the worker it names", box.inspect()["worker"] == nodes[0]
    )
    box.exec("sh", "-c", "echo remote > note.txt", check=True)
    mixed = box.exec("sh", "-c", "cat note.txt; echo err >&2; exit 4")
    check(
        "commands on a worker share files and keep their streams apart",
        mixed.stdout == b"remote\n"
        and mixed.stderr == b"err\n"
        and mixed.returncode == 4,
    )
    check(
        "standard input reaches a command on a worker",
        box.exec("cat", input="piped\n").text == "piped\n",
    )
    box.write("served.txt", "served\n")
    server = box.spawn("python3", "-m", "http.server", "8000")
    answer = None
    for _ in range(50):
        probe = box.exec("python3", "-c", SERVER_PROBE)
        if probe.returncode == 0:
            answer = probe.text.strip()
            break
        time.sleep(0.2)
    check("a background server on a worker answers a later command", answer == "served")
    server.kill()
    check(
        "files copy in and out of a sandbox on a worker",
        box.read("served.txt") == b"served\n",
    )

    box.write("before.txt", "written before the fork\n")
    ticker = box.spawn(
        "sh", "-c", "while :; do date +%s%N > /root/tick; sleep 0.2; done"
    )
    started = time.monotonic()
    forks = box.fork(2, spread=False)
    report["cluster_fork_seconds"] = round(time.monotonic() - started, 3)
    check(
        "forks of a sandbox kept beside it start on the same worker",
        all(fork.inspect()["worker"] == nodes[0] for fork in forks),
    )
    check(
        "a process started before the fork runs in every fork on the worker",
        all(ticking(fork) for fork in [box, *forks]),
    )
    check(
        "a file written before the fork is in every fork on the worker",
        all(fork.read("before.txt") == b"written before the fork\n" for fork in forks),
    )

    started = time.monotonic()
    [away] = box.fork(1, node=nodes[1])
    report["cluster_away_fork_seconds"] = round(time.monotonic() - started, 3)
    check(
        "a fork starts on the other worker from a checkpoint exported to the controller",
        away.inspect()["worker"] == nodes[1]
        and ticking(away)
        and away.read("before.txt") == b"written before the fork\n",
    )
    machines = {machine(fork) for fork in [*forks, away]}
    check(
        "each fork has its own machine identity on either worker",
        len(machines) == 3 and "" not in machines,
    )
    for fork in [*forks, away]:
        fork.remove()

    started = time.monotonic()
    box.move()
    report["cluster_move_seconds"] = round(time.monotonic() - started, 3)
    check(
        "a moved sandbox runs on the other worker under its name, with its files and a running process",
        box.inspect()["worker"] == nodes[1]
        and ticking(box)
        and box.read("before.txt") == b"written before the fork\n",
    )
    box.move(node=nodes[0])
    check(
        "a sandbox moves back to the worker a move names",
        box.inspect()["worker"] == nodes[0] and ticking(box),
    )
    moves = cli.json("moves")
    check(
        "both moves finished and removed their checkpoints",
        len(moves) == 2
        and all(move["state"]["kind"] == "moved" for move in moves)
        and cli.json("checkpoint", "ls") == [],
    )
    # The command's session lives in the guest, which the moves carried along.
    with contextlib.suppress(capsid.SandboxError, capsid.ExecError, capsid.CliError):
        ticker.kill()

    checkpoint = box.checkpoint()
    started = time.monotonic()
    spread = checkpoint.fork(4)
    report["cluster_spread_fork_seconds"] = round(time.monotonic() - started, 3)
    placed = [fork.inspect()["worker"] for fork in spread]
    report["cluster_spread_workers"] = placed
    check(
        "forks of a sandbox on a worker spread over both workers by default",
        set(placed) == set(nodes),
    )
    for fork in spread:
        fork.remove()

    checkpoint.export()
    record = cli.json("checkpoint", "inspect", checkpoint.id)
    check(
        "an exported checkpoint is held by the controllers",
        record.get("export") == "ready",
    )
    box.stop()
    source = workers[0]
    stop(source)
    try:
        [orphan] = checkpoint.fork(1, node=nodes[1])
        check(
            "an exported checkpoint forks while its source worker is stopped",
            orphan.inspect()["worker"] == nodes[1]
            and orphan.read("before.txt") == b"written before the fork\n",
        )
        orphan.remove()
    finally:
        with (output / "worker0-restarted.log").open("wb") as log:
            workers[0] = subprocess.Popen(
                source.args, stdout=log, stderr=subprocess.STDOUT, env=environment
            )
    wait_online(nodes[0])
    checkpoint.remove()
    box.remove()
    copy = root / "checkpoints" / checkpoint.id
    deadline = time.monotonic() + 30
    while copy.exists() and time.monotonic() < deadline:
        time.sleep(0.5)
    check(
        "removing the checkpoint removes the copy on the controller", not copy.exists()
    )

    drained = capsid.Sandbox.create(
        image,
        memory_mib=256,
        writable_mib=256,
        workdir="/root",
        node=nodes[1],
        cli=cli,
    )
    drained.write("kept.txt", "kept\n")
    started = time.monotonic()
    cli.output("cluster", "drain", nodes[1], "--timeout-seconds", 600, timeout=660)
    report["cluster_drain_seconds"] = round(time.monotonic() - started, 3)
    check(
        "a drain moves a sandbox to the other worker",
        drained.inspect()["worker"] == nodes[0]
        and drained.read("kept.txt") == b"kept\n",
    )
    cli.output("cluster", "resume", nodes[1])
    drained.remove()

    short = capsid.Sandbox.create(
        image,
        memory_mib=256,
        writable_mib=256,
        node=nodes[1],
        lifetime=5,
        cli=cli,
    )
    started = time.monotonic()
    while short.inspect()["observed"]["kind"] == "running":
        assert time.monotonic() - started < 60, "lifetime did not stop the sandbox"
        time.sleep(0.5)
    report["cluster_lifetime_seconds"] = round(time.monotonic() - started, 3)
    check(
        "a lifetime stops a sandbox on a worker",
        short.inspect()["observed"]["kind"] == "stopped",
    )
    short.remove()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capsid", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--image", default="docker.io/library/python:3.13-slim")
    parser.add_argument("--diagnostic-unjailed", action="store_true")
    parser.add_argument(
        "--cluster",
        action="store_true",
        help="make the daemon a controller with two workers and run and fork sandboxes on them",
    )
    args = parser.parse_args()
    if reason := prerequisites(args.diagnostic_unjailed):
        print("BLOCKED: " + reason, file=sys.stderr)
        return 77
    output = args.report_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    root = Path(tempfile.mkdtemp(prefix="csb", dir="/var/tmp"))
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

    try:
        session.start()
        session.command("pull", args.image, timeout=900)
        cli = capsid.Cli(binary=str(session.capsid), socket=str(session.socket_path))
        if args.cluster:
            nodes = start_cluster(session, root, output, args.assets.resolve(), workers)

            def wait_online(node):
                session.wait(
                    lambda: any(
                        entry["id"] == node and entry["availability"] == "online"
                        for entry in session.json("cluster", "nodes")
                    ),
                    120,
                )

            cluster(
                cli,
                nodes,
                args.image,
                check,
                report,
                workers=workers,
                wait_online=wait_online,
                root=root,
                output=output,
                environment=session.environment,
            )
            session.wait(lambda: session.json("ps") == [], 120)
            session.wait(lambda: terminal(root), 60)
            check("no sandbox outlives the suite")
            report["ok"] = True
            return 0

        def create(**options):
            return capsid.Sandbox.create(
                args.image,
                memory_mib=256,
                writable_mib=256,
                workdir="/root",
                cli=cli,
                **options,
            )

        started = time.monotonic()
        box = create(name="main")
        report["create_seconds"] = round(time.monotonic() - started, 3)
        check("a sandbox starts and waits for commands")

        box.exec("sh", "-c", "echo first > note.txt", check=True)
        second = box.exec("sh", "-c", "pwd; cat note.txt", check=True)
        check(
            "commands share the working directory and its files",
            second.text.split() == ["/root", "first"],
        )

        mixed = box.exec("sh", "-c", "echo out; echo err >&2; exit 3")
        check(
            "stdout, stderr, and the exit status stay apart",
            mixed.stdout == b"out\n"
            and mixed.stderr == b"err\n"
            and mixed.returncode == 3,
        )
        try:
            box.exec("false", check=True)
            raise AssertionError("check=True did not raise")
        except capsid.ExecError as error:
            check(
                "check=True raises on a failure status", error.process.returncode == 1
            )

        echoed = box.exec("cat", input="from the caller\n")
        check("standard input reaches the command", echoed.text == "from the caller\n")

        large = box.exec(
            "python3", "-c", "import sys; sys.stdout.write('x' * 1_000_000)"
        )
        report["large"] = {"bytes": len(large.stdout), "gaps": large.gaps}
        check(
            "a megabyte of output arrives whole",
            len(large.stdout) == 1_000_000 and large.gaps == 0,
        )

        environment = box.exec(
            "sh",
            "-c",
            'echo "$GREETING"; pwd',
            env={"GREETING": "hello"},
            workdir="/tmp",
        )
        check(
            "a command takes its own environment and directory",
            environment.text.split() == ["hello", "/tmp"],
        )

        started = time.monotonic()
        try:
            box.exec("sleep", "60", timeout=2)
            raise AssertionError("timeout did not raise")
        except TimeoutError:
            elapsed = time.monotonic() - started
        report["timeout_seconds"] = round(elapsed, 3)
        check("a timeout ends a command", elapsed < 20)

        box.write("served.txt", "served\n")
        server = box.spawn("python3", "-m", "http.server", "8000")
        answer = None
        for _ in range(50):
            probe = box.exec("python3", "-c", SERVER_PROBE)
            if probe.returncode == 0:
                answer = probe.text.strip()
                break
            time.sleep(0.2)
        check("a background server answers a later command", answer == "served")
        server.kill()
        check("a background process can be stopped", server.returncode is not None)

        later = box.spawn("sh", "-c", "sleep 1; echo done")
        check(
            "a spawned command's output is collected when it is waited for",
            later.wait(timeout=30) == 0 and later.text == "done\n",
        )

        box.exec("mkdir", "-p", "/root/data", check=True)
        box.write("/root/data/blob.bin", bytes(range(256)) * 64)
        check(
            "files written into a sandbox read back the same",
            box.read("/root/data/blob.bin") == bytes(range(256)) * 64,
        )
        with tempfile.TemporaryDirectory() as folder:
            local = Path(folder)
            (local / "tree/inner").mkdir(parents=True)
            (local / "tree/inner/a.txt").write_text("a")
            (local / "tree/b.txt").write_text("b")
            box.upload(str(local / "tree"), "/root/tree")
            listing = box.exec("sh", "-c", "cat tree/inner/a.txt tree/b.txt").text
            box.download("/root/tree", str(local / "back"))
            check(
                "directories copy in and out",
                listing == "ab"
                and (local / "back/inner/a.txt").read_text() == "a"
                and (local / "back/b.txt").read_text() == "b",
            )

        started = time.monotonic()
        for index in range(300):
            box.exec("true", check=True)
        report["many_commands_seconds"] = round(time.monotonic() - started, 3)
        check("a sandbox runs more commands than the guest retains")

        again = capsid.Sandbox.attach("main", workdir="/root", cli=cli)
        check(
            "a sandbox reopens by name",
            again.exec("cat", "note.txt").text == "first\n",
        )

        box.write("before.txt", "written before the fork\n")
        ticker = box.spawn(
            "sh", "-c", "while :; do date +%s%N > /root/tick; sleep 0.2; done"
        )

        started = time.monotonic()
        forks = box.fork(2)
        report["fork_seconds"] = round(time.monotonic() - started, 3)
        check(
            "a process started before the fork runs in every fork",
            all(ticking(fork) for fork in forks),
        )
        check(
            "a file written before the fork is in every fork",
            all(
                fork.read("before.txt") == b"written before the fork\n"
                for fork in forks
            ),
        )
        for fork in forks:
            fork.write("after.txt", fork.name)
        box.write("after.txt", "source")
        check(
            "files written after the fork stay in their own sandbox",
            [fork.read("after.txt").decode() for fork in forks]
            == [fork.name for fork in forks]
            and box.read("after.txt") == b"source",
        )
        # The image ships no machine ID; a fork writes its own.
        machines = {machine(sandbox) for sandbox in forks} | {machine(box) or "source"}
        randoms = {
            sandbox.exec("python3", "-c", "import os; print(os.urandom(8).hex())").text
            for sandbox in [box, *forks]
        }
        report["fork_machines"] = sorted(machines)
        check(
            "each fork has its own machine identity and entropy",
            len(machines) == 3 and "" not in machines and len(randoms) == 3,
        )
        check(
            "the source keeps running after the fork",
            ticking(box) and box.exec("cat", "note.txt").text == "first\n",
        )
        names = {fork.inspect()["spec"]["name"] for fork in forks}
        check("each fork is its own instance", names == {fork.name for fork in forks})
        ticker.kill()
        box.remove()
        check(
            "forks keep working after the source is removed",
            all(fork.exec("cat", "before.txt").returncode == 0 for fork in forks),
        )
        for fork in forks:
            fork.remove()

        short = create(name="short", lifetime=5)
        started = time.monotonic()
        while short.inspect()["observed"]["kind"] == "running":
            assert time.monotonic() - started < 60, "lifetime did not stop the sandbox"
            time.sleep(0.5)
        report["lifetime_seconds"] = round(time.monotonic() - started, 3)
        check(
            "a lifetime stops a forgotten sandbox",
            short.inspect()["observed"]["kind"] == "stopped",
        )
        short.remove()

        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        check("no sandbox outlives the suite")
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
