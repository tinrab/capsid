#!/usr/bin/env python3
"""Drive long-lived sandboxes from the Python SDK in real Firecracker guests.

The suite imports `capsid.Sandbox` from `sdk/python` and runs it against a
disposable daemon: commands that share files and a working directory, separate
output streams and exit statuses, standard input, timeouts, background
processes, file copies, more commands than the guest retains, reattaching by
name, a lifetime that stops a forgotten sandbox, forks of a running one, and
connections that lose nothing while it is captured three times.
With `--cluster`, sandboxes also fork onto the other worker, move there and
back, and move off a draining worker.
"""

import contextlib
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import scratch
from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_network import stop
from acceptance_process import terminal, wait_until
from acceptance_suite import REPO, suite
from cli_session import CliSession, vm_directory
from cluster_fixture import start_cluster
from host_prerequisites import jailed

sys.path.insert(0, str(REPO / "sdk/python"))

import capsid  # noqa: E402

MARKER_WRITE = (
    "import os;open('/root/marker', 'w').write(os.urandom(16).hex());os.sync()"
)

MARKER_HOLD = (
    "import time;"
    "held = [open('/root/marker').read() * 64 for _ in range(16)];"
    "time.sleep(1e9)"
)

SERVER_PROBE = (
    "import urllib.request;"
    "print(urllib.request.urlopen('http://127.0.0.1:8000/served.txt', timeout=2).read().decode())"
)


def restore_inode(root: Path, sandbox: capsid.Sandbox) -> int:
    """The inode of the memory file a sandbox's VM maps."""
    return (
        (vm_directory(root, sandbox.inspect()["attempt"]) / "restore-memory")
        .stat()
        .st_ino
    )


def userfaultfd() -> bool:
    """Whether the host's VMMs can create a userfaultfd, as `capsid doctor` checks."""
    device = Path("/dev/userfaultfd")
    if jailed():
        return device.is_char_device()
    sysctl = Path("/proc/sys/vm/unprivileged_userfaultfd")
    return (
        (device.is_char_device() and os.access(device, os.R_OK | os.W_OK))
        or (sysctl.exists() and sysctl.read_text().strip() == "1")
        or os.geteuid() == 0
    )


SERVE = """import pathlib, socket
server = socket.create_server(("", 7000))
while True:
    connection, _ = server.accept()
    connection.sendall(pathlib.Path("/work/state").read_bytes())
    connection.close()
"""

# Counts in memory only, and writes each number to the volume.
COUNT = (
    "import itertools, time\n"
    "for number in itertools.count(1):\n"
    "    open('/work/count', 'w').write(str(number))\n"
    "    time.sleep(0.05)\n"
)

CALL = (
    "import socket; connection = socket.create_connection(('db', 7000), timeout=10); "
    "print(connection.recv(100).decode(), end='')"
)


ECHO_PORT = 7100

ECHO = f"""import shutil, socketserver
class Echo(socketserver.StreamRequestHandler):
    def handle(self):
        shutil.copyfileobj(self.rfile, self.wfile, 4096)
class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
Server(("", {ECHO_PORT}), Echo).serve_forever()
"""

# Reads a ledger with one request, for as long as the host answers it.
FOLLOW = """import urllib.request
url = "http://127.0.0.1:7377/v1/ledgers/notes/entries?follow=true"
with urllib.request.urlopen(url) as entries, open("/root/followed", "ab", 0) as out:
    while piece := entries.read1():
        out.write(piece)
    out.write(b"ended")
"""


class Echoed:
    """Sends numbered lines to an echo and reads them back, until it is stopped."""

    def __init__(self, reader, writer, close):
        self.writer, self.close = writer, close
        self.sent, self.received = hashlib.sha256(), hashlib.sha256()
        self.lines = self.arrived = 0
        self.stopping = threading.Event()
        self.threads = [
            threading.Thread(target=self.send, daemon=True),
            threading.Thread(target=self.receive, args=(reader,), daemon=True),
        ]
        for thread in self.threads:
            thread.start()

    def send(self):
        while not self.stopping.is_set():
            # Now a full connection, and now one with nothing to say.
            for _ in range(500):
                line = f"{self.lines:080}\n".encode()
                self.writer.write(line)
                self.sent.update(line)
                self.lines += 1
            self.writer.flush()
            time.sleep(0.05 if self.lines % 10_000 else 2)
        self.close()

    def receive(self, reader):
        while chunk := reader.read1(1 << 16):
            self.received.update(chunk)
            self.arrived += len(chunk)

    def whole(self):
        self.stopping.set()
        for thread in self.threads:
            thread.join(60)
        return self.lines > 0 and self.sent.digest() == self.received.digest()

    def record(self):
        """Tells a reader that is behind from a stream that lost something."""
        return {
            "lines": self.lines,
            "missing_bytes": self.lines * 81 - self.arrived,
            "reader_done": not self.threads[1].is_alive(),
        }


def echoed_by_port(port):
    connection = socket.create_connection(("127.0.0.1", port), timeout=60)
    return Echoed(
        connection.makefile("rb"),
        connection.makefile("wb"),
        lambda: connection.shutdown(socket.SHUT_WR),
    )


def connections_live_through_captures(session, cli, image, report):
    """Capture a sandbox three times while it is used in every way a host can."""
    session.json("ledger", "create", "notes", "--max-size", "16MiB")
    session.wait(
        lambda: session.json("ledger", "inspect", "notes").get("sequencer"),
        60,
        description="a sequencer for the ledger",
    )
    published, forwarded = unused_port(), unused_port()
    session.command(
        "run", "-d", "--name", "talker", "--memory-mib", "256", "--egress", "none",
        "-p", f"127.0.0.1:{published}:{ECHO_PORT}", "--ledger", "notes", image, "--",
        "python3", "-c", ECHO,
        timeout=300,
    )  # fmt: skip
    box = capsid.Sandbox.attach("talker", workdir="/root", cli=cli)
    boot = "/proc/sys/kernel/random/boot_id"
    before = (box.inspect()["attempt"], box.exec("cat", boot, check=True).text)
    box.fs.write("/root/follow.py", FOLLOW)
    box.exec("sh", "-c", "setsid python3 /root/follow.py </dev/null >/dev/null 2>&1 &")
    capsid_command = [str(session.capsid), "--socket", str(session.socket_path)]
    forward = subprocess.Popen(
        [*capsid_command, "forward", "talker", f"{forwarded}:{ECHO_PORT}"],
        stdout=subprocess.DEVNULL,
        env=session.environment,
    )
    shell = subprocess.Popen(
        [*capsid_command, "exec", "-i", "talker", "--", "cat"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=session.environment,
    )
    try:
        uses = {
            "published port": wait_until(
                lambda: echoed_by_port(published), 60, ignored=(OSError,)
            ),
            "forward": wait_until(
                lambda: echoed_by_port(forwarded), 60, ignored=(OSError,)
            ),
            "exec": Echoed(shell.stdout, shell.stdin, shell.stdin.close),
        }
        new = []
        for number in range(3):
            time.sleep(2)
            lines = {name: use.lines for name, use in uses.items()}
            saved = box.checkpoint()
            # Opened right after the guest stood still, or while it did.
            new.append(echoed_by_port(published))
            session.command("ledger", "append", "notes", f"note {number}")
            wait_until(
                lambda lines=lines: all(
                    uses[name].lines > count + 2000 for name, count in lines.items()
                ),
                60,
                0.2,
                description=f"every connection going on after capture {number}",
            )
            saved.remove()
        whole = {name: use.whole() for name, use in uses.items()}
        report["connections"] = {name: use.record() for name, use in uses.items()}
        report.check(
            "a port, a forward, and an exec lose no byte over three captures",
            all(whole.values()) and shell.wait(60) == 0,
        )
        report.check(
            "a connection opened after a capture works", all(use.whole() for use in new)
        )
    finally:
        for process in (forward, shell):
            process.terminate()
            process.wait(timeout=30)
    followed = wait_until(
        lambda: b"note 2" in (read := box.fs.read("/root/followed")) and read,
        30,
        0.5,
        description="what a program follows",
    )
    report.check(
        "a request a program has open at the guest API goes on as well",
        b"ended" not in followed,
    )
    after = (box.inspect()["attempt"], box.exec("cat", boot, check=True).text)
    report.check("the sandbox is the one it was", before == after)
    box.remove()
    session.command("ledger", "rm", "--yes", "notes")


def call_db(sandbox):
    result = sandbox.exec("python3", "-c", CALL)
    return result.text if result.returncode == 0 else None


def ticking(sandbox):
    first = sandbox.fs.read("/root/tick")
    time.sleep(1)
    return sandbox.fs.read("/root/tick") != first


def machine(sandbox):
    return sandbox.exec("sh", "-c", "cat /etc/machine-id 2>/dev/null").text.strip()


def remember_marker(sandbox):
    """Write a random marker to the sandbox's disk and keep copies in its memory."""
    sandbox.exec("python3", "-c", MARKER_WRITE, check=True)
    holder = sandbox.spawn("python3", "-c", MARKER_HOLD)
    return sandbox.fs.read("/root/marker").decode(), holder


def holds(directory, marker):
    """Whether a file under `directory` has `marker` in it."""
    needle = marker.encode()
    for path in sorted(directory.rglob("*")):
        if not path.is_file():
            continue
        with path.open("rb") as file:
            tail = b""
            while chunk := file.read(1 << 24):
                if needle in tail + chunk:
                    return True
                tail = chunk[-len(needle) :]
    return False


def moves_with_a_volume(cli, nodes, image, report):
    """Move a sandbox with a volume there, back, and there again."""
    cli.output("volume", "create", "work", "--node", nodes[0], "--size", "64MiB")
    box = capsid.Sandbox.create(
        image,
        memory_mib=256,
        writable_mib=256,
        workdir="/root",
        node=nodes[0],
        volumes={"/work": "work"},
        cli=cli,
    )
    identity = (box.inspect()["id"], machine(box))
    box.fs.write("private.txt", "on its own disk\n")
    box.exec("sh", "-c", f'setsid python3 -c "{COUNT}" >/dev/null 2>&1 &', check=True)
    counts = []

    # The file is empty for a moment at each write.
    def count():
        number = wait_until(lambda: box.fs.read("/work/count"), description="a count")
        counts.append(int(number))
        return counts[-1]

    wait_until(lambda: count() > 20, 30, 0.2, description="some counting")
    for node in (nodes[1], nodes[0], nodes[1]):
        box.move(node=node)
        assert box.inspect()["worker"] == node
        before = count()
        wait_until(lambda before=before: count() > before, 30, 0.2)
    report["cluster_volume_counts"] = counts
    report.check(
        "a sandbox with a volume goes on counting after each of three moves",
        counts == sorted(counts)
        and (box.inspect()["id"], machine(box)) == identity
        and box.fs.read("private.txt") == b"on its own disk\n",
    )
    report.check(
        "its volume moved along under its name",
        [
            (volume["spec"]["name"], volume["worker"])
            for volume in cli.json("volume", "ls")
        ]
        == [("work", nodes[1])],
    )
    box.stop()
    box.remove()
    cli.output("volume", "rm", "--yes", "work")


def cluster(
    cli, nodes, image, report, *, workers, wait_online, root, output, environment
):
    """Run a sandbox on a worker: commands, files, background processes, forks, and its lifetime."""
    box = capsid.Sandbox.create(
        image,
        workdir="/root",
        node=nodes[0],
        cli=cli,
    )
    report.check(
        "a sandbox starts on the worker it names", box.inspect()["worker"] == nodes[0]
    )
    box.exec("sh", "-c", "echo remote > note.txt", check=True)
    mixed = box.exec("sh", "-c", "cat note.txt; echo err >&2; exit 4")
    report.check(
        "commands on a worker share files and keep their streams apart",
        mixed.stdout == b"remote\n"
        and mixed.stderr == b"err\n"
        and mixed.returncode == 4,
    )
    report.check(
        "standard input reaches a command on a worker",
        box.exec("cat", input="piped\n").text == "piped\n",
    )
    box.fs.write("served.txt", "served\n")
    server = box.spawn("python3", "-m", "http.server", "8000")
    answer = None
    for _ in range(50):
        probe = box.exec("python3", "-c", SERVER_PROBE)
        if probe.returncode == 0:
            answer = probe.text.strip()
            break
        time.sleep(0.2)
    report.check(
        "a background server on a worker answers a later command", answer == "served"
    )
    server.kill()
    report.check(
        "files copy in and out of a sandbox on a worker",
        box.fs.read("served.txt") == b"served\n",
    )

    box.fs.write("before.txt", "written before the fork\n")
    ticker = box.spawn(
        "sh", "-c", "while :; do date +%s%N > /root/tick; sleep 0.2; done"
    )
    started = time.monotonic()
    forks = box.fork(2)
    report["cluster_fork_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "forks of a sandbox kept beside it start on the same worker",
        all(fork.inspect()["worker"] == nodes[0] for fork in forks),
    )
    report.check(
        "a process started before the fork runs in every fork on the worker",
        all(ticking(fork) for fork in [box, *forks]),
    )
    report.check(
        "a file written before the fork is in every fork on the worker",
        all(
            fork.fs.read("before.txt") == b"written before the fork\n" for fork in forks
        ),
    )

    # The image reaches the other worker first, so that only the checkpoint
    # is still arriving when the fork starts there; on a slow host the copy
    # could otherwise finish while the image does.
    capsid.Sandbox.create(image, node=nodes[1], cli=cli).remove()
    started = time.monotonic()
    [away] = box.fork(1, node=nodes[1])
    report["cluster_away_fork_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "a fork starts on the other worker, reading the checkpoint from the worker that holds it",
        away.inspect()["worker"] == nodes[1]
        and ticking(away)
        and away.fs.read("before.txt") == b"written before the fork\n",
    )
    # Where the workers can make a userfaultfd, the fork starts on a page
    # server while its copy arrives.
    if userfaultfd():
        report.check(
            "a fork on the other worker starts on a page server, with no plain memory file",
            not (
                vm_directory(root / "worker1", away.inspect()["attempt"])
                / "restore-memory"
            ).exists(),
        )
    machines = {machine(fork) for fork in [*forks, away]}
    report.check(
        "each fork has its own machine identity on either worker",
        len(machines) == 3 and "" not in machines,
    )
    for fork in [*forks, away]:
        fork.remove()

    identity = (box.inspect()["id"], machine(box))
    started = time.monotonic()
    box.move(node=nodes[1])
    report["cluster_move_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "a moved sandbox runs on the other worker as the same instance and machine, with its files and a running process",
        box.inspect()["worker"] == nodes[1]
        and (box.inspect()["id"], machine(box)) == identity
        and ticking(box)
        and box.fs.read("before.txt") == b"written before the fork\n",
    )
    box.move(node=nodes[0])
    report.check(
        "a sandbox moves back to the worker a move names",
        box.inspect()["worker"] == nodes[0] and ticking(box),
    )
    with contextlib.suppress(TimeoutError):
        wait_until(lambda: cli.json("checkpoint", "ls") == [], 30, 0.5)
    moves = cli.json("moves")
    report.check(
        "both moves finished and removed their checkpoints",
        len(moves) == 2
        and all(move["state"]["kind"] == "moved" for move in moves)
        and cli.json("checkpoint", "ls") == [],
    )
    # The command's session lives in the guest, which the moves carried along.
    with contextlib.suppress(capsid.SandboxError, capsid.ExecError, capsid.CapsidError):
        ticker.kill()
    moves_with_a_volume(cli, nodes, image, report)

    marker, holder = remember_marker(box)
    checkpoint = box.checkpoint()
    report.check(
        "a checkpoint's files on its worker hold no copy of the guest's memory or disk",
        len(marker) == 32
        and not holds(root / "worker0" / "checkpoints" / checkpoint.id, marker),
    )
    started = time.monotonic()
    spread = checkpoint.fork(4, spread=True)
    report["cluster_spread_fork_seconds"] = round(time.monotonic() - started, 3)
    placed = [fork.inspect()["worker"] for fork in spread]
    report["cluster_spread_workers"] = placed
    report.check(
        "forks of a sandbox on a worker spread over both workers when asked",
        set(placed) == set(nodes),
    )
    report.check(
        "forks on the other worker need no export of the checkpoint",
        "export" not in cli.json("checkpoint", "inspect", checkpoint.id),
    )
    for fork in spread:
        fork.remove()

    checkpoint.export()
    record = cli.json("checkpoint", "inspect", checkpoint.id)
    report.check(
        "an exported checkpoint is held by the controllers",
        record.get("export") == "ready",
    )
    report.check(
        "the controllers' copy of a checkpoint holds no copy of the guest's memory or disk",
        not holds(root / "checkpoints" / checkpoint.id, marker),
    )
    holder.kill()
    box.stop()
    source = workers[0]
    stop(source)
    try:
        [orphan] = checkpoint.fork(1, node=nodes[1])
        report.check(
            "an exported checkpoint forks while its source worker is stopped",
            orphan.inspect()["worker"] == nodes[1]
            and orphan.fs.read("before.txt") == b"written before the fork\n",
        )
        fetched = root / "worker1" / "checkpoints" / checkpoint.id
        report.check(
            "a fetched copy of a checkpoint holds no copy of the guest's memory or disk, and the fork has it",
            fetched.is_dir()
            and not holds(fetched, marker)
            and orphan.fs.read("/root/marker").decode() == marker,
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
    with contextlib.suppress(TimeoutError):
        wait_until(lambda: not copy.exists(), 30, 0.5)
    report.check(
        "removing the checkpoint removes the copy on the controller", not copy.exists()
    )

    drained = capsid.Sandbox.create(
        image,
        memory_mib=256,
        writable_mib=256,
        workdir="/root",
        cli=cli,
    )
    drained.fs.write("kept.txt", "kept\n")
    left = drained.inspect()["worker"]
    started = time.monotonic()
    cli.output("cluster", "drain", left, "--timeout", "600s", timeout=660)
    report["cluster_drain_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "a drain moves a sandbox to the other worker",
        drained.inspect()["worker"] in set(nodes) - {left}
        and drained.fs.read("kept.txt") == b"kept\n",
    )
    cli.output("cluster", "resume", left)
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
    wait_until(
        lambda: short.inspect()["observed"]["kind"] != "running",
        60,
        0.5,
        description="a lifetime stopping the sandbox",
    )
    report["cluster_lifetime_seconds"] = round(time.monotonic() - started, 3)
    report.check(
        "a lifetime stops a sandbox on a worker",
        short.inspect()["observed"]["kind"] == "stopped",
    )
    short.remove()


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--image", default=capsid.options.DEFAULT_IMAGE)
    parser.add_argument(
        "--cluster",
        action="store_true",
        help="make the daemon a controller with two workers and run and fork sandboxes on them",
    )
    args = parser.parse_args()
    with suite(args, image=args.image) as report:
        root, output = report.root, report.directory
        session = CliSession(
            args.capsid,
            root,
            output,
            args.assets,
        )
        report.defer(session.stop_daemon)
        workers = []

        @report.defer
        def stop_workers():
            for worker in workers:
                stop(worker)

        session.start()
        session.command("pull", args.image, timeout=900)
        cli = capsid.Cli(binary=str(session.capsid), socket=str(session.socket_path))
        if args.cluster:
            nodes = start_cluster(
                session, root, output, args.assets, workers, ingress=True
            )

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
                report,
                workers=workers,
                wait_online=wait_online,
                root=root,
                output=output,
                environment=session.environment,
            )
            session.wait(lambda: session.json("ps") == [], 120)
            session.wait(lambda: terminal(root), 60)
            report.check("no sandbox outlives the suite")
            report.succeed()
            return

        def create(**options):
            return capsid.Sandbox.create(
                args.image,
                workdir="/root",
                cli=cli,
                **options,
            )

        started = time.monotonic()
        box = create(name="main")
        report["create_seconds"] = round(time.monotonic() - started, 3)
        report.check("a sandbox starts and waits for commands")

        box.exec("sh", "-c", "echo first > note.txt", check=True)
        second = box.exec("sh", "-c", "pwd; cat note.txt", check=True)
        report.check(
            "commands share the working directory and its files",
            second.text.split() == ["/root", "first"],
        )

        mixed = box.exec("sh", "-c", "echo out; echo err >&2; exit 3")
        report.check(
            "stdout, stderr, and the exit status stay apart",
            mixed.stdout == b"out\n"
            and mixed.stderr == b"err\n"
            and mixed.returncode == 3,
        )
        try:
            box.exec("false", check=True)
            raise AssertionError("check=True did not raise")
        except capsid.ExecError as error:
            report.check(
                "check=True raises on a failure status", error.process.returncode == 1
            )

        echoed = box.exec("cat", input="from the caller\n")
        report.check(
            "standard input reaches the command", echoed.text == "from the caller\n"
        )

        large = box.exec(
            "python3", "-c", "import sys; sys.stdout.write('x' * 1_000_000)"
        )
        report["large"] = {"bytes": len(large.stdout), "gaps": large.gaps}
        report.check(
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
        report.check(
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
        report.check("a timeout ends a command", elapsed < 20)

        box.fs.write("served.txt", "served\n")
        server = box.spawn("python3", "-m", "http.server", "8000")
        answer = None
        for _ in range(50):
            probe = box.exec("python3", "-c", SERVER_PROBE)
            if probe.returncode == 0:
                answer = probe.text.strip()
                break
            time.sleep(0.2)
        report.check("a background server answers a later command", answer == "served")
        server.kill()
        report.check(
            "a background process can be stopped", server.returncode is not None
        )

        later = box.spawn("sh", "-c", "sleep 1; echo done")
        report.check(
            "a spawned command's output is collected when it is waited for",
            later.wait(timeout=30) == 0 and later.text == "done\n",
        )

        box.exec("mkdir", "-p", "/root/data", check=True)
        box.fs.write("/root/data/blob.bin", bytes(range(256)) * 64)
        report.check(
            "files written into a sandbox read back the same",
            box.fs.read("/root/data/blob.bin") == bytes(range(256)) * 64,
        )
        with scratch.TemporaryDirectory() as folder:
            local = Path(folder)
            (local / "tree/inner").mkdir(parents=True)
            (local / "tree/inner/a.txt").write_text("a")
            (local / "tree/b.txt").write_text("b")
            box.upload(str(local / "tree"), "/root/tree")
            listing = box.exec("sh", "-c", "cat tree/inner/a.txt tree/b.txt").text
            box.download("/root/tree", str(local / "back"))
            report.check(
                "directories copy in and out",
                listing == "ab"
                and (local / "back/inner/a.txt").read_text() == "a"
                and (local / "back/b.txt").read_text() == "b",
            )

        started = time.monotonic()
        for _ in range(300):
            box.exec("true", check=True)
        report["many_commands_seconds"] = round(time.monotonic() - started, 3)
        report.check("a sandbox runs more commands than the guest retains")

        again = capsid.Sandbox.attach("main", workdir="/root", cli=cli)
        report.check(
            "a sandbox reopens by name",
            again.exec("cat", "note.txt").text == "first\n",
        )

        box.fs.write("before.txt", "written before the fork\n")
        ticker = box.spawn(
            "sh", "-c", "while :; do date +%s%N > /root/tick; sleep 0.2; done"
        )

        marker, holder = remember_marker(box)
        attempt = box.inspect()["attempt"]
        saved = box.checkpoint()
        report.check(
            "a capture that keeps the sandbox running leaves its attempt and processes",
            box.inspect()["attempt"] == attempt
            and ticking(box)
            and box.exec("cat", "note.txt").text == "first\n",
        )
        report.check(
            "a checkpoint's files hold no copy of the guest's memory or disk",
            len(marker) == 32 and not holds(root / "checkpoints" / saved.id, marker),
        )
        copy = root / "opened" / saved.id
        report.check(
            "a capture keeps its plaintext as the checkpoint's opened copy",
            (copy / "memory").exists() and (copy / "private.ext4").exists(),
        )
        [opened] = saved.fork(1)
        report.check(
            "a fork opens the sealed checkpoint with the guest's memory and disk",
            opened.fs.read("/root/marker").decode() == marker,
        )
        report.check(
            "a fork maps the opened copy of the checkpoint",
            restore_inode(root, opened) == (copy / "memory").stat().st_ino,
        )
        # As if the sweep had removed the idle copy: the next fork opens it again.
        shutil.rmtree(copy)
        [again] = saved.fork(1)
        report.check(
            "a fork with no opened copy opens the sealed checkpoint once more",
            again.fs.read("/root/marker").decode() == marker
            and restore_inode(root, again) == (copy / "memory").stat().st_ino,
        )
        # Without an opened copy, a restore serves its memory from the sealed
        # file when the host has a userfaultfd, and opens a copy otherwise.
        holder.kill()
        box.stop()
        shutil.rmtree(copy)
        saved.restore()
        memory = vm_directory(root, box.inspect()["attempt"]) / "restore-memory"
        restored = box.fs.read("/root/marker").decode() == marker and ticking(box)
        if userfaultfd():
            report.check(
                "a restore with no opened copy serves its memory from the sealed file",
                restored and not memory.exists() and not copy.exists(),
            )
        else:
            report.check(
                "a host without a userfaultfd restores from an opened copy",
                restored and memory.exists() and copy.exists(),
            )
        saved.remove()
        report.check(
            "removing a checkpoint removes its opened copy, and its forks keep running",
            not copy.exists()
            and opened.fs.read("/root/marker").decode() == marker
            and again.exec("true").returncode == 0,
        )
        opened.remove()
        again.remove()

        started = time.monotonic()
        forks = box.fork(4)
        report["fork_seconds"] = round(time.monotonic() - started, 3)
        report.check(
            "a process started before the fork runs in every fork",
            all(ticking(fork) for fork in forks),
        )
        report.check(
            "a file written before the fork is in every fork",
            all(
                fork.fs.read("before.txt") == b"written before the fork\n"
                for fork in forks
            ),
        )
        for fork in forks:
            fork.fs.write("after.txt", fork.name)
        box.fs.write("after.txt", "source")
        report.check(
            "files written after the fork stay in their own sandbox",
            [fork.fs.read("after.txt").decode() for fork in forks]
            == [fork.name for fork in forks]
            and box.fs.read("after.txt") == b"source",
        )
        # The image ships no machine ID; a fork writes its own.
        machines = {machine(sandbox) for sandbox in forks} | {machine(box) or "source"}
        randoms = {
            sandbox.exec("python3", "-c", "import os; print(os.urandom(8).hex())").text
            for sandbox in [box, *forks]
        }
        report["fork_machines"] = sorted(machines)
        report.check(
            "each fork has its own machine identity and entropy",
            len(machines) == 5 and "" not in machines and len(randoms) == 5,
        )
        report.check(
            "the source keeps running after the fork",
            ticking(box) and box.exec("cat", "note.txt").text == "first\n",
        )
        names = {fork.inspect()["spec"]["name"] for fork in forks}
        report.check(
            "each fork is its own instance", names == {fork.name for fork in forks}
        )

        try:
            box.fork(2, names=["unused", "main"])
            raise AssertionError("a fork took the name of another sandbox")
        except capsid.Conflict as error:
            report["refused_fork"] = str(error)
        listed = {instance["spec"]["name"] for instance in session.json("ps")}
        report.check(
            "a refused fork starts nothing and puts the source back",
            "unused" not in listed
            and ticking(box)
            and session.json("checkpoint", "ls") == [],
        )

        # Supervisors read the limits for each capture.
        limits = root / "storage.json"
        configured = limits.read_text()
        before = box.inspect()["attempt"]
        limits.write_text(json.dumps({"checkpoint_bytes": 64 * 1024 * 1024}))
        try:
            box.checkpoint()
            raise AssertionError("a checkpoint exceeded its storage")
        except capsid.CapsidError as error:
            report["refused_checkpoint"] = str(error)
        finally:
            limits.write_text(configured)
        report.check(
            "a checkpoint that does not fit says so and leaves the sandbox running",
            "are free in this host's checkpoint storage" in report["refused_checkpoint"]
            and box.inspect()["attempt"] == before
            and ticking(box),
        )
        for failed in session.json("checkpoint", "ls"):
            session.json("checkpoint", "rm", failed["id"])

        ticker.kill()
        box.remove()
        report.check(
            "forks keep working after the source is removed",
            all(fork.exec("cat", "before.txt").returncode == 0 for fork in forks),
        )
        for fork in forks:
            fork.remove()

        # A checkpoint takes the sandbox's volumes with it, reads the versions
        # of datasets the sandbox mounts, and keeps its private network: forks
        # call the source's service, and one on a network made like it
        # provides the service there at the same address.
        session.command("volume", "create", "work", "--size", "64MiB", timeout=120)
        session.command("dataset", "create", "inputs")
        inputs = output / "inputs"
        inputs.mkdir()
        (inputs / "inputs.txt").write_text("read only\n")
        session.json("dataset", "put", "inputs", str(inputs))
        session.json("network", "create", "forked", "--service", "db:7000")
        stored = create(
            name="stored",
            runtime="firecracker",
            volumes={"/work": "work"},
            datasets={"/in": "inputs"},
            network="forked",
            provide=["db:7000"],
            allow=["db:7000"],
        )
        stored.exec("sh", "-c", "echo captured > /work/state", check=True)
        stored.exec("sh", "-c", f"cat > /root/serve.py <<'EOF'\n{SERVE}EOF", check=True)
        stored.exec(
            "sh", "-c", "setsid python3 /root/serve.py </dev/null >/dev/null 2>&1 &"
        )
        wait_until(
            lambda: call_db(stored) == "captured\n", 60, 1, description="the service"
        )
        saved = stored.checkpoint()
        copies = saved.fork(2)
        report.check(
            "a fork has its source's volume and reads its dataset",
            all(
                copy.exec("cat", "/work/state", "/in/inputs.txt").text
                == "captured\nread only\n"
                for copy in copies
            ),
        )
        for copy in copies:
            copy.exec("sh", "-c", f"echo {copy.name} > /work/state", check=True)
        stored.exec("sh", "-c", "echo source > /work/state", check=True)
        report.check(
            "each fork writes its own copy of the volume",
            [copy.exec("cat", "/work/state").text for copy in copies]
            == [f"{copy.name}\n" for copy in copies]
            and stored.exec("cat", "/work/state").text == "source\n",
        )
        report.check(
            "a fork calls its source's private service and provides none",
            all(call_db(copy) == "source\n" for copy in copies),
        )
        session.json("network", "create", "copied", "--like", "forked")
        networks = {
            network["name"]: [service["address"] for service in network["services"]]
            for network in session.json("network", "ls")
        }
        (moved,) = saved.fork(network="copied")
        report.check(
            "a fork on a network made like its source's provides the service at the same address",
            networks["copied"] == networks["forked"]
            and call_db(moved) == "captured\n"
            and call_db(stored) == "source\n",
        )
        moved.remove()
        names = {volume["spec"]["name"] for volume in session.json("volume", "ls")}
        report.check(
            "a fork's copies are volumes named after it",
            {f"{copy.name}-work" for copy in copies} <= names,
        )
        stored.stop()
        saved.restore()
        report.check(
            "a restore rolls the sandbox's volume back to the checkpoint",
            stored.exec("cat", "/work/state").text == "captured\n",
        )
        report.check(
            "a restored sandbox serves its network again",
            wait_until(
                lambda: call_db(copies[0]) == "captured\n",
                60,
                1,
                description="the restored service",
            ),
        )
        for copy in copies:
            copy.remove()
            session.command("volume", "rm", "--yes", f"{copy.name}-work", timeout=120)
        saved.remove()
        stored.remove()
        session.command("volume", "rm", "--yes", "work", timeout=120)
        session.command("dataset", "rm", "--yes", "inputs")
        session.command("volume", "rm", "--yes", f"{moved.name}-work", timeout=120)

        connections_live_through_captures(session, cli, args.image, report)

        short = create(name="short", lifetime=5)
        started = time.monotonic()
        wait_until(
            lambda: short.inspect()["observed"]["kind"] != "running",
            60,
            0.5,
            description="a lifetime stopping the sandbox",
        )
        report["lifetime_seconds"] = round(time.monotonic() - started, 3)
        report.check(
            "a lifetime stops a forgotten sandbox",
            short.inspect()["observed"]["kind"] == "stopped",
        )
        short.remove()

        session.wait(lambda: session.json("ps") == [], 120)
        session.wait(lambda: terminal(root), 60)
        report.check("no sandbox outlives the suite")
        report.succeed()


if __name__ == "__main__":
    main()
