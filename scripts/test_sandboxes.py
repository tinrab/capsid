#!/usr/bin/env python3
"""Drive long-lived sandboxes from the Python SDK.

The suite imports `capsidpy.Sandbox` from `sdk/python` and runs it against a
disposable daemon: commands that share files and a working directory, separate
output streams and exit statuses, standard input, timeouts, background
processes, file copies, more commands than the guest retains, reattaching by
name, a lifetime that stops a forgotten sandbox, forks of a running one, and
connections that lose nothing while it is captured three times.
With `--cluster`, sandboxes also fork onto the other worker, and move there and
back. `--runtime gvisor` hides /dev/kvm from the daemon, and takes root.
"""

import base64
import contextlib
import hashlib
import os
import shutil
import socket
import subprocess
import threading
import time
from functools import partial
from pathlib import Path

from acceptance_arguments import suite_parser
from acceptance_http import unused_port
from acceptance_process import stop, wait_until
from acceptance_suite import suite
from cli_session import CliSession, vm_directory
from cluster_fixture import Cluster
from guest_images import holds_text
from host_prerequisites import jailed, runtime
from node_observer import NodeObserver

import capsidpy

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


def loaded_memory(root: Path, sandbox: capsidpy.Sandbox) -> Path:
    """Where the memory lies that a restored sandbox started from. A VM maps it,
    and gVisor reads it, after which it goes."""
    record = sandbox.inspect()
    if record["spec"]["runtime"] == "gvisor":
        return root / "attempts" / record["attempt"] / "gvisor/restored/pages.img"
    return vm_directory(root, record["attempt"]) / "restore-memory"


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


SERVE = """import pathlib, socketserver
class State(socketserver.StreamRequestHandler):
    def handle(self):
        self.wfile.write(pathlib.Path("/work/state").read_bytes())
        self.rfile.read()
class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
Server(("", 7000), State).serve_forever()
"""

# Holds what a copy of its process must not keep: a page marked with
# MADV_WIPEONFORK, as a random generator does, and an open connection. gVisor
# refuses the mark, so that a program knows that nobody wipes the page.
HOLD = """import mmap, pathlib, socket
page = mmap.mmap(-1, 4096, mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
try:
    page.madvise(18)
    page[0] = 1
except OSError:
    pass
connection = socket.create_connection(("db", 7000))
connection.recv(100)
held = pathlib.Path("/root/held")
held.write_text("holding")
try:
    ended = connection.recv(1)
except OSError as error:
    ended = type(error).__name__
held.write_text(f"{page[0]} {ended}")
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

# Reads a ledger with requests that wait for the next entry, and ends when one
# of them fails.
FOLLOW = """import urllib.request
start = 1
with open("/root/followed", "ab", 0) as out:
    try:
        while True:
            url = f"http://127.0.0.1:7377/v1/ledgers/notes/entries?from={start}&wait_ms=30000"
            with urllib.request.urlopen(url) as answer:
                page = answer.read()
            start += page.count(b'"index"')
            out.write(page)
    finally:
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


def connections_live_through_captures(report, session, cli, image):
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
    )  # fmt: skip
    box = capsidpy.Sandbox.attach("talker", workdir="/root", cli=cli)
    boot = "/proc/sys/kernel/random/boot_id"
    before = (box.inspect()["attempt"], box.exec("cat", boot, check=True).text)
    box.fs.write("/root/follow.py", FOLLOW)
    box.exec("sh", "-c", "setsid python3 /root/follow.py </dev/null >/dev/null 2>&1 &")
    forward = session.spawn(
        *("forward", "talker", f"{forwarded}:{ECHO_PORT}"), stdout=subprocess.DEVNULL
    )
    shell = session.spawn(
        *("exec", "-i", "talker", "--", "cat"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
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
            stop(process)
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


def served(sandbox):
    """Serve a file in the background and return what a later command reads of it."""
    sandbox.fs.write("served.txt", "served\n")
    server = sandbox.spawn("python3", "-m", "http.server", "8000")

    def answer():
        probe = sandbox.exec("python3", "-c", SERVER_PROBE)
        return probe.returncode == 0 and probe.text.strip()

    read = wait_until(answer, 60, 0.2, description="an answer of the server")
    return server, read


def tick(sandbox):
    """Start a process that writes a new time to a file five times a second."""
    return sandbox.spawn(
        "sh", "-c", "while :; do date +%s%N > /root/tick; sleep 0.2; done"
    )


def call_db(sandbox):
    result = sandbox.exec("python3", "-c", CALL)
    return result.text if result.returncode == 0 else None


def ticking(sandbox):
    first = sandbox.fs.read("/root/tick")
    wait_until(
        lambda: sandbox.fs.read("/root/tick") != first,
        10,
        0.1,
        description="a new tick",
    )
    return True


def machine(sandbox):
    return sandbox.exec("sh", "-c", "cat /etc/machine-id 2>/dev/null").text.strip()


def remember_marker(sandbox):
    """Write a random marker to the sandbox's disk and keep copies in its memory."""
    sandbox.exec("python3", "-c", MARKER_WRITE, check=True)
    holder = sandbox.spawn("python3", "-c", MARKER_HOLD)
    return sandbox.fs.read("/root/marker").decode(), holder


def moves_with_a_volume(report, cli, nodes, image):
    """Move a sandbox with a volume there, back, and there again."""
    cli.output("volume", "create", "work", "--node", nodes[0], "--size", "64MiB")
    box = capsidpy.Sandbox.create(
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

    # The file is empty for a moment at each write, and not there before the first.
    def count():
        number = wait_until(
            lambda: box.fs.read("/work/count"),
            ignored=(capsidpy.NotFound,),
            description="a count",
        )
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
    box.stop()
    box.remove()
    cli.output("volume", "rm", "--yes", "work")


def stops_at_its_lifetime(report, cli, image, **options):
    short = capsidpy.Sandbox.create(image, lifetime=5, cli=cli, **options)
    wait_until(
        lambda: short.inspect()["observed"]["kind"] != "running",
        60,
        0.5,
        description="a lifetime stopping the sandbox",
    )
    report.check(
        "a lifetime stops a forgotten sandbox",
        short.inspect()["observed"]["kind"] == "stopped",
    )
    short.remove()


def cluster(report, session, cli, args):
    """Run a sandbox on a worker: commands, files, background processes, forks, and its lifetime."""
    image = args.image
    cluster = Cluster(report, session, 2, cpus=None)
    report.defer(session.remove_everything)
    session.start()
    # No worker says yet what it runs.
    session.command("pull", image, timeout=900)
    options = {"arguments": ["--guest-assets", args.assets]}
    nodes = cluster.up(drain_controller=True, **options)
    controller, first, second = [
        session.root,
        *(worker.root for worker in cluster.workers),
    ]
    box = capsidpy.Sandbox.create(image, workdir="/root", node=nodes[0], cli=cli)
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
    server, answer = served(box)
    report.check(
        "a background server on a worker answers a later command", answer == "served"
    )
    server.kill()
    report.check(
        "files copy in and out of a sandbox on a worker",
        box.fs.read("served.txt") == b"served\n",
    )

    box.fs.write("before.txt", "written before the fork\n")
    ticker = tick(box)
    forks = box.fork(2)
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
    capsidpy.Sandbox.create(image, node=nodes[1], cli=cli).remove()
    [away] = box.fork(1, node=nodes[1])
    report.check(
        "a fork starts on the other worker, reading the checkpoint from the worker that holds it",
        away.inspect()["worker"] == nodes[1]
        and ticking(away)
        and away.fs.read("before.txt") == b"written before the fork\n",
    )
    machines = {machine(fork) for fork in [*forks, away]}
    report.check(
        "each fork has its own machine identity on either worker",
        len(machines) == 3 and "" not in machines,
    )
    for fork in [*forks, away]:
        fork.remove()

    identity = (box.inspect()["id"], machine(box))
    box.move(node=nodes[1])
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
    wait_until(
        lambda: cli.json("checkpoint", "ls") == [],
        30,
        0.5,
        description="the end of the checkpoints of both moves",
    )
    moves = cli.json("moves")
    report.check(
        "both moves finished and removed their checkpoints",
        len(moves) == 2 and all(move["state"]["kind"] == "moved" for move in moves),
    )
    # The command's session lives in the guest, which the moves carried along.
    with contextlib.suppress(
        capsidpy.SandboxError, capsidpy.ExecError, capsidpy.CapsidError
    ):
        ticker.kill()
    moves_with_a_volume(report, cli, nodes, image)

    marker, holder = remember_marker(box)
    checkpoint = box.checkpoint()
    report.check(
        "a checkpoint's files on its worker hold no copy of the guest's memory or disk",
        len(marker) == 32
        and not holds_text(first / "checkpoints" / checkpoint.id, marker),
    )
    spread = checkpoint.fork(4, spread=True)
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
        not holds_text(controller / "checkpoints" / checkpoint.id, marker),
    )
    holder.kill()
    box.stop()
    cluster.stop(0)
    [orphan] = checkpoint.fork(1, node=nodes[1])
    report.check(
        "an exported checkpoint forks while its source worker is stopped",
        orphan.inspect()["worker"] == nodes[1]
        and orphan.fs.read("before.txt") == b"written before the fork\n",
    )
    fetched = second / "checkpoints" / checkpoint.id
    report.check(
        "a fetched copy of a checkpoint holds no copy of the guest's memory or disk, and the fork has it",
        fetched.is_dir()
        and not holds_text(fetched, marker)
        and orphan.fs.read("/root/marker").decode() == marker,
    )
    orphan.remove()
    cluster.start(0, **options)
    checkpoint.remove()
    box.remove()
    copy = controller / "checkpoints" / checkpoint.id
    wait_until(lambda: not copy.exists(), 30, 0.5, description="the copy gone")
    report.check("removing the checkpoint removes the copy on the controller")

    stops_at_its_lifetime(report, cli, image, node=nodes[1])


def runs_commands(report, session, box):
    """Use one sandbox the way a session does: commands, streams, files, and processes."""
    box.exec("sh", "-c", "echo first > note.txt", check=True)
    second = box.exec("sh", "-c", "pwd; cat note.txt", check=True)
    report.check(
        "commands share the working directory and its files",
        second.text.split() == ["/root", "first"],
    )

    mixed = box.exec("sh", "-c", "echo out; echo err >&2; exit 3")
    report.check(
        "stdout, stderr, and the exit status stay apart",
        mixed.stdout == b"out\n" and mixed.stderr == b"err\n" and mixed.returncode == 3,
    )
    try:
        box.exec("false", check=True)
        raise AssertionError("check=True did not raise")
    except capsidpy.ExecError as error:
        report.check(
            "check=True raises on a failure status", error.process.returncode == 1
        )

    echoed = box.exec("cat", input="from the caller\n")
    report.check(
        "standard input reaches the command", echoed.text == "from the caller\n"
    )

    large = box.exec("python3", "-c", "import sys; sys.stdout.write('x' * 1_000_000)")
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
    except capsidpy.TimedOut:
        elapsed = time.monotonic() - started
    report.check("a timeout ends a command", elapsed < 20)

    server, answer = served(box)
    report.check("a background server answers a later command", answer == "served")
    server.kill()
    report.check("a background process can be stopped", server.returncode is not None)

    later = box.spawn("sh", "-c", "sleep 1; echo done")
    report.check(
        "a spawned command's output is collected when it is waited for",
        later.wait() == 0 and later.text == "done\n",
    )

    # Nobody reads the first until it exited, and nobody is there to see the
    # second one ignore SIGTERM.
    lines = box.spawn("sh", "-c", "for i in $(seq 500); do echo line $i; done")
    stubborn = box.spawn(
        "sh", "-c", "trap '' TERM; while :; do sleep 1; done", timeout=1
    )

    def read(process):
        found = session.request(
            "GET",
            f"/v1/instances/main/exec/{process.request}?wait_ms=1000",
            timeout=20,
        )
        return found["output"] if "exit" in found["output"] else None

    first, second = (wait_until(lambda: read(lines), 30, 0.2) for _ in range(2))
    report.check(
        "a command that nobody watched keeps every line, for more than one reader",
        base64.b64decode(first["stdout"]).split(b"\n")[:-1]
        == [b"line %d" % number for number in range(1, 501)]
        and first == second,
    )
    ended = wait_until(lambda: read(stubborn), 30, 0.5)
    report.check(
        "a command that ignores SIGTERM ends at its limit without a client",
        ended["timed_out"] and ended["exit"] == {"kind": "signal", "value": 9},
    )

    box.exec("mkdir", "-p", "/root/data", check=True)
    box.fs.write("/root/data/blob.bin", bytes(range(256)) * 64)
    report.check(
        "files written into a sandbox read back the same",
        box.fs.read("/root/data/blob.bin") == bytes(range(256)) * 64,
    )
    local = report.root / "local"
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

    for _ in range(300):
        box.exec("true", check=True)
    report.check("a sandbox runs more commands than the guest retains")

    again = capsidpy.Sandbox.attach("main", workdir="/root", cli=box.cli)
    report.check(
        "a sandbox reopens by name",
        again.exec("cat", "note.txt").text == "first\n",
    )


def seals_checkpoints(report, session, box):
    """Keep checkpoints sealed on disk, with one opened copy that forks share."""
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
        len(marker) == 32
        and not holds_text(session.root / "checkpoints" / saved.id, marker),
    )
    copy = session.root / "opened" / saved.id
    kept = copy / ("memory" if session.kvm else "pages.img")
    report.check(
        "a capture keeps its plaintext as the checkpoint's opened copy",
        kept.exists() and (copy / "private.ext4").exists(),
    )
    [opened] = saved.fork(1)
    report.check(
        "a fork opens the sealed checkpoint with the guest's memory and disk",
        opened.fs.read("/root/marker").decode() == marker,
    )

    # gVisor reads the memory of each fork into pages of its own.
    def shares(fork):
        loaded = loaded_memory(session.root, fork)
        return loaded.samefile(kept) if session.kvm else not loaded.exists()

    report.check("a fork maps the opened copy of the checkpoint", shares(opened))
    # As if the sweep had removed the idle copy: the next fork opens it again.
    shutil.rmtree(copy)
    [again] = saved.fork(1)
    report.check(
        "a fork with no opened copy opens the sealed checkpoint once more",
        again.fs.read("/root/marker").decode() == marker
        and kept.exists()
        and shares(again),
    )
    # Without an opened copy, a VM's memory is served from the sealed file when
    # the host has a userfaultfd, and from a copy otherwise. gVisor's is opened
    # for the restore alone.
    holder.kill()
    box.stop()
    session.stop_daemon()
    shutil.rmtree(copy)
    session.start()
    saved.restore()
    memory = loaded_memory(session.root, box)
    restored = box.fs.read("/root/marker").decode() == marker and ticking(box)
    if session.kvm and not userfaultfd():
        report.check(
            "a host without a userfaultfd restores from an opened copy",
            restored and memory.exists() and copy.exists(),
        )
    else:
        report.check(
            "a restarted daemon restores with no opened copy and leaves no plaintext of the memory",
            restored and not memory.exists() and not copy.exists(),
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


def forks_a_running_one(report, session, box, ticker):
    """Fork a sandbox four times."""
    forks = box.fork(4)
    report.check(
        "a process started before the fork runs in every fork",
        all(ticking(fork) for fork in forks),
    )
    report.check(
        "a file written before the fork is in every fork",
        all(
            fork.fs.read("before.txt") == b"written before the fork\n" for fork in forks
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
    # Nothing of the checkpoint is waited for but the guest's memory: neither the
    # fork nor the removal needs the sealed files.
    record = box.cli.json(
        "checkpoint", "create", box.name, "--keep-running", "--no-wait-sealed"
    )
    [early] = capsidpy.Checkpoint(box.cli, record["id"], box).fork(1)
    box.cli.json("checkpoint", "rm", record["id"])
    left = [
        path
        for path in (session.root / "checkpoints", session.root / "opened")
        if (path / record["id"]).exists()
    ]
    report.check(
        "a checkpoint that is removed while it is sealed leaves its fork running and no files",
        record["state"]["kind"] in ("sealing", "ready") and ticking(early) and not left,
    )
    early.remove()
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

    ticker.kill()
    box.remove()
    report.check(
        "forks keep working after the source is removed",
        all(fork.exec("cat", "before.txt").returncode == 0 for fork in forks),
    )
    for fork in forks:
        fork.remove()


def forks_with_a_volume(report, session, cli, image):
    """Fork a sandbox with a volume, a dataset, and a private network.

    A checkpoint takes the sandbox's volumes with it, reads the versions of
    datasets the sandbox mounts, and keeps its private network: forks call the
    source's service, and one on a network made like it provides the service
    there at the same address.
    """
    session.command("volume", "create", "work", "--size", "64MiB")
    session.command("dataset", "create", "inputs")
    inputs = report.root / "inputs"
    inputs.mkdir()
    (inputs / "inputs.txt").write_text("read only\n")
    session.json("dataset", "put", "inputs", str(inputs))
    session.json("network", "create", "forked", "--service", "db:7000")
    stored = capsidpy.Sandbox.create(
        image,
        workdir="/root",
        cli=cli,
        name="stored",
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
    stored.fs.write("hold.py", HOLD)
    stored.exec("sh", "-c", "setsid python3 hold.py </dev/null >/dev/null 2>&1 &")

    def held(sandbox):
        return sandbox.exec("cat", "held").text

    wait_until(lambda: held(stored) == "holding", 60, 1, description="the connection")
    saved = stored.checkpoint()
    copies = saved.fork(2)
    seen = [
        wait_until(
            lambda copy=copy: (text := held(copy)) != "holding" and text,
            30,
            0.2,
            description="the end of the connection in a copy",
        )
        for copy in copies
    ]
    report["held"] = seen
    ended = "0 ConnectionAbortedError" if session.kvm else "0 b''"
    report.check(
        "a program sees in a copy that its page was wiped and its connection ended",
        seen == [ended] * 2 and held(stored) == "holding",
    )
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
        and wait_until(
            lambda: call_db(moved) == "captured\n",
            60,
            1,
            description="the service of the fork",
        )
        and call_db(stored) == "source\n",
    )
    moved.remove()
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
        session.command("volume", "rm", "--yes", f"{copy.name}-work")
    saved.remove()
    stored.remove()
    session.command("volume", "rm", "--yes", "work")
    session.command("dataset", "rm", "--yes", "inputs")
    session.command("volume", "rm", "--yes", f"{moved.name}-work")


def single(report, session, cli, args):
    image = args.image
    report.defer(NodeObserver(session).close)
    report.defer(session.stop_daemon)
    report.defer(session.remove_everything)
    session.start()
    session.command("pull", image, timeout=900)
    box = capsidpy.Sandbox.create(image, name="main", workdir="/root", cli=cli)
    runs_commands(report, session, box)
    box.fs.write("before.txt", "written before the fork\n")
    ticker = tick(box)
    seals_checkpoints(report, session, box)
    forks_a_running_one(report, session, box, ticker)
    forks_with_a_volume(report, session, cli, image)
    connections_live_through_captures(report, session, cli, image)
    stops_at_its_lifetime(report, cli, image)


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "image", "cluster", "runtime"
    ).parse_args()
    missing = partial(runtime, args.runtime)
    with suite(args, requires=missing, image=args.image) as report:
        session = CliSession(
            args.capsid,
            report.state(),
            report.directory,
            args.assets,
            kvm=args.runtime != "gvisor",
        )
        cli = capsidpy.Cli(binary=str(session.capsid), socket=str(session.socket_path))
        run = cluster if args.cluster else single
        run(report, session, cli, args)
        report.succeed()


if __name__ == "__main__":
    main()
