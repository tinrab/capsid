#!/usr/bin/env python3
"""Ledgers on workers, driven through `capsid ledger` as the operator.

The suite starts one daemon, creates a ledger, and waits until its sequencer
settles on the daemon's worker. It then checks the data path that writes go
through: a batch of entries, binary data, reads that start anywhere and follow
the ledger as it grows, `tail`, `expect_next`, a retry with the same request
ID, claims and epochs that fence writes, release, a snapshot that lets the
ledger trim, a read from below the trim point, another project that cannot see
the ledger, and removal.

With `--cluster`, the daemon is a controller, drained, with three workers
labelled `zone=a`, `b`, and `c`. A writer appends continuously under a claim
while the suite kills the sequencer's worker, restarts it, kills the next
sequencer, and drains a worker; every acknowledged append must be in the
ledger once, in the order it was acknowledged, and the old epoch stays fenced.
"""

import json
import secrets
import subprocess
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster, free_endpoint

# How long a new ledger may take to get a sequencer that serves.
SETTLE_TIMEOUT = 60

# How long appends may stop after the sequencer's worker is lost: the leader
# waits `LEDGER_GONE_MS` (6 s), then the new sequencer claims and aligns.
FAILOVER_SECONDS = 10

ZONES = ("a", "b", "c")


class Writer:
    """Appends numbered entries under a claim's epoch, one at a time, and
    records which the ledger acknowledged and when."""

    def __init__(self, session, epoch):
        self.session = session
        self.epoch = epoch
        self.acknowledged = []
        self.unknown = []
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        number = 0
        while not self.stopped.is_set():
            number += 1
            data = f"w-{number}"
            result = self.session.execute(
                "--json",
                "ledger",
                "append",
                "events",
                data,
                "--epoch",
                self.epoch,
                expected=None,
                timeout=90,
            )
            if result.returncode == 0:
                start = json.loads(result.stdout)["start"]
                self.acknowledged.append((data, start, time.monotonic()))
            elif "is stale" in result.stderr:
                return
            else:
                self.unknown.append((data, result.stderr.strip()))

    def since(self, moment):
        """The first acknowledgement after `moment`, waiting for one."""
        while True:
            for _, _, at in list(self.acknowledged):
                if at > moment:
                    return at
            if not self.thread.is_alive():
                return None
            time.sleep(0.1)

    def count(self):
        return len(self.acknowledged)

    def stop(self):
        self.stopped.set()
        self.thread.join(timeout=120)


def single(args):
    with suite(args, "cl") as report:
        root = report.root
        session = CliSession(
            args.capsid.resolve(),
            root,
            report.directory,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()

        def ledger(*argv, input=None):
            return session.json("ledger", *argv, input=input, timeout=90)

        def entries(*argv):
            output = session.command("--json", "ledger", "read", "events", *argv)
            return [json.loads(line) for line in output.splitlines() if line.strip()]

        session.command(
            "profile",
            "set",
            "beta-plan",
            "--ledger-size",
            "1MiB",
            "--ceiling",
            "ledger_append_rate=2",
        )
        session.command("project", "create", "beta", "--profile", "beta-plan")
        for name, size in (("small", ["--max-size", "1MiB"]), ("other", [])):
            session.json("--project", "beta", "ledger", "create", name, *size)

        created = ledger("create", "events", "--max-size", "64MiB")
        report.check(
            "a ledger is created with its limit",
            created["name"] == "events" and created["max_mib"] == 64,
        )
        settled = session.wait(
            lambda: (
                (record := ledger("inspect", "events")).get("sequencer")
                and not record.get("previous")
                and record
            ),
            timeout=SETTLE_TIMEOUT,
            description="a sequencer for the ledger",
        )
        report.check(
            "the ledger's sequencer and replica are the daemon's worker",
            settled["replicas"] == [settled["sequencer"]],
        )

        appended = ledger("append", "events", "--lines", input="one\ntwo\nthree\n")
        report.check(
            "a batch of lines takes consecutive indexes",
            (appended["start"], appended["end"]) == (1, 3),
        )
        binary = bytes(range(256))
        result = subprocess.run(
            [
                str(args.capsid.resolve()),
                "--socket",
                str(session.socket_path),
                "--json",
                "ledger",
                "append",
                "events",
            ],
            input=binary,
            capture_output=True,
            timeout=90,
            check=True,
        )
        report.check(
            "binary data is one entry",
            json.loads(result.stdout)["start"] == 4,
        )
        read = entries()
        report.check(
            "a read returns each entry with its header",
            [entry["index"] for entry in read] == [1, 2, 3, 4]
            and [entry.get("data") for entry in read[:3]] == ["one", "two", "three"]
            and "data_base64" in read[3]
            and all(entry["kind"] == "data" for entry in read)
            and all(entry["writer"] == {"kind": "operator"} for entry in read),
        )
        report.check(
            "a read starts anywhere and stops at its limit",
            [entry["index"] for entry in entries("--from", 2, "--limit", 2)] == [2, 3],
        )

        follower = subprocess.Popen(
            [
                str(args.capsid.resolve()),
                "--socket",
                str(session.socket_path),
                "ledger",
                "read",
                "events",
                "--from",
                "5",
                "--follow",
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        report.defer(follower.kill)
        time.sleep(1)
        ledger("append", "events", "later")
        followed = follower.stdout.readline().strip()
        follower.kill()
        report.check(
            "a follower sees an entry appended after it started", followed == "later"
        )

        tail = ledger("tail", "events", "--linearizable")
        report.check(
            "tail names the next index and no holder",
            tail["next"] == 6 and tail["epoch"] == 0 and "holder" not in tail,
        )
        session.refused(
            "ledger",
            "append",
            "events",
            "late",
            "--expect-next",
            3,
            contains="next index is 6",
        )
        expected = ledger("append", "events", "on time", "--expect-next", 6)
        report.check("an append at the expected index goes in", expected["start"] == 6)

        request = "4a64bd21-35a8-4a3a-8f0c-4a1f5f0c2b11"
        first = ledger("append", "events", "once", "--request-id", request)
        again = ledger("append", "events", "once", "--request-id", request)
        session.refused(
            "ledger",
            "append",
            "events",
            "different",
            "--request-id",
            request,
            contains="request ID was used for another write",
        )
        report.check(
            "a retry with the same request ID is applied once",
            first == again and ledger("tail", "events")["next"] == 8,
        )

        claimed = ledger("claim", "events")
        session.refused(
            "ledger", "append", "events", "unfenced", contains="names its epoch"
        )
        fenced = ledger("append", "events", "fenced", "--epoch", claimed["epoch"])
        second = ledger("claim", "events")
        session.refused(
            "ledger",
            "append",
            "events",
            "stale",
            "--epoch",
            claimed["epoch"],
            contains="is stale",
        )
        holder = ledger("tail", "events")["holder"]
        released = ledger("release", "events", "--epoch", second["epoch"])
        session.refused(
            "ledger", "append", "events", "released", contains="claim it first"
        )
        report.check(
            "a claim fences writes until it is released",
            (claimed["epoch"], second["epoch"], released["epoch"]) == (1, 2, 3)
            and fenced["epoch"] == 1
            and holder["writer"] == {"kind": "operator"},
        )
        ledger("claim", "events")
        epoch = ledger("tail", "events")["epoch"]

        state = root / "state.bin"
        state.write_bytes(b"state through 8")
        stored = ledger(
            "snapshot", "put", "events", "--index", 8, state, "--epoch", epoch
        )
        session.refused(
            "ledger",
            "trim",
            "events",
            "--through",
            9,
            "--epoch",
            epoch,
            contains="snapshot",
        )
        trimmed = ledger("trim", "events", "--through", 8, "--epoch", epoch)
        below = entries()
        fetched = root / "fetched.bin"
        session.command("ledger", "snapshot", "get", "events", "-o", fetched)
        report.check(
            "a snapshot lets the ledger trim, and a read from below names it",
            stored["index"] == 8
            and trimmed["first"] == 9
            and below[0]["snapshot"]["index"] == 8
            and below[1]["index"] == 9
            and fetched.read_bytes() == b"state through 8",
        )

        session.refused(
            "--project", "beta", "ledger", "inspect", "events", contains="not found"
        )
        report.check("another project cannot see the ledger", True)

        def appended(*argv, input=None):
            return session.execute(
                "--project",
                "beta",
                "ledger",
                "append",
                *argv,
                expected=None,
                timeout=90,
                input=input,
            )

        # Four appends at once against a rate of two a second.
        racing = [
            subprocess.Popen(
                [
                    str(session.capsid),
                    "--socket",
                    str(session.socket_path),
                    "--project",
                    "beta",
                    "ledger",
                    "append",
                    "other",
                    f"race-{number}",
                ],
                stderr=subprocess.PIPE,
                text=True,
            )
            for number in range(4)
        ]
        refusals = [process.communicate(timeout=90)[1] for process in racing]
        report.check(
            "appends past the profile's rate are refused",
            any("appends a second" in refusal for refusal in refusals),
        )

        piece = "x" * (600 * 1024)
        first_piece = appended("small", input=piece)
        second_piece = appended("small", input=piece)
        report.check(
            "a ledger past its max_mib refuses appends",
            first_piece.returncode == 0
            and second_piece.returncode != 0
            and "snapshot and trim to make room" in second_piece.stderr,
        )
        full = session.wait(
            lambda: "ledger_mib quota" in appended("other", "more").stderr,
            timeout=30,
            description="the project's ledger_mib quota to refuse appends",
        )
        report.check(
            "a project past its ledger_mib quota refuses appends while reads go on",
            full
            and session.command(
                "--project", "beta", "ledger", "read", "other", "--limit", 1
            ).strip()
            != "",
        )

        def metered():
            totals = {
                total["meter"]: total["milli"]
                for total in session.json("--project", "beta", "usage")
            }
            return (
                totals
                if totals.get("ledger_appends", 0) >= 3000
                and totals.get("ledger_append_mib", 0) > 0
                and totals.get("ledger_mib_seconds", 0) > 0
                else None
            )

        report["meters"] = session.wait(
            metered, timeout=150, description="the ledger meters in capsid usage"
        )
        report.check("appends and what ledgers store are metered", True)

        removed = ledger("rm", "events")
        listed = ledger("ls")
        report.check(
            "a removed ledger leaves the list",
            removed["name"] == "events"
            and not any(
                entry["name"] == "events" and entry["state"] == "active"
                for entry in listed
            ),
        )
        report.succeed()


def cluster_suite(args):
    with suite(args, "clc") as report:
        root, output = report.root, report.directory
        state = root / "state"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            output,
            args.assets.resolve(),
        )
        cluster = Cluster(report, session, 3, cpus=None)

        def ledger(*argv):
            return session.json("ledger", *argv, timeout=90)

        @report.defer
        def diagnose():
            if report.passed or session.daemon is None or session.daemon.poll():
                return
            for key, argv in (
                ("ledger", ("--json", "ledger", "inspect", "events")),
                ("nodes", ("cluster", "nodes")),
            ):
                result = session.execute(*argv, expected=None)
                report[key] = result.stdout + result.stderr

        session.start()
        session.command("cluster", "init", "--endpoint", free_endpoint())
        nodes = [cluster.join(index) for index in range(3)]
        labels = {
            node: [f"zone={zone}"] for node, zone in zip(nodes, ZONES, strict=True)
        }
        for index, node in enumerate(nodes):
            cluster.start(index, labels[node])
        # The controller's own worker has no ingress that the others reach,
        # so it drains, and keeps no replica.
        controller = next(
            node["id"]
            for node in session.json("cluster", "nodes")
            if node["id"] not in nodes
        )
        session.command("cluster", "drain", controller, "--timeout", "1s", "-d")

        ledger("create", "events", "--spread", "zone")

        def settled(expected=None):
            record = ledger("inspect", "events")
            ready = (
                record.get("sequencer")
                and not record.get("previous")
                and not record.get("waiting")
                and (expected is None or expected(record))
            )
            return record if ready else None

        first = session.wait(
            lambda: settled(lambda record: sorted(record["replicas"]) == sorted(nodes)),
            timeout=120,
            description="replicas on the three workers",
        )
        report.check(
            "the replicas land in three zones, one each",
            sorted(first["replicas"]) == sorted(nodes),
        )

        claimed = ledger("claim", "events")
        writer = Writer(session, claimed["epoch"])
        report.defer(writer.stop)
        session.wait(lambda: writer.count() >= 10, timeout=60)

        sequencer = first["sequencer"]
        killed = time.monotonic()
        killed_ms = time.time() * 1000
        cluster.kill(nodes.index(sequencer))
        moved = session.wait(
            lambda: settled(lambda record: record["sequencer"] != sequencer),
            timeout=60,
        )
        settled_seconds = time.monotonic() - killed
        resumed = writer.since(killed)
        report["failover"] = {
            "killed_ms": killed_ms,
            "moved_seconds": (moved["moved_at"] - killed_ms) / 1000,
            "settled_seconds": settled_seconds,
            "resumed_seconds": None if resumed is None else resumed - killed,
            "failed_appends": writer.unknown[:5],
        }
        report.check(
            "appends resume at a newer generation soon after the sequencer's worker is lost",
            resumed is not None
            and resumed - killed < FAILOVER_SECONDS
            and moved["generation"] > first["generation"]
            and sequencer not in moved["replicas"],
        )

        cluster.start(nodes.index(sequencer), labels[sequencer])
        back = session.wait(
            lambda: settled(lambda record: sequencer in record["replicas"]),
            timeout=120,
            description="the restarted worker back among the replicas",
        )
        count = writer.count()
        session.wait(lambda: writer.count() >= count + 5, timeout=60)
        # The restarted worker is then one of the two that remain, and the
        # next sequencer claims both.
        second = back["sequencer"]
        cluster.kill(nodes.index(second))
        again = session.wait(
            lambda: settled(lambda record: record["sequencer"] != second),
            timeout=60,
        )
        count = writer.count()
        session.wait(lambda: writer.count() >= count + 5, timeout=60)
        report.check(
            "with the restarted worker back, appends go on after the next sequencer is lost",
            again["generation"] > back["generation"],
        )

        cluster.start(nodes.index(second), labels[second])
        session.wait(
            lambda: settled(lambda record: second in record["replicas"]),
            timeout=120,
        )
        drained = next(node for node in again["replicas"] if node != again["sequencer"])
        session.command("cluster", "drain", drained, "--timeout", "300s", "-d")
        session.wait(
            lambda: (
                session.json("cluster", "drain-status", drained)["phase"] == "drained"
            ),
            timeout=120,
            description="a drain that waits for the ledger to move",
        )
        session.command("cluster", "resume", drained)
        sequencer = ledger("inspect", "events")["sequencer"]
        session.command("cluster", "drain", sequencer, "--timeout", "300s", "-d")
        session.wait(
            lambda: (
                session.json("cluster", "drain-status", sequencer)["phase"] == "drained"
            ),
            timeout=120,
            description="the sequencer's worker drained",
        )
        session.command("cluster", "resume", sequencer)
        count = writer.count()
        session.wait(lambda: writer.count() >= count + 5, timeout=60)

        newer = ledger("claim", "events")
        writer.stop()
        session.refused(
            "ledger",
            "append",
            "events",
            "late",
            "--epoch",
            claimed["epoch"],
            contains="is stale",
        )
        report.check(
            "a claim made before the failures still fences its old epoch",
            newer["epoch"] > claimed["epoch"],
        )

        # Without --limit, a read pages on to the ledger's end.
        page = session.command("--json", "ledger", "read", "events", timeout=90)
        lines = [json.loads(line) for line in page.splitlines() if line.strip()]
        entries = [line for line in lines if "index" in line]
        written = [entry.get("data") for entry in entries if entry["kind"] == "data"]
        indexes = {entry.get("data"): entry["index"] for entry in entries}
        acknowledged = [data for data, _, _ in writer.acknowledged]
        report["acknowledged"] = len(acknowledged)
        report["unknown"] = len(writer.unknown)
        report.check(
            "every acknowledged append is in the ledger once, in the order acknowledged",
            all(written.count(data) == 1 for data in acknowledged)
            and [indexes[data] for data in acknowledged]
            == sorted(indexes[data] for data in acknowledged)
            and all(written.count(data) <= 1 for data, _ in writer.unknown),
        )
        report.check(
            "each entry's index is the one its append was told",
            all(indexes[data] == told for data, told, _ in writer.acknowledged),
        )
        check_fork(report, session, ledger, entries, newer["epoch"], output)
        marker = f"plain-{secrets.token_hex(8)}"
        session.command("ledger", "append", "events", marker, "--epoch", newer["epoch"])
        files = [
            path
            for worker in cluster.workers
            for path in (worker.root / "ledgers" / first["id"]).rglob("*")
            if path.is_file()
        ]
        found = [
            str(path.relative_to(root))
            for path in files
            if marker.encode() in path.read_bytes()
            or b"state through" in path.read_bytes()
        ]
        report["plain_files"] = found
        report.check(
            "no worker's files of the ledger hold an entry's or a snapshot's bytes",
            any(path.parent.name == "chunks" for path in files)
            and any(path.parent.name == "snapshots" for path in files)
            and not found,
        )
        ledger("rm", "events")
        report.succeed()


def read_all(session, name):
    """Every line of `ledger read NAME --json`: a snapshot line, then entries."""
    page = session.command("--json", "ledger", "read", name, timeout=90)
    return [json.loads(line) for line in page.splitlines() if line.strip()]


def check_fork(report, session, ledger, entries, epoch, output):
    """A snapshot below an index, then a fork at that index: the fork holds
    the snapshot and the same entries after it, then a release, takes a
    claim, and leaves `events` as it was."""
    snapshot_at = entries[len(entries) // 3]["index"]
    fork_at = entries[2 * len(entries) // 3]["index"]
    state = output / "fork-state.bin"
    state.write_bytes(b"state through %d" % snapshot_at)
    session.command(
        "ledger",
        "snapshot",
        "put",
        "events",
        "--index",
        snapshot_at,
        state,
        "--epoch",
        epoch,
    )
    before = ledger("tail", "events")
    ledger("fork", "events", "events-copy", "--at", fork_at)
    copied = read_all(session, "events-copy")
    snapshot = copied[0].get("snapshot", {})
    copy = [line for line in copied if "index" in line]
    expected = [
        (entry["index"], entry.get("data"))
        for entry in entries
        if snapshot_at < entry["index"] <= fork_at
    ]
    release = copy[-1] if copy else {}
    report["fork"] = {"snapshot": snapshot, "entries": len(copy), "last": release}
    report.check(
        "a fork at an index holds the snapshot below it and the same entries, then a release",
        snapshot.get("index") == snapshot_at
        and [(entry["index"], entry.get("data")) for entry in copy[:-1]] == expected
        and release.get("kind") == "release"
        and release.get("index") == fork_at + 1
        and release.get("writer", {}).get("kind") == "operator",
    )
    claimed = ledger("claim", "events-copy")
    fetched = output / "fork-fetched.bin"
    session.command("ledger", "snapshot", "get", "events-copy", "-o", fetched)
    after = ledger("tail", "events")
    report.check(
        "the fork takes a claim and serves the snapshot, and the source is unchanged",
        claimed["index"] == fork_at + 2
        and fetched.read_bytes() == state.read_bytes()
        and after["next"] == before["next"]
        and after["epoch"] == before["epoch"],
    )
    ledger("rm", "events-copy")


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument(
        "--cluster",
        action="store_true",
        help="run a controller and three workers, lose and drain the ledger's workers",
    )
    args = parser.parse_args()
    if args.cluster:
        cluster_suite(args)
    else:
        single(args)


if __name__ == "__main__":
    main()
