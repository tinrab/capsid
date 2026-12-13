#!/usr/bin/env python3
"""Ledgers on workers, driven through `capsid ledger` as the operator.

The suite starts one daemon, creates a ledger, and waits until its sequencer
settles on the daemon's worker. It then checks the data path that writes go
through: a batch of entries, binary data, reads that start anywhere and follow
the ledger as it grows, `tail`, `expect_next`, a retry with the same request
ID, claims and epochs that fence writes, release, a snapshot that lets the
ledger trim, a read from below the trim point, another project that cannot see
the ledger, and removal.
"""

import json
import subprocess
import time

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession

# How long a new ledger may take to get a sequencer that serves.
SETTLE_TIMEOUT = 60


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "cl") as report:
        root = report.root
        session = CliSession(
            args.capsid.resolve(),
            root,
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()

        def ledger(*argv, input=None):
            return session.json("ledger", *argv, input=input, timeout=90)

        def entries(*argv):
            output = session.command("--json", "ledger", "read", "events", *argv)
            return [json.loads(line) for line in output.splitlines() if line.strip()]

        created = ledger("create", "events", "--max-mib", 64)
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
        report.check("a follower sees an entry appended after it started", followed == "later")

        tail = ledger("tail", "events", "--linearizable")
        report.check(
            "tail names the next index and no holder",
            tail["next"] == 6 and tail["epoch"] == 0 and "holder" not in tail,
        )
        session.refused(
            "ledger", "append", "events", "late", "--expect-next", 3, contains="next index is 6"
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
            "ledger", "trim", "events", "--through", 9, "--epoch", epoch, contains="snapshot"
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

        session.command("project", "create", "beta")
        session.refused(
            "--project", "beta", "ledger", "inspect", "events", contains="not found"
        )
        report.check("another project cannot see the ledger", True)

        removed = ledger("rm", "events")
        listed = ledger("ls")
        report.check(
            "a removed ledger leaves the list",
            removed["name"] == "events" and not any(
                entry["name"] == "events" and entry["state"] == "active"
                for entry in listed
            ),
        )
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
