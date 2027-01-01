#!/usr/bin/env python3
"""Test the databases of `examples/databases` with `capsid check`, which needs no VM.

The kv store keeps its promises under the faults of two seeds, while its replicas
are killed after a trim, while its holder is cut off and killed again and again,
and while its shards are split. The small store in Python keeps them while its
holder is cut off. The search index follows the kv store, and has all of it after
each run. The store without a leader keeps its promises too, also after a replica
lost its volume, and so does the booking service in Go, whose ledger nobody claims.
Then each version in `planted_bugs.py`, which has one mistake, has to give a
violation.
"""

import concurrent.futures
import json
import os
import shutil
import subprocess
import sys

import planted_bugs
from acceptance_arguments import suite_parser
from acceptance_suite import suite
from host_prerequisites import tools
from repository import REPO

from capsidpy.testing import Simulator

# How many checks run at once; each keeps more than one CPU busy.
JOBS = max(1, (os.cpu_count() or 1) // 3)

TIMEOUT = 600

# Snapshots after few writes, so that a trim follows them in a short run.
SNAPSHOT_EVERY = "50"


def steps(*actions):
    """Steps that follow each other closely."""
    return [{"quiet_ms": 1500, **action} for action in actions]


# Every replica starts again from a snapshot, four times. A trim keeps the
# entries of the last minute, so the first one waits for that long.
KILLS = steps(*({"kind": "kill", "target": str(n % 3)} for n in range(12)))
KILLS[0]["quiet_ms"] = 65_000

# The holder doesn't answer whoever forwarded a write, and then ends.
CUTS = steps(
    *(
        {"kind": "partition", "target": "holder", "duration_ms": 1000},
        {"kind": "kill", "target": "holder"},
    )
    * 10
)

# The holder doesn't answer whoever forwarded a write, for longer than they wait.
LONG_CUTS = steps(
    *({"kind": "partition", "target": "holder", "duration_ms": 4000},) * 6
)

# A shard is split while one replica hears late of everything.
SPLITS = steps(
    *(
        {
            "kind": "api_delay",
            "target": target,
            "ms": 700,
            "duration_ms": 3000,
            "split_ms": 1000,
        }
        for target in ("0", "1", "2", "holder") * 3
    )
)

# The holder doesn't hear that its writes were done.
LOST = steps(
    *({"kind": "lost_answers", "target": "holder", "one_in": 3, "duration_ms": 3000},)
    * 8
)

# The search index ends while it reads.
INDEX_KILLS = steps(*({"kind": "kill", "target": "follower"},) * 10)

# The search index hears of a split and of the writes around it at once.
INDEX_CUTS = steps(
    *(
        {
            "kind": "api_partition",
            "target": "follower",
            "duration_ms": 4000,
            "split_ms": 2000,
        },
    )
    * 6
)

# Each time, one replica has a few writes to the store without a leader before the
# others, and answers at once: what it sent them during the delay is still late.
DELAYS = [
    {
        "quiet_ms": 300,
        "kind": "delay",
        "target": str(n % 3),
        "ms": 380,
        "duration_ms": 1000,
    }
    for n in range(60)
]

# One replica misses writes, and then another one loses them.
LOSSES = steps(
    *(
        step
        for n in range(6)
        for step in (
            {"kind": "partition", "target": str(n % 3), "duration_ms": 3000},
            {"kind": "lose_volumes", "target": str((n + 1) % 3)},
        )
    )
)

# What finds a mistake; the faults of a few seeds find the others.
FOUND_BY = {
    "a-retry-is-a-new-request": LOST,
    "says-nothing-was-done": LOST,
    "reads-a-shard-that-ended": SPLITS,
    "copies-a-shard-before-its-end": SPLITS,
    "leaves-the-idempotency-keys-behind": SPLITS,
    "applies-the-end-of-a-snapshot-again": KILLS,
    "a-snapshot-claims-more-than-it-has": KILLS,
    "ignores-the-snapshot-behind-a-trim": KILLS,
    "forwards-a-write-again": CUTS,
    "a-write-that-may-have-happened-is-refused": LONG_CUTS,
    "the-position-before-the-entries": INDEX_KILLS,
    "reads-the-halves-before-the-whole": INDEX_CUTS,
    "a-read-leaves-the-older-copy": DELAYS,
    "answers-from-an-empty-disk": LOSSES,
}

# The search index beside the store, as a process of this machine.
INDEX = """
name = "search"
kind = "service"
image = "sim"
restart = "on_failure"
egress = "none"
argv = {argv}
environment = {{ SEARCH_LEDGER = "kv" }}
ledgers = [{{ name = "kv", access = "read", reader = "search" }}]
"""


def main():
    args = suite_parser(__doc__, "capsid").parse_args()
    with suite(args, requires=lambda: tools("node", "pnpm", "go")) as report:
        build = ["pnpm", "--filter", "@capsidjs/sdk", "build"]
        subprocess.run(build, cwd=REPO, check=True, capture_output=True, timeout=120)

        def store(name, bug):
            """The command of one version of the store."""
            return [
                *("env", f"KV_SNAPSHOT_EVERY={SNAPSHOT_EVERY}"),
                *("node", "--experimental-strip-types"),
                planted_bugs.write(report.root / name, bug),
            ]

        def check(name, chosen, seeds, *command, program=()):
            """Runs a check with some seeds until one finds something, and
            answers the last verdict."""
            output = report.directory / name
            faults = ["--for", "90s"]
            if chosen:
                path = report.root / name / "steps.jsonl"
                path.write_text("".join(f"{json.dumps(step)}\n" for step in chosen))
                faults = ["--steps", path]
            options = ["--out", output, "--seed", "1", "--seeds", str(seeds)]
            ran = subprocess.run(
                [args.capsid, "--json", *command, *options, *faults, *program],
                capture_output=True,
                text=True,
                timeout=TIMEOUT,
                check=False,
            )
            (output / "stderr.log").write_text(ran.stderr)
            assert ran.stdout, f"{name}: {ran.stderr[-2000:]}"
            (output / "report.json").write_text(ran.stdout)
            return json.loads(ran.stdout)["reports"][-1]["verdict"]

        def check_store(name, bug, chosen, seeds):
            simulated = ("--name", "kv", "--port", "8080", "--ledger", "kv")
            program = ["--", *store(name, bug)]
            return check(
                name, chosen, seeds, "check", "sim", *simulated, program=program
            )

        def check_small(name, bug, chosen, seeds):
            """Checks one version of the small store in Python."""
            program = planted_bugs.write_python(report.root / name, "store.py", bug)
            simulated = ("--name", "store", "--port", "8080", "--ledger", "store")
            return check(
                *(name, chosen, seeds, "check", "sim", *simulated),
                program=["--", sys.executable, program],
            )

        def check_index(name, bug, chosen, seeds):
            """Checks one version of the search index beside the store."""
            index = planted_bugs.write_python(report.root / name, "search.py", bug)
            file = report.root / name / "index/index.sqlite"
            argv = ["env", f"SEARCH_FILE={file}", sys.executable, str(index)]
            manifest = report.root / name / "search.toml"
            manifest.write_text(INDEX.format(argv=json.dumps(argv)))
            with Simulator(
                ["kv"],
                replicas=3,
                name="kv",
                binary=args.capsid,
                program=store(name, None),
                port=8080,
            ) as sim:
                sim.cli.json("deploy", manifest)
                return check(
                    *(name, chosen, seeds, "--socket", sim.cli.socket),
                    *("check", "run", "kv:8080", "--follower", "search:8080"),
                )

        def check_quorum(name, bug, chosen, seeds):
            """Checks one version of the store without a leader."""
            program = planted_bugs.write_python(report.root / name, "quorum.py", bug)
            volume = report.root / name / "volume"
            volume.mkdir()
            simulated = ("--name", "quorum", "--port", "8080", "--volume", volume)
            return check(
                *(name, chosen, seeds, "check", "sim", *simulated),
                program=["--", sys.executable, program],
            )

        def check_booking(name, _bug, chosen, seeds):
            """Checks the booking service, which is a program in Go."""
            (report.root / name).mkdir()
            program = report.root / name / "booking"
            subprocess.run(
                ["go", "build", "-o", program, "."],
                cwd=planted_bugs.EXAMPLES / "booking",
                check=True,
                capture_output=True,
                timeout=120,
            )
            simulated = ("--name", "booking", "--port", "8080", "--ledger", "booking")
            return check(
                *(name, chosen, seeds, "check", "sim", *simulated),
                program=["--", "env", "BOOKING_CHECK=1", program],
            )

        versions = {
            "the-store-with-seeds": (check_store, None, None, 2),
            "the-store-with-kills": (check_store, None, KILLS, 1),
            "the-store-with-cuts": (check_store, None, CUTS, 1),
            "the-store-with-splits": (check_store, None, SPLITS, 1),
            "the-small-store-with-seeds": (check_small, None, None, 2),
            "the-small-store-with-cuts": (check_small, None, LONG_CUTS, 1),
            "the-index-with-seeds": (check_index, None, None, 1),
            "the-index-with-kills": (check_index, None, INDEX_KILLS, 1),
            "the-index-with-cuts": (check_index, None, INDEX_CUTS, 1),
            "the-bookings-with-seeds": (check_booking, None, None, 1),
            "the-quorum-with-seeds": (check_quorum, None, None, 2),
            "the-quorum-with-delays": (check_quorum, None, DELAYS, 1),
            "the-quorum-with-losses": (check_quorum, None, LOSSES, 1),
        }
        for run, bugs in (
            (check_store, planted_bugs.BUGS),
            (check_small, planted_bugs.SMALL_BUGS),
            (check_index, planted_bugs.SEARCH_BUGS),
            (check_quorum, planted_bugs.QUORUM_BUGS),
        ):
            for bug in bugs:
                versions[bug.name] = (run, bug, FOUND_BY.get(bug.name), 5)
        with concurrent.futures.ThreadPoolExecutor(JOBS) as pool:
            checks = {
                name: pool.submit(run, name, *version)
                for name, (run, *version) in versions.items()
            }
            verdicts = {name: check.result() for name, check in checks.items()}

        report["verdicts"] = verdicts
        for name, (_, bug, *_) in versions.items():
            expected = "violation" if bug else "pass"
            report.check(f"{name}: {expected}", verdicts[name] == expected)
            if verdicts[name] == expected:
                shutil.rmtree(report.directory / name)
        report.succeed()


if __name__ == "__main__":
    main()
