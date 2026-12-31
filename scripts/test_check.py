#!/usr/bin/env python3
"""Test the kv store of `examples/databases` with `capsid check sim`, which needs no VM.

The store keeps its promises under the faults of two seeds, while its replicas
are killed after a trim, while its holder is cut off and killed again and again,
and while its shards are split. Then each version in `planted_bugs.py`, which
has one mistake, has to give a violation.
"""

import concurrent.futures
import json
import os
import shutil
import subprocess

import planted_bugs
from acceptance_arguments import suite_parser
from acceptance_suite import suite
from host_prerequisites import tools
from repository import REPO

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
}


def main():
    args = suite_parser(__doc__, "capsid").parse_args()
    with suite(args, requires=lambda: tools("node", "pnpm")) as report:
        build = ["pnpm", "--filter", "@capsidjs/sdk", "build"]
        subprocess.run(build, cwd=REPO, check=True, capture_output=True, timeout=120)

        def check(name, bug, chosen, seeds):
            """Checks one version of the store with some seeds until one finds
            something, and answers the last verdict."""
            program = planted_bugs.write(report.root / name, bug)
            output = report.directory / name
            faults = ["--for", "90s"]
            if chosen:
                path = report.root / name / "steps.jsonl"
                path.write_text("".join(f"{json.dumps(step)}\n" for step in chosen))
                faults = ["--steps", path]
            ran = subprocess.run(
                [
                    *(args.capsid, "--json", "check", "sim", "--out", output),
                    *("--name", "kv", "--port", "8080", "--ledger", "kv"),
                    *("--seed", "1", "--seeds", str(seeds), *faults),
                    *("--", "node", "--experimental-strip-types", program),
                ],
                env={**os.environ, "KV_SNAPSHOT_EVERY": SNAPSHOT_EVERY},
                capture_output=True,
                text=True,
                timeout=TIMEOUT,
                check=False,
            )
            (output / "stderr.log").write_text(ran.stderr)
            assert ran.stdout, f"{name}: {ran.stderr[-2000:]}"
            (output / "report.json").write_text(ran.stdout)
            return json.loads(ran.stdout)["reports"][-1]["verdict"]

        versions = {
            "the-store-with-seeds": (None, None, 2),
            "the-store-with-kills": (None, KILLS, 1),
            "the-store-with-cuts": (None, CUTS, 1),
            "the-store-with-splits": (None, SPLITS, 1),
        }
        for bug in planted_bugs.BUGS:
            versions[bug.name] = (bug, FOUND_BY.get(bug.name), 5)
        with concurrent.futures.ThreadPoolExecutor(JOBS) as pool:
            checks = {
                name: pool.submit(check, name, *version)
                for name, version in versions.items()
            }
            verdicts = {name: check.result() for name, check in checks.items()}

        report["verdicts"] = verdicts
        for name, (bug, *_) in versions.items():
            expected = "violation" if bug else "pass"
            report.check(f"{name}: {expected}", verdicts[name] == expected)
            if verdicts[name] == expected:
                shutil.rmtree(report.directory / name)
        report.succeed()


if __name__ == "__main__":
    main()
