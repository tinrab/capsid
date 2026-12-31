#!/usr/bin/env python3
"""Test the kv store of `examples/databases` on VMs with `capsid check run`.

A controller and three workers run the store's three replicas and its ledger.
Clients use the store at every replica while each kind of fault hits it, and
while the ledger's sequencer can't reach one of its replicas. Every fault takes
effect and ends, and some order of the clients' operations explains every
answer. The store with a mistake, which reads its memory without asking the
ledger, has to give a violation.
"""

import json

from acceptance_arguments import DATABASE_IMAGE, suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster
from repository import REPO

LASTING = {"quiet_ms": 3000, "duration_ms": 6000}

STEPS = [
    {"kind": "partition", "target": "0", **LASTING},
    {"kind": "pause", "target": "holder", **LASTING},
    {"kind": "kill", "target": "holder", "quiet_ms": 3000},
    {"kind": "clock", "target": "holder", "offset_ms": -90_000, **LASTING},
    {"kind": "delay", "target": "1", "ms": 300, **LASTING},
    {"kind": "api_partition", "target": "holder", **LASTING},
    {"kind": "api_delay", "target": "2", "ms": 300, **LASTING},
    {"kind": "lost_answers", "target": "holder", "one_in": 2, **LASTING},
    {"kind": "take_claim", **LASTING},
    {"kind": "ledger_move", "quiet_ms": 3000},
]

# The faults of calls, which the workers count.
COUNTED = {
    *("partition", "delay", "api_partition", "api_delay"),
    *("lost_answers", "take_claim"),
}

# The store, from which this takes the lines that ask the ledger before a read.
MISTAKEN = [
    *("sh", "-c"),
    "sed -i '/await (index === null/d' /app/kv.ts"
    " && exec node --experimental-strip-types /app/kv.ts",
]

VIOLATION = 20


def main():
    args = suite_parser(__doc__, "capsid", "assets").parse_args()
    with suite(args) as report:
        output = report.directory
        session = CliSession(args.capsid, report.state(), output, args.assets)
        cluster = Cluster(report, session, 3, cpus=None)

        report.diagnose(
            session,
            {
                "faults": ("fault", "ls"),
                "kv": ("workload", "inspect", "kv"),
                "ledger": ("ledger", "inspect", "kv"),
            },
        )

        cluster.up(drain_controller=True)
        session.import_image(DATABASE_IMAGE, "database-examples")
        session.command("ledger", "create", "kv")
        session.command(
            *("network", "create", "store"),
            *("--service", "kv:8080", "--ordinals", "kv=3", "--holder", "kv=kv"),
        )
        manifest = (REPO / "examples/databases/kv.toml").read_text()
        environment = '\n[environment]\nKV_SNAPSHOT_EVERY = "50"\n'

        def deploy(text):
            path = report.root / "kv.toml"
            path.write_text(text + environment)
            session.command("deploy", path)

        def check(name, *options, expected=0):
            """Tests the store, and answers what the last run found."""
            checked = session.json(
                *("check", "run", "kv:8080", "--out", output / name, *options),
                expected=expected,
                timeout=900,
            )
            return checked["reports"][-1]

        def settled():
            record = session.json("ledger", "inspect", "kv")
            ready = (
                len(record.get("replicas", [])) == 3
                and not record.get("previous")
                and not record.get("waiting")
            )
            return record if ready else None

        deploy(manifest)
        before = session.wait(
            settled, timeout=120, description="three replicas of the ledger"
        )
        steps = report.root / "steps.jsonl"
        steps.write_text("".join(f"{json.dumps(step)}\n" for step in STEPS))
        checked = check("every-kind", "--steps", steps)
        taken = checked["steps"]
        report["steps"] = taken
        report.check(
            "the store keeps its promises under every kind of fault",
            checked["verdict"] == "pass",
        )
        report.check(
            "every fault took effect",
            len(taken) == len(STEPS)
            and not any(step.get("refused") for step in taken)
            and all(
                step["effects"] > 0
                for step in taken
                if step["asked"]["kind"] in COUNTED
            ),
        )
        moved = session.wait(settled, timeout=120, description="the moved ledger")
        report.check(
            "a ledger move gives the ledger another sequencer",
            moved["generation"] > before["generation"],
        )

        # Two of its replicas are a majority.
        cut = next(node for node in moved["replicas"] if node != moved["sequencer"])
        session.command("fault", "ledger-replica", "kv", "--node", cut, "--for", "60s")
        checked = check("two-replicas", "--for", "45s")
        report.check(
            "the store works while the sequencer can't reach one replica",
            checked["verdict"] == "pass",
        )

        def ended():
            faults = session.json("fault", "ls")
            return all(fault["state"]["kind"] == "ended" for fault in faults)

        replicas = session.json("workload", "inspect", "kv")["replicas"]
        report.check(
            "every fault ended and no instance keeps one",
            session.wait(ended, timeout=60, description="the faults' end")
            and not any(entry["instance"].get("fault") for entry in replicas),
        )

        argv = 'argv = ["node", "--experimental-strip-types", "/app/kv.ts"]'
        assert argv in manifest
        deploy(manifest.replace(argv, f"argv = {json.dumps(MISTAKEN)}"))
        checked = check(
            "mistaken", "--seed", "1", "--seeds", "3", "--for", "1m", expected=VIOLATION
        )
        report["mistaken"] = checked["history"]
        report.check(
            "a store that reads its memory is found out",
            checked["verdict"] == "violation",
        )
        session.command("workload", "rm", "kv")
        report.succeed()


if __name__ == "__main__":
    main()
