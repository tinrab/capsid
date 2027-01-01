#!/usr/bin/env python3
"""Test the kv store of `examples/databases` on VMs with `capsid check run`.

A controller and three workers run the store's three replicas and its ledger.
Clients use the store at every replica while each kind of fault hits it, while
its shards are split, while the ledger's sequencer can't reach one of its
replicas, and during an update. Every fault takes effect and ends, some
order of the clients' operations explains every answer, and the search index
that follows the store has all of it after each check. The store with a
mistake, which reads its memory without asking the ledger, has to give a
violation. When a worker is lost, the other replicas take over what its replica
held.
"""

import concurrent.futures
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
    {"kind": "kill", "target": "holder", "quiet_ms": 3000, "split_ms": 200},
    {"kind": "clock", "target": "holder", "offset_ms": -90_000, **LASTING},
    {"kind": "delay", "target": "1", "ms": 300, **LASTING},
    {"kind": "api_partition", "target": "holder", **LASTING},
    {"kind": "api_delay", "target": "2", "ms": 300, "split_ms": 1000, **LASTING},
    {"kind": "lost_answers", "target": "holder", "one_in": 2, **LASTING},
    {"kind": "take_claim", "quiet_ms": 3000, "duration_ms": 14_000},
    {"kind": "ledger_move", "quiet_ms": 3000},
    {"kind": "kill", "target": "follower", "quiet_ms": 3000},
    {"kind": "api_partition", "target": "follower", "split_ms": 2000, **LASTING},
]

# The claim passes on, and its new holder is killed.
MAJORITY_STEPS = [
    {"kind": "take_claim", "quiet_ms": 3000, "duration_ms": 14_000},
    {"kind": "kill", "target": "holder", "quiet_ms": 3000},
]

# Time for an update, and one step, which a check needs.
UPDATE_STEPS = [{"kind": "ledger_move", "quiet_ms": 120_000}]

# The faults of calls, which the workers count.
COUNTED = {
    *("partition", "delay", "api_partition", "api_delay"),
    *("lost_answers", "take_claim"),
}

# The store, from which this takes the lines that ask the ledger before a read.
MISTAKEN = [
    *("sh", "-c"),
    "sed -i '/await shard.barrier/d' /app/kv.ts"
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
                "ledger": ("ledger", "shards", "kv"),
            },
        )

        cluster.up(drain_controller=True)
        session.import_image(DATABASE_IMAGE, "database-examples")
        session.command("ledger", "create", "kv")
        session.command("network", "create", "store", "--service", "kv:8080")
        manifest = (REPO / "examples/databases/kv.toml").read_text()

        def deploy(text, snapshot_every=50):
            path = report.root / "kv.toml"
            environment = f'\n[environment]\nKV_SNAPSHOT_EVERY = "{snapshot_every}"\n'
            path.write_text(text + environment)
            session.command("deploy", path, timeout=300)

        def check(name, *options, expected=0):
            """Tests the store, and answers what the last run found."""
            checked = session.json(
                *("check", "run", "kv:8080", "--follower", "search:8080"),
                *("--out", output / name, *options),
                expected=expected,
                timeout=900,
            )
            return checked["reports"][-1]

        def with_steps(name, steps):
            path = report.root / f"{name}.jsonl"
            path.write_text("".join(f"{json.dumps(step)}\n" for step in steps))
            return check(name, "--steps", path)

        def settled():
            record = session.shard("kv")
            ready = (
                len(record.get("replicas", [])) == 3
                and not record.get("previous")
                and not record.get("waiting")
            )
            return record if ready else None

        deploy(manifest)
        session.command("deploy", REPO / "examples/databases/search.toml", timeout=300)
        session.wait(settled, timeout=120, description="three replicas of the ledger")
        checked = with_steps("every-kind", STEPS)
        taken = checked["steps"]
        report["steps"] = taken
        report.check(
            "the store and its index keep their promises under every kind of fault",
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
        # A fault of the store itself can cut the answer to a split.
        report.check(
            "a shard was split while a fault lasted",
            any(step["split"] == {} for step in taken if "split_ms" in step["asked"]),
        )
        moved = session.wait(settled, timeout=120, description="the moved ledger")

        # Two of its replicas are a majority.
        cut = next(node for node in moved["replicas"] if node != moved["sequencer"])
        session.command("fault", "ledger-replica", "kv", "--node", cut, "--for", "60s")
        checked = with_steps("two-replicas", MAJORITY_STEPS)
        report.check(
            "the store works while the sequencer can't reach one replica",
            checked["verdict"] == "pass",
        )

        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            checking = pool.submit(with_steps, "update", UPDATE_STEPS)
            deploy(manifest, snapshot_every=60)
            during = not checking.done()
            checked = checking.result()
        report.check(
            "the store keeps its promises during an update",
            during and checked["verdict"] == "pass",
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

        def holders():
            """The instances that are to hold the shards which take entries."""
            assignments = [
                entry["assignment"]
                for entry in session.json("ledger", "shards", "kv")
                if entry.get("assignment")
            ]
            return {assignment.get("holder") for assignment in assignments}

        def put(instance, key):
            url = f"http://localhost:8080/kv/{key}"
            curl = ("curl", "-s", "-m", "20", "-w", "%{http_code}", "-X", "PUT")
            sent = session.execute(
                "exec", instance, "--", *curl, "-d", "x", url, expected=None
            )
            return sent.stdout.endswith("200")

        instances = {
            entry["instance"]["id"]: entry["instance"]["worker"] for entry in replicas
        }
        lost = next(instance for instance in instances if instance in holders())
        other = next(instance for instance in instances if instance != lost)
        index = cluster.nodes.index(instances[lost])
        cluster.kill(index)
        session.wait(
            lambda: not {lost, None} & holders(),
            timeout=60,
            description="the lost replica's shards at others",
        )
        for key in ("a", "m", "z"):
            session.wait(
                lambda key=key: put(other, key),
                timeout=60,
                description="a write after a worker was lost",
            )
        report.check("other replicas take over the shards of a lost worker")
        cluster.start(index)

        argv = 'argv = ["node", "--experimental-strip-types", "/app/kv.ts"]'
        assert argv in manifest
        deploy(manifest.replace(argv, f"argv = {json.dumps(MISTAKEN)}"))
        checked = check(
            *("mistaken", "--seed", "1", "--seeds", "3", "--for", "90s"),
            expected=VIOLATION,
        )
        report["mistaken"] = checked["history"]
        report.check(
            "a store that reads its memory is found out",
            checked["verdict"] == "violation",
        )
        session.command("workload", "rm", "search")
        session.command("workload", "rm", "kv")
        report.succeed()


if __name__ == "__main__":
    main()
