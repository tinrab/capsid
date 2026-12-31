#!/usr/bin/env python3
"""Drive the SDKs against `capsid sim`, which needs no VM.

Two replicas of a service share a ledger. The suite makes and refuses writes,
splits a shard, takes claims away, kills a holder, and stops one with a
handover, through
`capsidpy.Ledger`, `Replica`, and `SQLiteState`. A Node program does a part of it
with `@capsidjs/sdk/guest`, on a simulator of its own.
"""

import contextlib
import json
import os
import sqlite3
import subprocess
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from host_prerequisites import tools
from repository import REPO

import capsidpy
from capsidpy.testing import Simulator

TIMEOUT = 20

PACKAGES = REPO / "sdk/typescript"

DRIVER = """
import { NotHolder } from '__PACKAGES__/sdk/dist/guest/index.js';
import { Simulator } from '__PACKAGES__/testing/dist/index.js';

class Total {
  index = 0;
  total = 0;
  applied() {
    return this.index;
  }
  apply(entries) {
    for (const entry of entries) {
      this.total += Number(entry.data);
    }
    this.index = entries.at(-1).index;
  }
  snapshot() {
    return Buffer.from(String(this.total));
  }
  restore(snapshot) {
    this.total = Number(snapshot.data);
    this.index = snapshot.index;
  }
}

async function until(what) {
  for (let seen; ; ) {
    if ((seen = await what())) {
      return seen;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

async function split(ledger) {
  await ledger.claim();
  const shards = await ledger.createSuccessors(['a-m', 'n-z']);
  const [left, right] = shards.map(({ shard }) => shard);
  const { epoch } = await ledger.shard(left).claim();
  await ledger.shard(right).claim();
  const early = await ledger.appendAll([{ shard: left, data: 'early', epoch }]);
  await ledger.end({ successors: [left, right] });
  const [first, second, third] = await ledger.appendAll([
    { shard: left, data: 'one', expectNext: 2, epoch },
    { shard: right, data: 'two', expectNext: 9, epoch },
    { shard: right, data: 'three', epoch },
  ]);
  const reads = await ledger.readShards(new Map([[0, 1], [left, 1], [right, 1]]));
  const entries = reads.flatMap(({ page }) => page?.entries ?? []);
  return [
    early[0].failure.details.cause,
    first.appended.index,
    second.failure.details.cause,
    third.after,
    entries.filter(({ kind }) => kind === 'data').map(({ data }) => String(data)),
    reads.find(({ shard }) => shard === 0).page.ended.successors.length,
    (await ledger.shards()).shards.map(({ note }) => note ?? null),
  ];
}

const seen = {};
const sim = await Simulator.start({ ledgers: ['total', 'split'], replicas: 2 });
const options = { interval: 0.05, snapshotEvery: 5 };
const replicas = [];
for (const ordinal of [0, 1]) {
  const guest = await sim.guest(ordinal);
  if (ordinal === 0) {
    seen.split = await split(guest.ledger('split'));
  }
  replicas.push(await guest.replica('total', new Total(), options).start());
}
const holder = await until(() => replicas.find((replica) => replica.holding));
const other = replicas.find((replica) => replica !== holder);
let index = 0;
for (let value = 1; value <= 10; value += 1) {
  index = await holder.propose(String(value));
}
await other.waitFor(index);
seen.total = other.state.total;
seen.refused = await other.propose('1').catch((error) => error instanceof NotHolder);
const { snapshot } = await until(async () => {
  const tail = await other.ledger.tail();
  return tail.snapshot && tail;
});
const { data } = await other.ledger.snapshot(snapshot.index);
seen.snapshot = Number(data) >= 1 + 2 + 3 + 4;
holder.closed = true;
await sim.kill(replicas.indexOf(holder));
await until(() => other.holding);
await other.propose('45');
seen.after = other.state.total;
await other.close();
await sim.close();
console.log(JSON.stringify(seen));
process.exit();
"""


def until(what, timeout=TIMEOUT):
    deadline = time.monotonic() + timeout
    while not (seen := what()):
        assert time.monotonic() < deadline, "it didn't happen in time"
        time.sleep(0.02)
    return seen


def refused(write):
    try:
        write()
    except capsidpy.Conflict as error:
        return error.details
    raise AssertionError("the write was taken")


class Total:
    """The sum of the entries, kept in memory."""

    def __init__(self):
        self.index = self.total = 0

    def applied(self):
        return self.index

    def apply(self, entries):
        self.total += sum(int(entry.data) for entry in entries if entry.data)
        self.index = entries[-1].index

    def snapshot(self):
        return str(self.total).encode()

    def restore(self, snapshot):
        self.index, self.total = snapshot.index, int(snapshot.data)


def check_ledger(report, sim):
    first = capsidpy.Ledger("log", client=sim.guest(0))
    second = capsidpy.Ledger("log", client=sim.guest(1))
    request = "11111111-1111-4111-8111-111111111111"
    appended = first.append(b"a", expect_next=1, request_id=request)
    again = first.append(b"a", expect_next=1, request_id=request)
    report.check("a retry gets the first answer", appended == again)
    page = second.read()
    report.check(
        "another replica reads the entry",
        [entry.data for entry in page.entries] == [b"a"] and page.next == 2,
    )

    first.claim()
    causes = [
        refused(lambda: second.append(b"b")),
        refused(lambda: first.append(b"b", expect_next=1)),
    ]
    sim.cli.json("ledger", "claim", "log")
    causes.append(refused(lambda: first.append(b"b")))
    sim.cli.json("ledger", "release", "log", "--epoch", causes[-1]["epoch"])
    causes.append(refused(lambda: first.append(b"b")))
    report["refused"] = causes
    report.check(
        "a refused write says why",
        [details["cause"] for details in causes]
        == ["not_holder", "expect_next", "not_holder", "released"]
        and all(details["done"] == "no" for details in causes),
    )


def check_shards(report, sim):
    """Splits a shard in two, and reads and writes both at once."""
    first = capsidpy.Ledger("split", client=sim.guest(0))
    other = capsidpy.Ledger("split", client=sim.guest(1))
    before = other.shards()
    first.claim(data="10.0.0.1:7000")
    first.append(b"before")
    holder = other.tail().holder

    created = first.create_successors(["a-m", "n-z"])
    left, right = (first.shard(shard.shard) for shard in created)
    left.claim()
    early = refused(lambda: left.append(b"early"))
    first.end([left.number, right.number])
    late = refused(lambda: first.append(b"late"))
    left.append(b"a")

    path = [entry.data for entry in other.follow() if entry.kind == "data"]
    end = other.read().ended
    writes = first.append_all(
        [
            capsidpy.AppendTo(left.number, b"b", epoch=left.epoch),
            capsidpy.AppendTo(right.number, b"n", expect_next=9),
            capsidpy.AppendTo(right.number, b"o"),
        ]
    )
    reads = other.read_shards({shard: 1 for shard in end.successors})
    tails = other.tails([0, *end.successors, 99])
    changed = other.shards(after=before.version, wait=5)
    report["shards"] = {
        "refused": [early, late],
        "writes": repr(writes),
        "tails": repr(tails),
        "changed": repr(changed),
    }
    report.check(
        "a holder says where it listens", holder and holder["data"] == "10.0.0.1:7000"
    )
    report.check(
        "a shard takes entries once its parent ended, which takes no more",
        [early["cause"], late["cause"]] == ["parent", "ended"] and path == [b"before"],
    )
    report.check(
        "entries for several shards are written in each one's order",
        writes[0].appended is not None
        and writes[1].failure.details["cause"] == "expect_next"
        and writes[2].after == writes[1].append,
    )
    report.check(
        "one request reads several shards",
        [
            entry.data
            for read in reads
            for entry in read.page.entries
            if entry.kind == "data"
        ]
        == [b"a", b"b"]
        and [tail.tail is not None for tail in tails] == [True, True, True, False],
    )
    report.check(
        "the list has what changed",
        {shard.note for shard in changed.shards} >= {"a-m", "n-z"},
    )


def check_faults(report, sim):
    """Appends while a replica's calls are cut, and while their answers are lost."""
    ledger = capsidpy.Ledger("cut", client=sim.guest(1))

    def during(*fault):
        created = sim.cli.json("fault", *fault, "--for", "2s")
        # The replica's worker has it a moment later.
        until(
            lambda: (
                ledger.append(b"faulty")
                and sim.cli.json("fault", "inspect", created["id"]).get("effects")
            )
        )
        return created["id"]

    during("partition", "--between", "workload/app/1", "--and", "capsid/api")
    during("lost-answers", "workload/app/1", "--one-in", 2)
    written = ledger.tail().next - 1
    entries = ledger.read(limit=written).entries
    report["during_faults"] = written
    report.check(
        "appends that a fault cut or whose answers it lost are made once",
        [entry.data for entry in entries] == [b"faulty"] * written,
    )


def check_replica(report, sim):
    replicas = [
        capsidpy.Replica(
            capsidpy.Ledger("total", client=sim.guest(ordinal)), Total(), interval=0.05
        ).start()
        for ordinal in range(2)
    ]
    try:
        holder = until(lambda: next((r for r in replicas if r.holding), None))
        other = next(replica for replica in replicas if replica is not holder)
        for value in range(1, 11):
            index = holder.propose(str(value))
        other.wait_for(index)
        report.check(
            "a replica without the claim has the holder's writes",
            other.state.total == 55 and not other.holding,
        )
        with contextlib.suppress(capsidpy.NotHolder):
            other.propose(b"1")
            raise AssertionError("two replicas wrote")

        # Its program ends with the sandbox.
        holder.closed.set()
        sim.kill(replicas.index(holder))
        until(lambda: other.holding)
        other.propose(b"45")
        report.check("a killed holder's claim passes on", other.state.total == 100)
    finally:
        for replica in replicas:
            replica.close()


def check_sqlite(report, sim):
    ledgers = [capsidpy.Ledger("sql", client=sim.guest(n)) for n in range(2)]
    states = [capsidpy.SQLiteState(str(report.root / f"{n}.sqlite")) for n in range(2)]
    holder = capsidpy.Replica(ledgers[0], states[0], interval=0.05)
    follower = capsidpy.Replica(ledgers[1], states[1], claim=False)
    with holder, follower:
        until(lambda: holder.holding)
        with states[0].transaction(holder) as write:
            write.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body BLOB)")

        # More pages than SQLite keeps in memory go to the log at once, and stay
        # there after the rollback.
        with (
            contextlib.suppress(ZeroDivisionError),
            states[0].transaction(holder) as write,
        ):
            write.execute("PRAGMA cache_size=2")
            write.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n"
                " WHERE i < 300) INSERT INTO t SELECT i, zeroblob(3000) FROM n"
            )
            raise ZeroDivisionError
        with states[0].transaction(holder) as write:
            write.execute("INSERT INTO t VALUES (1, 'kept')")

        # Another reader keeps the checkpoint from finishing.
        states[0].query("PRAGMA busy_timeout=50")
        reader = sqlite3.connect(states[0].path, autocommit=True)
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM t").fetchone()
        with states[0].transaction(holder) as write:
            write.execute("INSERT INTO t VALUES (2, 'too')")
        reader.close()
        with states[0].transaction(holder) as write:
            write.execute("INSERT INTO t VALUES (3, 'last')")

        follower.wait_for(write.index)
        rows = [state.query("SELECT id, body FROM t ORDER BY id") for state in states]
        intact = [state.query("PRAGMA integrity_check") for state in states]
        report["databases"] = [rows, intact]
        report.check(
            "a database's copy has what was committed and nothing else",
            rows == [[(1, "kept"), (2, "too"), (3, "last")]] * 2
            and intact == [[("ok",)]] * 2,
        )


def check_handover(report, sim):
    """Stops both replicas, so it comes last."""
    ledger = capsidpy.Ledger("total", client=sim.guest(0))
    replica = capsidpy.Replica(ledger, Total(), interval=0.05).start()
    until(lambda: replica.holding)
    started = time.monotonic()
    other = threading.Thread(target=capsidpy.handed_over, args=(sim.guest(1),))
    scaled = threading.Thread(
        target=sim.cli.json, args=("scale", "app", "--replicas", 0)
    )
    scaled.start()
    events = capsidpy.lifecycle(client=sim.guest(1))
    report.check("a replica hears that it stops", next(events)["kind"] == "stopping")
    other.start()
    until(lambda: not replica.holding)
    replica.close()
    scaled.join(TIMEOUT)
    tail = sim.cli.json("ledger", "tail", "total")
    report.check(
        "a replica that handed over stops at once, without its claim",
        time.monotonic() - started < 8 and "holder" not in tail,
    )


def check_typescript(report, args):
    build = ["pnpm", "--filter", "@capsidjs/testing...", "build"]
    subprocess.run(build, cwd=REPO, check=True, capture_output=True, timeout=120)
    driver = report.root / "driver.mjs"
    driver.write_text(DRIVER.replace("__PACKAGES__", str(PACKAGES)))
    ran = subprocess.run(
        ["node", driver],
        env={**os.environ, "CAPSID": str(args.capsid)},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    (report.directory / "driver.log").write_text(ran.stdout + ran.stderr)
    assert ran.returncode == 0, ran.stderr[-4000:]
    seen = json.loads(ran.stdout.splitlines()[-1])
    report["typescript"] = seen
    report.check(
        "a program in TypeScript splits a shard",
        seen.pop("split")
        == ["parent", 2, "expect_next", 1, ["one"], 2, [None, "a-m", "n-z"]],
    )
    report.check(
        "replicas in TypeScript follow, store a snapshot, and take a claim over",
        seen == {"total": 55, "refused": True, "snapshot": True, "after": 100},
    )


def main():
    args = suite_parser(__doc__, "capsid").parse_args()
    with suite(args, requires=lambda: tools("node", "pnpm")) as report:
        started = time.monotonic()
        sim = Simulator(
            ledgers=["log", "split", "cut", "total", "sql"],
            replicas=2,
            binary=str(args.capsid),
        )
        report.defer(sim.close)
        report["started_s"] = round(time.monotonic() - started, 2)
        check_ledger(report, sim)
        check_shards(report, sim)
        check_faults(report, sim)
        check_sqlite(report, sim)
        check_replica(report, sim)
        check_handover(report, sim)
        check_typescript(report, args)
        report.succeed()


if __name__ == "__main__":
    main()
