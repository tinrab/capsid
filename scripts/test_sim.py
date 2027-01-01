#!/usr/bin/env python3
"""Drive the SDKs against `capsid sim`, which needs no VM.

Two replicas of a service share ledgers. The suite makes and refuses writes,
splits shards, takes claims away, kills a holder, and stops one that hands its
shards over, through `capsidpy.Ledger`, `Replica`, and `SQLiteState`. They share
the objects of a bucket. A Node program does a part of it with
`@capsidjs/sdk/guest`, on a simulator of its own.
"""

import contextlib
import json
import os
import queue
import sqlite3
import subprocess
import threading
import time

from acceptance_arguments import suite_parser
from acceptance_process import wait_until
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
  total;
  constructor(shard, parent) {
    this.total = shard.note === 'left' ? (parent?.total ?? 0) : 0;
  }
  applied() {
    return this.index;
  }
  apply(entries, index) {
    for (const entry of entries) {
      this.total += Number(entry.data);
    }
    this.index = index;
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
const make = (shard, parent) => new Total(shard, parent);
const replicas = [];
for (const ordinal of [0, 1]) {
  const guest = await sim.guest(ordinal);
  if (ordinal === 0) {
    seen.split = await split(guest.ledger('split'));
  }
  const options = { data: `replica ${ordinal}`, snapshotEvery: 5 };
  replicas.push(await guest.replica('total', make, options).start());
}
const holder = await until(() => replicas.find((replica) => replica.shard(0)?.holding));
const other = replicas.find((replica) => replica !== holder);
const [held, followed] = await until(() => {
  const shards = [holder.shard(0), other.shard(0)];
  return shards.every((shard) => shard?.ready) && shards;
});
let index = 0;
for (let value = 1; value <= 10; value += 1) {
  index = await held.propose(String(value));
}
await followed.waitFor(index);
seen.total = followed.state.total;
seen.refused = await followed
  .propose('1')
  .catch((error) => error instanceof NotHolder && error.holder?.data);
seen.holder = `replica ${replicas.indexOf(holder)}`;
const { snapshot } = await until(async () => {
  const tail = await followed.ledger.tail();
  return tail.snapshot && tail;
});
const { data } = await followed.ledger.snapshot(snapshot.index);
seen.snapshot = Number(data) >= 1 + 2 + 3 + 4;
const [left, right] = await holder.split(held, ['left', 'right']);
await left.propose('5');
await right.propose('7');
seen.ended = held.ended?.successors.length;
await sim.kill(replicas.indexOf(holder));
await holder.close().catch(() => {});
await until(() => other.shard(left.number)?.holding && other.shard(right.number)?.holding);
seen.after = [];
for (const { number } of [left, right]) {
  const shard = other.shard(number);
  await shard.waitFor(await shard.propose('30'));
  seen.after.push(shard.state.total);
}
await other.close();
await sim.close();
console.log(JSON.stringify(seen));
process.exit();
"""


def refused(write):
    try:
        write()
    except capsidpy.Conflict as error:
        return error.details
    raise AssertionError("the write was taken")


class Total:
    """The sum of the entries, kept in memory. When a shard is split, the one
    called `left` gets what its parent had."""

    def __init__(self, shard, parent):
        self.index = 0
        self.total = parent.total if parent and shard.note == "left" else 0

    def applied(self):
        return self.index

    def apply(self, entries, index):
        self.total += sum(int(entry.data) for entry in entries)
        self.index = index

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


def check_bucket(report, sim):
    writer, reader = (capsidpy.Bucket("files", sim.guest(n)) for n in range(2))
    data = os.urandom(3_000_000)
    written = writer.put("tables/1", data)
    read = sim.cli.output("bucket", "object", "get", "files", "tables/1", "-")
    report.check(
        "what a replica puts into a bucket is there for the others and the operator",
        reader.get("tables/1") == data
        and reader.head("tables/1") == written
        and read == data,
    )


def check_faults(report, sim):
    """Appends while a replica's calls are cut, and while their answers are lost."""
    ledger = capsidpy.Ledger("cut", client=sim.guest(1))

    def during(*fault):
        created = sim.cli.json("fault", *fault, "--for", "2s")
        # The replica's worker has it a moment later.
        wait_until(
            lambda: (
                ledger.append(b"faulty")
                and sim.cli.json("fault", "inspect", created["id"]).get("effects")
            ),
            TIMEOUT,
            description=f"an effect of {fault[0]}",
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


def holder_of(replicas, shard):
    """The replica that holds `shard`, and the others, once all could serve it."""

    def find():
        copies = [replica.shards.get(shard) for replica in replicas]
        if all(copy and copy.ready for copy in copies):
            return next((each for each in replicas if each.shards[shard].holding), None)
        return None

    holder = wait_until(find, TIMEOUT, description=f"the holder of shard {shard}")
    return holder, [replica for replica in replicas if replica is not holder]


def start_replicas(sim, ledger, make, **options):
    return [
        capsidpy.Replica(
            capsidpy.Ledger(ledger, client=sim.guest(ordinal)),
            lambda shard, parent, ordinal=ordinal: make(ordinal, shard, parent),
            data=f"replica {ordinal}",
            **options,
        ).start()
        for ordinal in range(2)
    ]


def check_replica(report, sim):
    """Splits a shard that two replicas have, and kills the holder."""
    replicas = start_replicas(sim, "total", lambda _, *shard: Total(*shard))
    try:
        holder, [other] = holder_of(replicas, 0)
        held, followed = holder.shards[0], other.shards[0]
        for value in range(1, 11):
            index = held.propose(str(value))
        followed.wait_for(index)
        try:
            followed.propose(b"1")
        except capsidpy.NotHolder as error:
            named = error.holder["data"]
        report.check(
            "a replica that follows a shard has its writes, and says who holds it",
            followed.state.total == 55 and named == f"replica {replicas.index(holder)}",
        )

        left, right = holder.split(held, ["left", "right"])
        left.propose(b"5")
        right.wait_for(right.propose(b"7"))
        report.check(
            "a split moves what the shard had",
            held.ended is not None
            and [held.state.total, right.state.total] == [55, 7]
            and holder_of(replicas, left.number)[0] is holder,
        )
        report.check(
            "the shards of a split get snapshots of their own",
            wait_until(
                lambda: all(each.ledger.tail().snapshot for each in (left, right)),
                TIMEOUT,
                description="a snapshot of each shard",
            ),
        )

        # Its program ends with the sandbox.
        holder.closed.set()
        sim.kill(replicas.index(holder))
        totals = []
        for number in (left.number, right.number):
            wait_until(
                lambda number=number: other.shards[number].holding,
                TIMEOUT,
                description="the claim at the other replica",
            )
            shard = other.shards[number]
            shard.wait_for(shard.propose(b"40"))
            totals.append(shard.state.total)
        report.check("a killed holder's shards pass on", totals == [100, 47])
    finally:
        for replica in replicas:
            replica.close()


def check_sqlite(report, sim):
    replicas = start_replicas(
        sim,
        "sql",
        lambda ordinal, *_: capsidpy.SQLiteState(
            str(report.root / f"{ordinal}.sqlite")
        ),
    )
    try:
        holder, [other] = holder_of(replicas, 0)
        held, followed = holder.shards[0], other.shards[0]
        state = held.state
        with state.transaction(held) as write:
            write.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body BLOB)")

        # More pages than SQLite keeps in memory go to the log at once, and stay
        # there after the rollback.
        with (
            contextlib.suppress(ZeroDivisionError),
            state.transaction(held) as write,
        ):
            write.execute("PRAGMA cache_size=2")
            write.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n"
                " WHERE i < 300) INSERT INTO t SELECT i, zeroblob(3000) FROM n"
            )
            raise ZeroDivisionError
        with state.transaction(held) as write:
            write.execute("INSERT INTO t VALUES (1, 'kept')")

        # Another reader keeps the checkpoint from finishing.
        state.query("PRAGMA busy_timeout=50")
        reader = sqlite3.connect(state.path, autocommit=True)
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM t").fetchone()
        with state.transaction(held) as write:
            write.execute("INSERT INTO t VALUES (2, 'too')")
        reader.close()
        with state.transaction(held) as write:
            write.execute("INSERT INTO t VALUES (3, 'last')")

        followed.wait_for(write.index)
        states = [state, followed.state]
        rows = [each.query("SELECT id, body FROM t ORDER BY id") for each in states]
        intact = [each.query("PRAGMA integrity_check") for each in states]
        report["databases"] = [rows, intact]
        report.check(
            "a database's copy has what was committed and nothing else",
            rows == [[(1, "kept"), (2, "too"), (3, "last")]] * 2
            and intact == [[("ok",)]] * 2,
        )
    finally:
        for replica in replicas:
            replica.close()


def check_handover(report, sim):
    """Stops one of the replicas, so it comes last."""
    replicas = start_replicas(sim, "moves", lambda _, *shard: Total(*shard))
    try:
        heard = queue.Queue()

        def hear(ordinal):
            with contextlib.suppress(OSError):
                events = capsidpy.lifecycle(client=sim.guest(ordinal))
                heard.put((ordinal, next(events)))

        for ordinal in range(2):
            threading.Thread(target=hear, args=(ordinal,), daemon=True).start()
        started = time.monotonic()
        scaled = threading.Thread(
            target=sim.cli.json, args=("scale", "app", "--replicas", 1)
        )
        holder_of(replicas, 0)
        scaled.start()
        stopping, event = heard.get(timeout=TIMEOUT)
        stops, stays = replicas[stopping], replicas[1 - stopping]
        report.check(
            "a replica hears that it stops once another holds its shards",
            event["kind"] == "stopping"
            and stays.shards[0].holding
            and not (0 in stops.shards and stops.shards[0].holding),
        )
        capsidpy.handed_over(sim.guest(stopping))
        scaled.join(TIMEOUT)
        wait_until(
            lambda: len(sim.cli.json("ps")) == 1,
            TIMEOUT,
            description="the end of one replica",
        )
        report.check(
            "a replica that handed over stops at once", time.monotonic() - started < 15
        )
    finally:
        for replica in replicas:
            replica.close()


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
        "replicas in TypeScript follow, store a snapshot, split, and take claims over",
        seen
        == {
            "total": 55,
            "refused": seen["holder"],
            "holder": seen["holder"],
            "snapshot": True,
            "ended": 2,
            "after": [90, 37],
        },
    )


def main():
    args = suite_parser(__doc__, "capsid").parse_args()
    with suite(args, requires=lambda: tools("node", "pnpm")) as report:
        started = time.monotonic()
        sim = Simulator(
            ledgers=["log", "split", "cut", "total", "sql", "moves"],
            buckets=["files"],
            replicas=2,
            binary=str(args.capsid),
        )
        report.defer(sim.close)
        report["started_s"] = round(time.monotonic() - started, 2)
        check_ledger(report, sim)
        check_shards(report, sim)
        check_bucket(report, sim)
        check_faults(report, sim)
        check_sqlite(report, sim)
        check_replica(report, sim)
        check_handover(report, sim)
        check_typescript(report, args)
        report.succeed()


if __name__ == "__main__":
    main()
