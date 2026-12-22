#!/usr/bin/env python3
"""Check `capsid.Replica` and `capsid.SQLiteState` against in-memory ledgers."""

import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
import uuid

from acceptance_suite import REPO

sys.path.insert(0, str(REPO / "sdk/python"))

import capsid.ledger  # noqa: E402
from capsid.testing import FakeLedgers  # noqa: E402

import capsid  # noqa: E402

capsid.ledger.RETRY_INTERVAL = 0.01

SEEDS = range(1, 21)


class Memory:
    """A key-value state kept only in memory: it starts from the latest
    snapshot and the entries after it."""

    def __init__(self) -> None:
        self.index = 0
        self.items: dict[str, str] = {}

    def applied(self) -> int:
        return self.index

    def apply(self, entries) -> None:
        for entry in entries:
            if entry.kind == "data":
                write = entry.json()
                self.items[write["key"]] = write["value"]
        self.index = entries[-1].index

    def snapshot(self) -> bytes:
        return json.dumps(self.items).encode()

    def restore(self, snapshot) -> None:
        self.items = json.loads(snapshot.data)
        self.index = snapshot.index


def wait(condition, timeout=20.0):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("the condition never held")
        time.sleep(0.01)


def put(key, value):
    return json.dumps({"key": key, "value": value})


class ReplicaTest(unittest.TestCase):
    def replica(self, ledgers, sandbox, state=None, **options):
        ledger = capsid.Ledger("kv", client=ledgers.client(sandbox))
        replica = capsid.Replica(
            ledger, state or Memory(), interval=0.02, **options
        ).start()
        self.addCleanup(replica.close)
        return replica

    def holder(self, replicas):
        wait(lambda: sum(replica.holding for replica in replicas) == 1)
        return next(replica for replica in replicas if replica.holding)

    def test_one_replica_claims_and_the_others_follow_its_writes(self):
        ledgers = FakeLedgers(["kv"])
        replicas = [self.replica(ledgers, name) for name in ("a", "b", "c")]
        holder = self.holder(replicas)
        index = holder.propose(put("x", "1"), put("y", "2"))
        for replica in replicas:
            replica.wait_for(index)
            self.assertEqual(replica.state.items, {"x": "1", "y": "2"})
        follower = next(replica for replica in replicas if not replica.holding)
        with self.assertRaises(capsid.NotHolder) as refused:
            follower.propose(put("z", "3"))
        writer = refused.exception.holder["writer"]
        self.assertEqual(writer["instance"], holder.me["instance"])

    def test_a_writer_appends_several_times_before_the_state_applies_any(self):
        ledgers = FakeLedgers(["kv"])
        replica = self.replica(ledgers, "a")
        wait(lambda: replica.holding)
        with replica.writing() as writer:
            first = writer.append(put("x", "1"), put("y", "1"))
            second = writer.append(put("x", "2"))
        self.assertEqual(second.start, first.end + 1)
        self.assertTrue(replica.holding)
        replica.wait_for(second.end)
        self.assertEqual(replica.state.items, {"x": "2", "y": "1"})

    def test_a_snapshot_trims_the_ledger_and_an_empty_replica_starts_from_it(self):
        ledgers = FakeLedgers(["kv"])
        holder = self.replica(ledgers, "a", snapshot_every=5)
        wait(lambda: holder.holding)
        for number in range(12):
            index = holder.propose(put(f"k{number}", str(number)))
        wait(lambda: ledgers.ledger("kv")["first"] > 1)
        late = self.replica(ledgers, "b")
        late.wait_for(index)
        self.assertEqual(late.state.items, holder.state.items)
        self.assertEqual(len(late.state.items), 12)

    def test_a_stopping_holder_releases_its_claim_and_answers_the_stop(self):
        ledgers = FakeLedgers(["kv"])
        a = self.replica(ledgers, "a")
        wait(lambda: a.holding)
        b = self.replica(ledgers, "b")
        a.propose(put("x", "1"))
        ledgers.stop("a")
        wait(lambda: ledgers.handed_over("a"))
        wait(lambda: b.holding)
        self.assertFalse(a.holding)
        index = b.propose(put("x", "2"))
        a.wait_for(index)
        self.assertEqual(a.state.items, {"x": "2"})
        with self.assertRaises(capsid.NotHolder):
            a.propose(put("x", "3"))

    def test_a_replica_that_woke_checks_its_claim_again(self):
        ledgers = FakeLedgers(["kv"])
        a = self.replica(ledgers, "a")
        wait(lambda: a.holding)
        ledgers.take_claim("kv")
        ledgers.event("a", "woke", slept_ms=10)
        wait(lambda: not a.holding or a.ledger.epoch != 1)
        # No one holds the claim, so the replica claims it again.
        wait(lambda: a.holding)
        self.assertGreater(a.ledger.epoch, 1)

    def test_writes_through_faults_leave_every_replica_with_the_same_state(self):
        for seed in SEEDS:
            with self.subTest(seed=seed):
                self.faults(seed)

    def faults(self, seed):
        ledgers = FakeLedgers(["kv"], seed=seed, chance=0.05)
        replicas = [
            self.replica(ledgers, f"{seed}-{name}", snapshot_every=7)
            for name in ("a", "b", "c")
        ]
        acknowledged = {}
        for number in range(30):
            key, value = f"k{number % 9}", f"{seed}-{number}"
            deadline = time.monotonic() + 20
            while True:
                self.assertLess(time.monotonic(), deadline)
                holder = next((r for r in replicas if r.holding), None)
                if holder is None:
                    time.sleep(0.01)
                    continue
                try:
                    acknowledged[key] = (holder.propose(put(key, value)), value)
                    break
                except (capsid.NotHolder, capsid.ledger.UnknownOutcome):
                    continue
        last = max(index for index, _ in acknowledged.values())
        for replica in replicas:
            replica.wait_for(last)
        tail = ledgers.ledger("kv")
        end = tail["first"] + len(tail["entries"]) - 1
        for replica in replicas:
            replica.wait_for(end)
        states = [replica.state.items for replica in replicas]
        self.assertEqual(states[0], states[1])
        self.assertEqual(states[0], states[2])
        for replica in replicas:
            replica.close()


class SQLiteStateTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def path(self, name):
        return os.path.join(self.directory.name, name)

    def replica(self, ledgers, sandbox, **options):
        state = capsid.SQLiteState(self.path(f"{sandbox}.sqlite"))
        ledger = capsid.Ledger("db", client=ledgers.client(sandbox))
        replica = capsid.Replica(ledger, state, interval=0.02, **options).start()
        self.addCleanup(replica.close)
        return replica, state

    def rows(self, state):
        return state.query("SELECT k, v FROM t ORDER BY k")

    def test_a_follower_writes_the_holders_pages_and_reads_the_same_rows(self):
        ledgers = FakeLedgers(["db"])
        a, a_state = self.replica(ledgers, "a")
        wait(lambda: a.holding)
        b, b_state = self.replica(ledgers, "b")
        with a_state.transaction(a) as db:
            db.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
        for round in range(20):
            with a_state.transaction(a) as db:
                for row in range(10):
                    db.execute(
                        "INSERT OR REPLACE INTO t VALUES (?, ?)",
                        (round * 7 + row, "x" * (round * 50)),
                    )
        b.wait_for(a_state.applied())
        self.assertEqual(self.rows(b_state), self.rows(a_state))
        self.assertEqual(b_state.query("PRAGMA integrity_check"), [("ok",)])
        with self.assertRaises(capsid.NotHolder):
            with b_state.transaction(b) as db:
                db.execute("INSERT INTO t VALUES (1000, 'no')")

    def test_a_refused_append_puts_the_holder_back_to_what_the_ledger_holds(self):
        ledgers = FakeLedgers(["db"])
        a, a_state = self.replica(ledgers, "a")
        wait(lambda: a.holding)
        with a_state.transaction(a) as db:
            db.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
            db.execute("INSERT INTO t VALUES (1, 'kept')")
        ledgers.take_claim("db")
        with self.assertRaises(capsid.NotHolder):
            with a_state.transaction(a) as db:
                db.execute("INSERT INTO t VALUES (2, 'lost')")
        self.assertEqual(self.rows(a_state), [(1, "kept")])
        wait(lambda: a.holding)
        with a_state.transaction(a) as db:
            db.execute("INSERT INTO t VALUES (3, 'after')")
        self.assertEqual(self.rows(a_state), [(1, "kept"), (3, "after")])

    def test_a_crash_before_the_index_is_recorded_applies_the_pages_again(self):
        ledgers = FakeLedgers(["db"])
        a, a_state = self.replica(ledgers, "a")
        wait(lambda: a.holding)
        with a_state.transaction(a) as db:
            db.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
        for round in range(5):
            with a_state.transaction(a) as db:
                db.execute("INSERT INTO t VALUES (?, ?)", (round, str(round)))
        ledger = capsid.Ledger("db", client=ledgers.client("b"))
        state = capsid.SQLiteState(self.path("b.sqlite"))
        page = ledger.read(1)

        def crash(index):
            raise OSError("the process died before it recorded the index")

        state._record = crash
        with self.assertRaises(OSError):
            state.apply(page.entries)
        restarted = capsid.SQLiteState(self.path("b.sqlite"))
        self.assertEqual(restarted.applied(), 0)
        restarted.apply(page.entries)
        self.assertEqual(self.rows(restarted), self.rows(a_state))

    def test_a_crash_after_a_commit_leaves_only_what_the_ledger_holds(self):
        ledgers = FakeLedgers(["db"])
        a, a_state = self.replica(ledgers, "a")
        wait(lambda: a.holding)
        with a_state.transaction(a) as db:
            db.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
            db.execute("INSERT INTO t VALUES (1, 'kept')")
        # A commit whose append never happened, as when the process dies.
        with self.assertRaises(sqlite3.OperationalError):
            a_state.query("INSERT INTO t VALUES (2, 'refused')")
        db = a_state.connection()
        db.execute("PRAGMA query_only=off")
        db.execute("INSERT INTO t VALUES (2, 'lost')")
        a.close()
        a_state.db.close()
        a_state.db = None
        restarted = capsid.SQLiteState(self.path("a.sqlite"))
        self.assertEqual(self.rows(restarted), [(1, "kept")])

    def test_a_replica_starts_from_the_snapshot_file(self):
        ledgers = FakeLedgers(["db"])
        a, a_state = self.replica(ledgers, "a", snapshot_every=3)
        wait(lambda: a.holding)
        with a_state.transaction(a) as db:
            db.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT)")
        for round in range(8):
            with a_state.transaction(a) as db:
                db.execute("INSERT INTO t VALUES (?, ?)", (round, str(uuid.uuid4())))
        wait(lambda: ledgers.ledger("db")["first"] > 1)
        b, b_state = self.replica(ledgers, "b", claim=False)
        b.wait_for(a_state.applied())
        self.assertEqual(self.rows(b_state), self.rows(a_state))

    def test_holders_change_under_faults_and_every_file_ends_the_same(self):
        for seed in SEEDS:
            with self.subTest(seed=seed):
                self.faults(seed)

    def faults(self, seed):
        ledgers = FakeLedgers(["db"], seed=seed, chance=0.04)
        replicas = [
            self.replica(ledgers, f"{seed}-{name}", snapshot_every=6)
            for name in ("a", "b", "c")
        ]
        created = False
        for number in range(25):
            deadline = time.monotonic() + 20
            while True:
                self.assertLess(time.monotonic(), deadline)
                holder = next((r for r in replicas if r[0].holding), None)
                if holder is None:
                    time.sleep(0.01)
                    continue
                replica, state = holder
                try:
                    with state.transaction(replica) as db:
                        db.execute(
                            "CREATE TABLE IF NOT EXISTS t (k INTEGER PRIMARY KEY, v TEXT)"
                        )
                        db.execute(
                            "INSERT OR REPLACE INTO t VALUES (?, ?)",
                            (number % 11, "y" * (number * 37)),
                        )
                    created = True
                    break
                except (capsid.NotHolder, capsid.ledger.UnknownOutcome):
                    continue
        self.assertTrue(created)
        tail = ledgers.ledger("db")
        end = tail["first"] + len(tail["entries"]) - 1
        for replica, _ in replicas:
            replica.wait_for(end)
        files = [self.rows(state) for _, state in replicas]
        self.assertEqual(files[0], files[1])
        self.assertEqual(files[0], files[2])
        for replica, _ in replicas:
            replica.close()


if __name__ == "__main__":
    unittest.main()
