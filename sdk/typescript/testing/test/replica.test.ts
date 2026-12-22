import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Ledger, NotHolder, Replica, UnknownOutcome } from '@capsidjs/sdk/guest';
import type { Entry, Snapshot, State } from '@capsidjs/sdk/guest';

import { FakeLedgers } from '../src/index.ts';

// A key-value state kept only in memory: it starts from the latest snapshot
// and the entries after it.
class Memory implements State {
  index = 0;

  items: Record<string, string> = {};

  applied(): number {
    return this.index;
  }

  apply(entries: Entry[]): void {
    for (const entry of entries) {
      if (entry.kind === 'data') {
        const write = JSON.parse(entry.data.toString()) as { key: string; value: string };
        this.items[write.key] = write.value;
      }
    }
    this.index = entries[entries.length - 1].index;
  }

  snapshot(): Uint8Array {
    return Buffer.from(JSON.stringify(this.items));
  }

  restore(snapshot: Snapshot): void {
    this.items = JSON.parse(snapshot.data.toString()) as Record<string, string>;
    this.index = snapshot.index;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function until(condition: () => boolean, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    assert.ok(Date.now() < deadline, 'the condition never held');
    await sleep(5);
  }
}

function put(key: string, value: string): string {
  return JSON.stringify({ key, value });
}

async function start(
  ledgers: FakeLedgers,
  sandbox: string,
  options: { snapshotEvery?: number; claim?: boolean } = {},
): Promise<Replica> {
  const ledger = new Ledger('kv', ledgers.transport(sandbox));
  return new Replica(ledger, new Memory(), { intervalMs: 10, ...options }).start();
}

function items(each: Replica): Record<string, string> {
  return (each.state as Memory).items;
}

describe('Replica against fake ledgers', () => {
  test('test_one_replica_claims_and_the_others_follow_its_writes', async () => {
    const ledgers = new FakeLedgers(['kv']);
    const replicas = await Promise.all(['a', 'b', 'c'].map((name) => start(ledgers, name)));
    try {
      await until(() => replicas.filter((each) => each.holding).length === 1);
      const holder = replicas.find((each) => each.holding)!;
      const index = await holder.propose([put('x', '1'), put('y', '2')]);
      for (const each of replicas) {
        await each.waitFor(index);
        assert.deepEqual(items(each), { x: '1', y: '2' });
      }
      const follower = replicas.find((each) => !each.holding)!;
      await assert.rejects(follower.propose([put('z', '3')]), (error) => {
        assert.ok(error instanceof NotHolder && error.holder !== undefined);
        assert.deepEqual(error.holder.writer, {
          kind: 'attempt',
          instance: holder.me?.instance,
          attempt: holder.me?.attempt,
        });
        return true;
      });
    } finally {
      await Promise.all(replicas.map((each) => each.close()));
    }
  });

  test('test_a_holder_appends_twice_before_its_state_applies_the_first', async () => {
    const ledgers = new FakeLedgers(['kv']);
    const holder = await start(ledgers, 'a');
    try {
      await until(() => holder.holding);
      const end = await holder.writing(async (writer) => {
        await writer.append([put('x', '1')]);
        return (await writer.append([put('y', '2')])).end;
      });
      await holder.waitFor(end);
      assert.deepEqual(items(holder), { x: '1', y: '2' });
      assert.equal(holder.holding, true);
    } finally {
      await holder.close();
    }
  });

  test('test_a_snapshot_trims_the_ledger_and_an_empty_replica_starts_from_it', async () => {
    const ledgers = new FakeLedgers(['kv']);
    const holder = await start(ledgers, 'a', { snapshotEvery: 5 });
    await until(() => holder.holding);
    let index = 0;
    for (let number = 0; number < 12; number += 1) {
      index = await holder.propose([put(`k${number}`, String(number))]);
    }
    await until(() => ledgers.bounds('kv').first > 1);
    const late = await start(ledgers, 'b');
    try {
      await late.waitFor(index);
      assert.deepEqual(items(late), items(holder));
      assert.equal(Object.keys(items(late)).length, 12);
    } finally {
      await Promise.all([holder.close(), late.close()]);
    }
  });

  test('test_a_stopping_holder_releases_its_claim_and_answers_the_stop', async () => {
    const ledgers = new FakeLedgers(['kv']);
    const a = await start(ledgers, 'a');
    await until(() => a.holding);
    const b = await start(ledgers, 'b');
    try {
      await a.propose([put('x', '1')]);
      ledgers.stop('a');
      await until(() => ledgers.handedOver('a'));
      await until(() => b.holding);
      assert.equal(a.holding, false);
      const index = await b.propose([put('x', '2')]);
      await a.waitFor(index);
      assert.deepEqual(items(a), { x: '2' });
      await assert.rejects(a.propose([put('x', '3')]), NotHolder);
    } finally {
      await Promise.all([a.close(), b.close()]);
    }
  });

  test('test_writes_through_faults_leave_every_replica_with_the_same_state', async () => {
    for (let seed = 1; seed <= 5; seed += 1) {
      const ledgers = new FakeLedgers(['kv'], { seed, chance: 0.05 });
      const replicas = await Promise.all(
        ['a', 'b', 'c'].map((name) => start(ledgers, `${seed}-${name}`, { snapshotEvery: 7 })),
      );
      try {
        for (let number = 0; number < 20; number += 1) {
          const deadline = Date.now() + 30_000;
          for (;;) {
            assert.ok(Date.now() < deadline, `seed ${seed} made no progress`);
            const holder = replicas.find((each) => each.holding);
            if (holder === undefined) {
              await sleep(5);
              continue;
            }
            try {
              await holder.propose([put(`k${number % 9}`, `${seed}-${number}`)]);
              break;
            } catch (error) {
              if (!(error instanceof NotHolder) && !(error instanceof UnknownOutcome)) {
                throw error;
              }
            }
          }
        }
        const end = ledgers.bounds('kv').next - 1;
        for (const each of replicas) {
          await each.waitFor(end);
        }
        assert.deepEqual(items(replicas[0]), items(replicas[1]), `seed ${seed}`);
        assert.deepEqual(items(replicas[0]), items(replicas[2]), `seed ${seed}`);
      } finally {
        await Promise.all(replicas.map((each) => each.close()));
      }
    }
  });
});
