// A copy of what the shards of a ledger say, made beside the database that
// writes them: a search index, a cache, or a feed.
//
// A reader reads every shard and gives the entries to a view, those of a shard
// in their order, and those of a shard that was split before those of its
// successors. It tells Capsid how far it is, so the ledger keeps what it hasn't
// read.
//
// A view is any object with these methods:
//
// - `positions()`: for each shard, by its number, the index of the last entry
//   that the view has; nothing for a new view.
// - `apply(shard, entries, index)`: applies the entries, which can be none, and
//   records `index` as the position in the shard, in one step.
// - `restore(shard, snapshot)`: puts what the snapshot has in the place of all
//   that the view has of the shard, and records the snapshot's index as the
//   position, in one step.
//
// The `note` of a shard says what belongs to it. The view starts a successor
// with what it has of the shard before.
//
// The sandbox binds the ledger with `access = "read"` and a name in `reader`.
// The view is then the only one of that name.

import type { CapsidError } from '../errors.ts';
import { now, sleep } from '../time.ts';
import type {
  Entry,
  Ledger,
  LedgerShardList,
  ListedLedgerShard,
  Page,
  Snapshot,
} from './ledger.ts';

type Awaitable<T> = T | Promise<T>;

export interface View {
  positions(): Awaitable<ReadonlyMap<number, number>>;
  apply(shard: ListedLedgerShard, entries: Entry[], index: number): Awaitable<void>;
  restore(shard: ListedLedgerShard, snapshot: Snapshot): Awaitable<void>;
}

// How long work that failed waits before it starts again.
const REST = 1;

// The longest that a reader waits for entries. It then looks for new shards.
const TURN = 1;

// How often it says how far it is.
const REPORT_INTERVAL_MS = 1000;

const MAX_SHARDS = 1000;

export class Reader<V extends View> {
  readonly ledger: Ledger;

  readonly view: V;

  private readonly stop = new AbortController();

  private running: Promise<void> | undefined;

  private readonly listed = new Map<number, ListedLedgerShard>();

  private version = 0;

  // The index of the last entry of each shard that ended.
  private readonly ends = new Map<number, number>();

  // What the last reports said, and when the newest was.
  private readonly reported = new Map<number, number>();

  private reportedAt = 0;

  constructor(ledger: Ledger, view: V) {
    this.ledger = ledger;
    this.view = view;
  }

  // Starts to read. Throws when the sandbox doesn't bind the ledger with a
  // `reader`. Work that fails, as when the view throws, prints why and starts
  // again a second later from the view's positions.
  async start(): Promise<this> {
    await this.ledger.report(await this.view.positions());
    this.running = this.run();
    return this;
  }

  async close(): Promise<void> {
    this.stop.abort();
    await this.running;
  }

  private async run(): Promise<void> {
    const { signal } = this.stop;
    while (!signal.aborted) {
      try {
        this.list(await this.ledger.shards({ after: this.version, signal }));
        await this.read();
        await this.report();
      } catch (error) {
        if (!signal.aborted) {
          console.error(
            `capsid: the reader of ledger ${this.ledger.name} failed: ${String(error)}`,
          );
          await sleep(REST, signal);
        }
      }
    }
  }

  private list(changes: LedgerShardList): void {
    if (changes.all) {
      this.listed.clear();
    }
    for (const shard of changes.shards) {
      if (shard.state === 'removed') {
        this.listed.delete(shard.shard);
      } else {
        this.listed.set(shard.shard, shard);
      }
    }
    this.version = changes.version;
  }

  private async read(): Promise<void> {
    const { signal } = this.stop;
    const starts = await this.starts();
    if (starts.length === 0) {
      await sleep(TURN, signal);
      return;
    }
    const parts: [number, number][][] = [];
    for (let first = 0; first < starts.length; first += MAX_SHARDS) {
      parts.push(starts.slice(first, first + MAX_SHARDS));
    }
    for (const part of parts) {
      const wait = TURN / parts.length;
      let failure: CapsidError | undefined;
      for (const read of await this.ledger.readShards(new Map(part), { wait, signal })) {
        const shard = this.listed.get(read.shard);
        if (read.page === undefined) {
          failure = read.failure;
        } else if (shard !== undefined) {
          await this.take(shard, read.page);
        }
      }
      // A shard without an answer ends the wait at once.
      if (failure !== undefined) {
        await sleep(TURN / 10, signal);
      }
    }
  }

  // Where to read each shard that has something for the view.
  private async starts(): Promise<[number, number][]> {
    const positions = await this.view.positions();
    const starts: [number, number][] = [];
    for (const shard of this.listed.values()) {
      const position = positions.get(shard.shard) ?? 0;
      if (this.done(shard.shard, positions)) {
        continue;
      }
      const source = position === 0 ? shard.parent?.shard : undefined;
      if (source !== undefined && !this.listed.has(source)) {
        // The shard before is gone, and it goes only once this one has a snapshot.
        await this.restore(shard);
      } else if (source === undefined || this.done(source, positions)) {
        starts.push([shard.shard, position + 1]);
      }
    }
    return starts;
  }

  private done(shard: number, positions: ReadonlyMap<number, number>): boolean {
    const end = this.ends.get(shard);
    return end !== undefined && (positions.get(shard) ?? 0) >= end;
  }

  private async take(shard: ListedLedgerShard, page: Page): Promise<void> {
    const last = page.entries.at(-1);
    if (page.trimmed !== null) {
      await this.restore(shard);
    } else if (last !== undefined) {
      const written = page.entries.filter((entry) => entry.kind === 'data');
      await this.view.apply(shard, written, last.index);
    }
    if (page.ended !== null) {
      this.ends.set(shard.shard, page.ended.index);
    }
  }

  private async restore(shard: ListedLedgerShard): Promise<void> {
    await this.view.restore(shard, await this.ledger.shard(shard.shard).snapshot());
  }

  private async report(): Promise<void> {
    if (now() < this.reportedAt + REPORT_INTERVAL_MS) {
      return;
    }
    const changed = new Map(
      Array.from(await this.view.positions()).filter(
        ([shard, index]) => this.listed.has(shard) && this.reported.get(shard) !== index,
      ),
    );
    await this.ledger.report(changed);
    for (const [shard, index] of changed) {
      this.reported.set(shard, index);
    }
    this.reportedAt = now();
  }
}
