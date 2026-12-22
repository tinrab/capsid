// A replica of an application's state, built by following a ledger. One
// replica at a time holds the ledger's claim and appends; when it stops,
// hands over, or crashes, another claims the ledger and goes on from the same
// index.
//
// The state is any object with four methods, so the replica knows nothing of
// how it stores its data:
//
// - `applied()`: the index of the last entry the state holds; 0 for a state
//   kept only in memory, which then starts from the latest snapshot and the
//   entries after it.
// - `apply(entries)`: applies the entries and records the last one's index
//   with them, atomically, or so that applying an entry twice changes
//   nothing; claims and releases come too, with no data.
// - `snapshot()`: the state's bytes, or a list of bucket objects, as of
//   `applied()`.
// - `restore(snapshot)`: replaces the state with a snapshot.

import { Conflict, TimedOut } from '../errors.ts';
import { deadline, sleep } from '../time.ts';
import type { Guest } from './guest.ts';
import {
  type Appended,
  type Entry,
  type Ledger,
  MAX_WAIT,
  type Snapshot,
  type SnapshotObject,
  type Tail,
} from './ledger.ts';
import type { Retried } from './request.ts';

type Awaitable<T> = T | Promise<T>;

export interface State {
  applied(): Awaitable<number>;
  apply(entries: Entry[]): Awaitable<void>;
  snapshot(): Awaitable<Uint8Array | SnapshotObject[]>;
  restore(snapshot: Snapshot): Awaitable<void>;
}

export type Holder = NonNullable<Tail['holder']>;

// How often a replica that doesn't hold the claim looks for a holder, and
// how long a failed loop waits before it tries again.
const INTERVAL = 1;

// The events after which a replica checks that it still holds its claim.
const RECHECK = new Set(['restored', 'forked', 'woke']);

// A write on a replica that doesn't hold the ledger's claim. `holder` is the
// ledger's holder, or undefined when no one holds it; a server forwards the
// write to the holder name, `holder.SERVICE`.
export class NotHolder extends Conflict {
  readonly holder: Holder | undefined;

  constructor(holder: Holder | undefined) {
    super("this replica doesn't hold the ledger's claim", { status: 409 });
    this.holder = holder;
  }
}

// One holder of a promise chain at a time.
class Lock {
  private tail: Promise<void> = Promise.resolve();

  async run<T>(work: () => Promise<T>): Promise<T> {
    const previous = this.tail;
    let done!: () => void;
    this.tail = new Promise((resolve) => {
      done = resolve;
    });
    await previous;
    try {
      return await work();
    } finally {
      done();
    }
  }
}

// The holder's appends, inside `Replica.writing`. Each starts right after the
// last entry the state applied, or after the writer's own append before it,
// so an append that a newer holder fenced fails rather than landing twice.
export class ReplicaWriter {
  private readonly replica: Replica;

  // Where the next append starts.
  private next: number;

  constructor(replica: Replica, next: number) {
    this.replica = replica;
    this.next = next;
  }

  async append(entries: (Uint8Array | string)[], options: Retried = {}): Promise<Appended> {
    const replica = this.replica;
    try {
      const appended = await replica.ledger.append(entries, {
        ...options,
        expectNext: this.next,
      });
      this.next = appended.end + 1;
      return appended;
    } catch (error) {
      if (error instanceof Conflict) {
        replica.ledger.epoch = undefined;
        throw new NotHolder(await replica.currentHolder());
      }
      throw error;
    }
  }
}

export interface ReplicaOptions {
  // Entries between the holder's snapshots.
  snapshotEvery?: number;
  // False to only follow, as on a `ledger:read` binding.
  claim?: boolean;
  // Seconds between a replica's looks for a holder while it doesn't hold the
  // claim, and before a failed loop tries again.
  interval?: number;
}

// A state that follows `ledger`, and claims it when no one holds it. The
// holder stores a snapshot every `snapshotEvery` entries and trims the
// ledger to the oldest snapshot it keeps.
export class Replica {
  private readonly guest: Guest;

  readonly ledger: Ledger;

  readonly state: State;

  private readonly snapshotEvery: number;

  private readonly claims: boolean;

  private readonly interval: number;

  private readonly lock = new Lock();

  private stopping = false;

  private closed = false;

  private snapshotAt = 0;

  // Wakes the snapshot loop when the state moves, which may make a snapshot
  // due.
  private moved: () => void = () => {};

  me: { instance: unknown; attempt: unknown } | undefined;

  private readonly terminated = () => {
    void this.close().finally(() => process.exit(143));
  };

  constructor(guest: Guest, ledger: Ledger, state: State, options: ReplicaOptions = {}) {
    this.guest = guest;
    this.ledger = ledger;
    this.state = state;
    this.snapshotEvery = options.snapshotEvery ?? 1000;
    this.claims = options.claim ?? true;
    this.interval = options.interval ?? INTERVAL;
  }

  get holding(): boolean {
    return this.ledger.epoch !== undefined;
  }

  // Follows the ledger, claims it, and answers lifecycle events, in the
  // background; on SIGTERM it releases the claim and exits.
  async start(): Promise<this> {
    const mine = await this.guest.identity();
    this.me = { instance: mine.instance, attempt: mine.attempt };
    this.snapshotAt = await this.state.applied();
    void this.forever(() => this.follow());
    void this.forever(() => this.events());
    void this.forever(() => this.snapshots());
    if (this.claims) {
      void this.forever(() => this.claim());
    }
    process.once('SIGTERM', this.terminated);
    return this;
  }

  // Stops the background work and releases the claim if this replica holds
  // it.
  async close(): Promise<void> {
    this.closed = true;
    process.removeListener('SIGTERM', this.terminated);
    await this.release();
  }

  private async forever(work: () => Promise<void>): Promise<void> {
    while (!this.closed) {
      try {
        await work();
      } catch (error) {
        // The ledger moves, or the guest API restarts; the work starts over.
        if (!this.closed) {
          console.error(`capsid: the replica of ledger ${this.ledger.name} failed: ${error}`);
        }
        await sleep(this.interval);
      }
    }
  }

  private async follow(): Promise<void> {
    while (!this.closed) {
      await this.catchUp({ wait: MAX_WAIT });
    }
  }

  private async snapshots(): Promise<void> {
    while (!this.closed) {
      const moved = new AbortController();
      this.moved = () => moved.abort();
      await sleep(this.interval, moved.signal);
      const due = (await this.state.applied()) - this.snapshotAt >= this.snapshotEvery;
      if (this.holding && due) {
        await this.storeSnapshot();
      }
    }
  }

  private async events(): Promise<void> {
    for await (const event of this.guest.lifecycle()) {
      if (this.closed) {
        return;
      }
      if (event.kind === 'stopping') {
        await this.handOver();
      } else if (RECHECK.has(String(event.kind))) {
        await this.recheck();
      }
    }
  }

  private async claim(): Promise<void> {
    while (!this.closed) {
      await sleep(this.interval);
      if (this.closed || this.holding || this.stopping) {
        continue;
      }
      const tail = await this.ledger.tail({ linearizable: true });
      if (this.vacant(tail)) {
        try {
          await this.ledger.claim({ expectNext: tail.next });
        } catch (error) {
          if (!(error instanceof Conflict)) {
            throw error;
          }
        }
      }
    }
  }

  private vacant(tail: Tail): boolean {
    const holder = tail.holder ?? undefined;
    if (holder === undefined || holder.state === 'stopped') {
      return true;
    }
    // A process that restarted in the same attempt claims again.
    return this.mine(holder);
  }

  private mine(holder: Holder | undefined): boolean {
    const writer = holder?.writer;
    return (
      this.me !== undefined &&
      writer?.kind === 'attempt' &&
      writer.instance === this.me.instance &&
      writer.attempt === this.me.attempt
    );
  }

  async currentHolder(): Promise<Holder | undefined> {
    try {
      return (await this.ledger.tail()).holder ?? undefined;
    } catch {
      return undefined;
    }
  }

  private async recheck(): Promise<void> {
    if (!this.holding) {
      return;
    }
    const tail = await this.ledger.tail({ linearizable: true });
    if (tail.epoch !== this.ledger.epoch || !this.mine(tail.holder ?? undefined)) {
      this.ledger.epoch = undefined;
    }
  }

  private release(): Promise<void> {
    return this.lock.run(async () => {
      if (this.holding) {
        try {
          await this.ledger.release();
        } catch {
          // The claim lapses on its own once another replica claims.
        }
        this.ledger.epoch = undefined;
      }
    });
  }

  // Releases the claim for good and tells Capsid the stop may go on.
  async handOver(): Promise<void> {
    this.stopping = true;
    await this.release();
    await this.guest.handedOver();
  }

  // Applies the next page of entries, waiting up to `wait` seconds for one,
  // and returns the index the state reached; it reads nothing once the state
  // holds `until`.
  async catchUp(options: { wait?: number; until?: number } = {}): Promise<number> {
    const { wait, until = Number.POSITIVE_INFINITY } = options;
    const start = (await this.state.applied()) + 1;
    if (start > until) {
      return start - 1;
    }
    // The read waits outside the lock, so writes and reads go on.
    const page = await this.ledger.read({ from: start, wait });
    return this.lock.run(async () => {
      if ((await this.state.applied()) + 1 === start && !this.closed) {
        if (page.snapshot !== null && page.snapshot.index >= start) {
          await this.state.restore(await this.ledger.snapshot(page.snapshot.index));
          this.snapshotAt = await this.state.applied();
        } else if (page.entries.length > 0) {
          await this.state.apply(page.entries);
          this.moved();
        }
      }
      return this.state.applied();
    });
  }

  // Stores the state as the ledger's snapshot and trims the ledger to the
  // oldest snapshot it keeps; returns the snapshot's index.
  async storeSnapshot(): Promise<number> {
    const [index, data] = await this.lock.run(
      async () => [await this.state.applied(), await this.state.snapshot()] as const,
    );
    try {
      const stored = Array.isArray(data)
        ? await this.ledger.putSnapshotObjects(index, data)
        : await this.ledger.putSnapshot(index, data);
      await this.ledger.trim(stored.index);
      this.snapshotAt = stored.index;
      return stored.index;
    } catch (error) {
      if (error instanceof Conflict) {
        this.ledger.epoch = undefined;
      }
      throw error;
    }
  }

  // Runs `work` under the replica's lock as its holder, with every entry
  // before the holder's own applied, to append through the writer. Throws
  // `NotHolder` on a replica that doesn't hold the claim.
  writing<T>(work: (writer: ReplicaWriter) => Promise<T>): Promise<T> {
    return this.lock.run(async () => {
      if (!this.holding || this.stopping || this.closed) {
        throw new NotHolder(await this.currentHolder());
      }
      for (;;) {
        const page = await this.ledger.read({ from: (await this.state.applied()) + 1 });
        if (page.snapshot !== null) {
          await this.state.restore(await this.ledger.snapshot(page.snapshot.index));
          continue;
        }
        if (page.entries.length === 0) {
          break;
        }
        await this.state.apply(page.entries);
      }
      try {
        return await work(new ReplicaWriter(this, (await this.state.applied()) + 1));
      } finally {
        this.moved();
      }
    });
  }

  // Appends the entries as the holder and returns the last one's index once
  // the state has applied them.
  async propose(
    entries: (Uint8Array | string)[],
    options: { timeout?: number } = {},
  ): Promise<number> {
    const appended = await this.writing((writer) => writer.append(entries));
    return this.waitFor(appended.end, options);
  }

  // Waits until the state holds every entry acknowledged before the call,
  // and returns its index.
  async barrier(options: { timeout?: number } = {}): Promise<number> {
    const tail = await this.ledger.tail({ linearizable: true });
    return this.waitFor(tail.next - 1, options);
  }

  // Waits until the state has applied `index`, such as one a client got back
  // from a write, and returns the index it reached.
  async waitFor(index: number, options: { timeout?: number } = {}): Promise<number> {
    const end = deadline(options.timeout ?? MAX_WAIT);
    for (;;) {
      const applied = await this.state.applied();
      if (applied >= index) {
        return applied;
      }
      const remaining = end - Date.now();
      if (remaining <= 0) {
        throw new TimedOut(`the replica applied ${applied}, not yet ${index}`);
      }
      await this.catchUp({ wait: Math.min(remaining / 1000, 1), until: index });
    }
  }
}
