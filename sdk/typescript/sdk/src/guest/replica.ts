// A service's copies of the shards of a ledger. Capsid says which shards each
// replica should have: this one claims those that it is to hold, follows the
// others, and builds a state for each from the shard's entries.
//
// A state is any object with these methods, so the replica knows nothing of
// how it stores its data:
//
// - `applied()`: the index of the last entry the state holds; 0 for a new one,
//   which then starts from the latest snapshot and the entries after it.
// - `apply(entries, index)`: applies the entries, which can be none, and records
//   `index` with them as what it holds, atomically, or so that applying an entry
//   twice changes nothing.
// - `snapshot()`: the state's bytes, or a list of bucket objects, as of
//   `applied()`.
// - `restore(snapshot)`: replaces the state with a snapshot.
// - `close()`: optional; the replica no longer has the shard.
//
// A sandbox can have one replica of a ledger, whose sandboxes bind it with
// `assign = true`. A program that divides the shards itself uses `Ledger`.

import { AsyncLocalStorage } from 'node:async_hooks';

import {
  Busy,
  CapsidError,
  Conflict,
  InvalidInput,
  NotFound,
  PermissionDenied,
  StorageFull,
  TimedOut,
} from '../errors.ts';
import { deadline, now, sleep } from '../time.ts';
import {
  type Appended,
  type AssignedLedgerShard,
  type Entry,
  type Ledger,
  type LedgerEnd,
  type ListedLedgerShard,
  MAX_SHARDS,
  MAX_WAIT,
  type Page,
  type ShardRead,
  type Snapshot,
  type SnapshotObject,
  type Tail,
} from './ledger.ts';
import type { Retried } from './request.ts';

type Awaitable<T> = T | Promise<T>;

export interface State {
  applied(): Awaitable<number>;
  apply(entries: Entry[], index: number): Awaitable<void>;
  snapshot(): Awaitable<Uint8Array | SnapshotObject[]>;
  restore(snapshot: Snapshot): Awaitable<void>;
  close?(): Awaitable<void>;
}

// Makes the state of `shard`. One that took over from another shard and has no
// snapshot starts with what its half of `parent` holds, and with `applied()`
// at 0. The parent has all of its entries then, and doesn't change again.
export type MakeState<S extends State> = (shard: ListedLedgerShard, parent?: S) => Awaitable<S>;

export type Holder = NonNullable<Tail['holder']>;

// How often a replica looks whether a shard is to be claimed, released, or
// stored as a snapshot.
const TICK = 0.05;

// How long work that failed waits before it starts again.
const REST = 1;

// The longest that a replica waits for a change of its shards, and for new
// entries. It then says again what it has, and reads the shards that it got.
const TURN = 1;

// A write on a replica that doesn't hold the shard's claim. `holder` holds it,
// or nobody does; its `data` is what it gave with its claim, such as the
// address to forward the write to.
export class NotHolder extends Conflict {
  readonly holder: Holder | undefined;

  constructor(holder: Holder | undefined) {
    super("this replica doesn't hold the shard's claim");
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

// The holder's appends, inside `ReplicaShard.writing`. Each starts right after
// the last entry the state applied, or after the writer's own append before
// it, so an append that a newer holder fenced fails rather than landing twice.
export class ReplicaWriter {
  private readonly shard: ReplicaShard<State>;

  // Where the next append starts.
  private next: number;

  appended = false;

  constructor(shard: ReplicaShard<State>, next: number) {
    this.shard = shard;
    this.next = next;
  }

  // Throws `NotHolder` or `Busy` if the entry isn't in the shard, and
  // `UnknownOutcome` if nobody knows.
  async append(entry: Uint8Array | string, options: Retried = {}): Promise<Appended> {
    this.appended = true;
    try {
      const appended = await this.shard.ledger.append(entry, { ...options, expectNext: this.next });
      this.next = appended.index + 1;
      return appended;
    } catch (error) {
      throw this.shard.refused(error);
    }
  }
}

export interface ReplicaOptions {
  // What whoever asks for a shard's holder gets, such as this replica's
  // address.
  data?: string;
  // The holder stores a snapshot after so many entries, or bytes of them.
  snapshotEvery?: number;
  snapshotBytes?: number;
}

type Settings = Required<ReplicaOptions>;

// What a shard needs of its replica.
interface Session {
  readonly settings: Settings;
  // How many requests for the list of shards were sent, and the last of them
  // that was answered.
  asked: number;
  answered: number;
  closed: boolean;
}

// One shard of the ledger on this replica.
export class ReplicaShard<S extends State> {
  readonly ledger: Ledger;

  // The shard as the ledger's list had it when this replica got it.
  readonly listed: ListedLedgerShard;

  readonly state: S;

  // What Capsid wants this replica to do with the shard.
  role: AssignedLedgerShard['role'] | undefined;

  // The state follows the shard, so this replica could serve it.
  ready = false;

  // Set once the state has the last entry that the shard gets.
  ended: LedgerEnd | undefined;

  private readonly session: Session;

  private closed = false;

  private readonly lock = new Lock();

  // Whose work runs inside the lock.
  private readonly inside = new AsyncLocalStorage<true>();

  // The newest epoch that an entry had.
  private seen = 0;

  // A claim after this request for the list was lost, so only a later answer
  // says whether this replica is still to hold the shard.
  private doubt = 0;

  // Until when to wait for the release of the holder before.
  private releaseBy = 0;

  // The state didn't take the last entries that it was given.
  private failing = false;

  private tending: Promise<void> | undefined;

  private storing: Promise<void> | undefined;

  private snapshotAt = 0;

  private bytesSince = 0;

  // The next snapshot is due whatever came since the last.
  private due: boolean;

  constructor(
    session: Session,
    ledger: Ledger,
    listed: ListedLedgerShard,
    state: S,
    options: { derived: boolean },
  ) {
    this.session = session;
    this.ledger = ledger;
    this.listed = listed;
    this.state = state;
    // Only its parent's entries have what such a shard started with.
    this.due = options.derived;
  }

  get number(): number {
    return this.ledger.number;
  }

  // Whether this replica has the shard's claim, as far as it knows.
  get holding(): boolean {
    return this.ledger.epoch !== undefined;
  }

  private async locked<T>(work: () => Promise<T>): Promise<T> {
    if (this.inside.getStore()) {
      throw new InvalidInput('this waits for the end of `writing`, so it cannot run inside');
    }
    return this.lock.run(() => this.inside.run(true, work));
  }

  assign(row: AssignedLedgerShard | undefined): void {
    this.role = row?.role;
    this.releaseBy = deadline((row?.release_ms ?? 0) / 1000);
  }

  private lost(): void {
    this.ledger.epoch = undefined;
    this.doubt = this.session.asked;
  }

  // What a failed write means for this replica: whether it has lost its claim,
  // or an entry came that its state doesn't have yet.
  refused(error: unknown): unknown {
    if (error instanceof StorageFull) {
      this.due = true;
    }
    if (!(error instanceof Conflict)) {
      return error;
    }
    const { details } = error;
    if (details.cause === 'expect_next') {
      return new Busy(error.reason, { status: error.status, details, cause: error });
    }
    this.lost();
    return new NotHolder(details.holder as Holder | undefined);
  }

  private checkOpen(): void {
    if (this.closed || this.session.closed) {
      throw new Busy(`this replica has closed shard ${this.number}`);
    }
  }

  // Applies what a read from `start` brought, unless the state has moved.
  private async take(start: number, page: Page): Promise<void> {
    this.checkOpen();
    if ((await this.state.applied()) + 1 !== start) {
      return;
    }
    if (page.trimmed !== null) {
      await this.state.restore(await this.ledger.snapshot(page.trimmed.index));
      this.snapshotAt = page.trimmed.index;
      this.bytesSince = 0;
    } else if (page.entries.length > 0) {
      // A claim's data is for those who ask for the holder.
      const written = page.entries.filter((entry) => entry.kind === 'data');
      const last = start + page.entries.length - 1;
      await this.state.apply(written, last);
      const applied = await this.state.applied();
      if (applied !== last) {
        throw new InvalidInput(`the state was given index ${last}, and says it applied ${applied}`);
      }
      for (const entry of page.entries) {
        this.seen = Math.max(this.seen, entry.epoch);
        this.bytesSince += entry.size_bytes;
      }
      if (this.ledger.epoch !== undefined && this.ledger.epoch < this.seen) {
        this.lost();
      }
    }
    if (page.ended !== null && (await this.state.applied()) >= page.ended.index) {
      this.ended = page.ended;
      this.ledger.epoch = undefined;
    }
  }

  // Applies a page of a read that ran outside the lock.
  async follow(start: number, page: Page): Promise<void> {
    await this.locked(async () => {
      try {
        await this.take(start, page);
      } catch (error) {
        this.ready = false;
        this.failing = true;
        throw error;
      }
    });
  }

  // Applies the entries through `index`, and those that come with them.
  private async reach(index: number, end: number): Promise<void> {
    for (;;) {
      const applied = await this.state.applied();
      if (applied >= index) {
        return;
      }
      this.checkOpen();
      const wait = Math.min((end - now()) / 1000, TURN);
      if (wait <= 0) {
        throw new TimedOut(`the replica applied ${applied} of shard ${this.number}, not ${index}`);
      }
      await this.follow(applied + 1, await this.ledger.read({ from: applied + 1, wait }));
    }
  }

  // Waits until the state has applied `index`, such as one a client got back
  // from a write.
  waitFor(index: number, options: { timeout?: number } = {}): Promise<void> {
    return this.reach(index, deadline(options.timeout ?? MAX_WAIT));
  }

  // Waits until the state holds every entry acknowledged before the call. If
  // the shard then has `ended`, its successors may hold newer ones.
  async barrier(options: { timeout?: number } = {}): Promise<void> {
    const end = deadline(options.timeout ?? MAX_WAIT);
    const { next } = await this.ledger.tail();
    await this.reach(next - 1, end);
  }

  // Loads the state until it has every entry acknowledged before the call.
  async load(): Promise<void> {
    const { next, snapshot } = await this.ledger.tail();
    this.snapshotAt = snapshot?.index ?? 0;
    await this.reach(next - 1, Number.POSITIVE_INFINITY);
    this.failing = false;
    this.ready = true;
  }

  // Loads the state until it has the shard's last entry.
  async finish(): Promise<void> {
    while (this.ended === undefined) {
      this.checkOpen();
      const start = (await this.state.applied()) + 1;
      await this.follow(start, await this.ledger.read({ from: start, wait: TURN }));
    }
  }

  // Runs `work` as the shard's holder, with every entry applied, to append
  // through the writer; no other entry is applied meanwhile. If `work` appends
  // nothing, the replica makes sure afterwards that it had seen everything, so
  // what `work` read was true.
  //
  // Throws `NotHolder` on a replica that doesn't hold the claim.
  writing<T>(work: (writer: ReplicaWriter) => Promise<T>): Promise<T> {
    return this.locked(async () => {
      await this.settle();
      const writer = new ReplicaWriter(this, (await this.state.applied()) + 1);
      const result = await work(writer);
      if (!writer.appended) {
        await this.confirm();
      }
      return result;
    });
  }

  // Applies every entry before the holder's next one.
  private async settle(): Promise<void> {
    this.checkOpen();
    if (!this.holding || this.role !== 'hold') {
      throw new NotHolder((await this.ledger.tail()).holder ?? undefined);
    }
    for (;;) {
      const start = (await this.state.applied()) + 1;
      const page = await this.ledger.read({ from: start });
      await this.take(start, page);
      if (page.trimmed === null && page.entries.length === 0) {
        break;
      }
    }
    if (!this.holding) {
      throw new NotHolder((await this.ledger.tail()).holder ?? undefined);
    }
  }

  // A read can come from a worker that was cut off, and `tail` can't.
  private async confirm(): Promise<void> {
    const { epoch, holder, next } = await this.ledger.tail();
    if (epoch !== this.ledger.epoch) {
      this.lost();
      throw new NotHolder(holder ?? undefined);
    }
    if (next !== (await this.state.applied()) + 1) {
      throw new Busy('the shard got an entry that this replica had not seen');
    }
  }

  // Appends `entry` as the holder and returns its index.
  async propose(entry: Uint8Array | string): Promise<number> {
    return (await this.writing((writer) => writer.append(entry))).index;
  }

  // Ends the shard with an entry after the last one applied, so that the state
  // has what the successors start with.
  async end(successors: number[]): Promise<void> {
    await this.locked(async () => {
      await this.settle();
      const expectNext = (await this.state.applied()) + 1;
      try {
        const { index } = await this.ledger.end({ successors, expectNext });
        this.ended = { index, successors };
      } catch (error) {
        throw this.refused(error);
      }
    });
  }

  // Claims or releases the shard, if one of them is to be done, and stores a
  // snapshot if one is due. What fails starts again after a rest.
  tend(failed: (error: unknown) => void): void {
    const attempt = async (work: () => Promise<void>) => {
      try {
        await work();
      } catch (error) {
        failed(error);
        await sleep(REST);
      }
    };
    this.tending ??= attempt(() => this.act()).finally(() => {
      this.tending = undefined;
    });
    if (this.holding && this.ready) {
      this.storing ??= attempt(() => this.store()).finally(() => {
        this.storing = undefined;
      });
    }
  }

  private async act(): Promise<void> {
    const { closed, answered, settings } = this.session;
    if (closed || this.failing || this.role !== 'hold') {
      if (this.holding) {
        await this.release();
      }
      return;
    }
    if (this.holding || this.ended !== undefined || answered <= this.doubt) {
      return;
    }
    if (now() < this.releaseBy) {
      const { holder } = await this.ledger.tail();
      if (holder && holder.state !== 'stopped') {
        return;
      }
    }
    const { epoch } = await this.ledger.claim({ data: settings.data });
    if (epoch < this.seen) {
      this.lost();
    }
  }

  // Gives the claim up once no write is under way, and no entry is applied.
  async release(): Promise<void> {
    await this.locked(async () => {
      if (!this.holding) {
        return;
      }
      try {
        await this.ledger.release();
      } catch (error) {
        // Then it isn't this replica's any more.
        if (!(error instanceof Conflict)) {
          throw error;
        }
      } finally {
        this.lost();
      }
    });
  }

  // Gives up what this replica has of the shard.
  async close(): Promise<void> {
    this.closed = true;
    await Promise.all([this.tending, this.storing]);
    try {
      await this.release();
    } finally {
      await this.state.close?.();
    }
  }

  // Stores a snapshot if one is due.
  private async store(): Promise<void> {
    const { snapshotEvery, snapshotBytes } = this.session.settings;
    const entries = (await this.state.applied()) - this.snapshotAt;
    if (!this.due && entries < snapshotEvery && this.bytesSince < snapshotBytes) {
      return;
    }
    // The holder before may have stored one that this replica didn't hear of.
    const { snapshot } = await this.ledger.tail();
    if (snapshot && snapshot.index > this.snapshotAt) {
      this.snapshotAt = snapshot.index;
      this.bytesSince = 0;
      return;
    }
    await this.storeSnapshot();
  }

  // Stores the state as the shard's snapshot, trims the shard to the oldest
  // snapshot it keeps, and returns the snapshot's index.
  async storeSnapshot(): Promise<number> {
    const [index, data] = await this.locked(async () => {
      this.bytesSince = 0;
      return [await this.state.applied(), await this.state.snapshot()] as const;
    });
    try {
      const stored = Array.isArray(data)
        ? await this.ledger.putSnapshotObjects(index, data)
        : await this.ledger.putSnapshot(index, data);
      this.snapshotAt = stored.index;
      this.due = false;
      await this.ledger.trim(stored.index);
      return stored.index;
    } catch (error) {
      throw this.refused(error);
    }
  }
}

export class Replica<S extends State> {
  readonly ledger: Ledger;

  // The shards that this replica has, by their number. One that Capsid assigned
  // a moment ago comes once its state is made, and one that ended goes once its
  // successors have what they need of it.
  readonly shards = new Map<number, ReplicaShard<S>>();

  // Every shard of the ledger, with its note and holder. It can be a few
  // seconds old.
  listed: ReadonlyMap<number, ListedLedgerShard> = new Map();

  private readonly make: MakeState<S>;

  private readonly session: Session;

  private readonly stop = new AbortController();

  // What Capsid wants this replica to have.
  private assigned = new Map<number, AssignedLedgerShard>();

  // The shards that this replica made in a split and claimed, until Capsid's
  // list has them.
  private readonly adopted = new Map<number, Ledger>();

  // The states that are being made, and the shards that are being loaded.
  private readonly opening = new Map<number, Promise<ReplicaShard<S>>>();

  private readonly loading = new Set<number>();

  private version: string | undefined;

  private listVersion = 0;

  constructor(ledger: Ledger, make: MakeState<S>, options: ReplicaOptions = {}) {
    this.ledger = ledger;
    this.make = make;
    const settings = {
      data: options.data ?? '',
      snapshotEvery: options.snapshotEvery ?? 1000,
      snapshotBytes: options.snapshotBytes ?? 64 * 1024 * 1024,
    };
    this.session = { settings, asked: 0, answered: 0, closed: false };
  }

  shard(number: number): ReplicaShard<S> | undefined {
    return this.shards.get(number);
  }

  // Asks for this replica's shards, and has them served in the background.
  // Throws when the sandbox doesn't bind the ledger with `assign`.
  async start(): Promise<this> {
    try {
      await this.ask(0);
    } catch (error) {
      if (!(error instanceof Busy || error instanceof TimedOut)) {
        throw error;
      }
    }
    void this.forever(() => this.ask(TURN));
    void this.forever(() => this.list());
    void this.forever(() => this.follow());
    void this.forever(() => this.tend());
    return this;
  }

  // Stops the background work, and releases the claims.
  async close(): Promise<void> {
    this.session.closed = true;
    this.stop.abort();
    await Promise.allSettled(this.opening.values());
    await Promise.all(
      Array.from(this.shards.values(), (shard) =>
        shard.close().catch((error) => {
          // A claim that wasn't released ends with the sandbox.
          if (!(error instanceof CapsidError)) {
            throw error;
          }
        }),
      ),
    );
  }

  private readonly report = (error: unknown): void => {
    if (!this.session.closed) {
      console.error(`capsid: the replica of ledger ${this.ledger.name} failed: ${String(error)}`);
    }
  };

  private rest(seconds = REST): Promise<void> {
    return sleep(seconds, this.stop.signal);
  }

  private async forever(work: () => Promise<void>): Promise<void> {
    while (!this.session.closed) {
      try {
        await work();
      } catch (error) {
        this.report(error);
        await this.rest();
      }
    }
  }

  // Says which shards this replica could serve, and takes the list of those
  // that it should have. While nobody answers, it keeps what it has.
  private async ask(wait: number): Promise<void> {
    this.session.asked += 1;
    const { asked } = this.session;
    const ready = [...this.shards.values()].filter((shard) => shard.ready);
    try {
      const list = await this.ledger.assigned({
        after: this.version,
        ready: ready.map((shard) => shard.number),
        wait,
        signal: this.stop.signal,
      });
      this.version = list.version;
      this.assigned = new Map(list.shards.map((row) => [row.shard, row]));
    } catch (error) {
      const refused = error instanceof PermissionDenied || error instanceof NotFound;
      if (asked === 1 || !refused) {
        throw error;
      }
      // A fork of a replica isn't one of the service's, and has no shards.
      this.assigned = new Map();
      await this.rest();
    }
    this.session.answered = asked;
    for (const shard of this.shards.values()) {
      this.assign(shard);
    }
  }

  private assign(shard: ReplicaShard<S>): void {
    const row = this.assigned.get(shard.number);
    const parent = shard.listed.parent?.shard;
    if (row !== undefined || parent === undefined || this.assigned.get(parent)?.role !== 'hold') {
      this.adopted.delete(shard.number);
    }
    shard.assign(this.adopted.has(shard.number) ? { shard: shard.number, role: 'hold' } : row);
  }

  private async list(): Promise<void> {
    const list = await this.ledger.shards({
      after: this.listVersion,
      wait: MAX_WAIT,
      signal: this.stop.signal,
    });
    const listed = new Map(list.all ? [] : this.listed);
    for (const shard of list.shards) {
      if (shard.state === 'removed') {
        listed.delete(shard.shard);
      } else {
        listed.set(shard.shard, shard);
      }
    }
    this.listed = listed;
    this.listVersion = list.version;
  }

  // Applies what came for any of the shards.
  private async follow(): Promise<void> {
    const starts: [number, number][] = [];
    for (const shard of this.shards.values()) {
      if (shard.ready && shard.ended === undefined) {
        starts.push([shard.number, (await shard.state.applied()) + 1]);
      }
    }
    if (starts.length === 0) {
      await this.rest(TICK);
      return;
    }
    const parts: Promise<ShardRead[]>[] = [];
    for (let first = 0; first < starts.length; first += MAX_SHARDS) {
      const part = new Map(starts.slice(first, first + MAX_SHARDS));
      parts.push(this.ledger.readShards(part, { wait: TURN, signal: this.stop.signal }));
    }
    const reads = (await Promise.all(parts)).flat();
    const from = new Map(starts);
    await Promise.all(
      reads.map(async ({ shard, page }) => {
        const start = from.get(shard);
        if (page !== undefined && start !== undefined) {
          await this.shards.get(shard)?.follow(start, page).catch(this.report);
        }
      }),
    );
    // A shard without an answer, whose sequencer moves, ends the wait at once.
    if (reads.some((read) => read.failure !== undefined)) {
      await this.rest(TICK);
    }
  }

  private async tend(): Promise<void> {
    await this.rest(TICK);
    if (this.session.closed) {
      return;
    }
    for (const number of this.assigned.keys()) {
      this.load(number);
    }
    for (const shard of this.shards.values()) {
      shard.tend(this.report);
      if (shard.role === undefined && !shard.holding && !this.needs(shard.number)) {
        this.shards.delete(shard.number);
        void shard.close().catch(this.report);
      }
    }
  }

  // Whether something here still works with the state of a shard that this
  // replica isn't to have any more.
  private needs(number: number): boolean {
    return (
      this.loading.has(number) ||
      [...this.assigned.keys()].some((other) => {
        const listed = this.listed.get(other);
        return !this.shards.has(other) && (!listed || listed.parent?.shard === number);
      })
    );
  }

  private load(number: number): void {
    if (this.loading.has(number) || this.shards.get(number)?.ready) {
      return;
    }
    this.loading.add(number);
    void this.open(number)
      .then((shard) => shard.load())
      .catch((error) => {
        this.report(error);
        return this.rest();
      })
      .finally(() => this.loading.delete(number));
  }

  // The shard with its state, which may lack entries.
  private open(number: number): Promise<ReplicaShard<S>> {
    const shard = this.shards.get(number);
    if (shard !== undefined) {
      return Promise.resolve(shard);
    }
    let opening = this.opening.get(number);
    if (opening === undefined) {
      opening = this.create(number).finally(() => this.opening.delete(number));
      this.opening.set(number, opening);
    }
    return opening;
  }

  private async create(number: number): Promise<ReplicaShard<S>> {
    const listed = await this.find(number);
    const parent = listed.parent?.shard;
    if (parent === undefined) {
      return this.add(listed, await this.make(listed), false);
    }
    // The entries of such a shard don't say what it started with.
    const ledger = this.ledger.shard(number);
    const snapshot = (await ledger.snapshots()).at(-1);
    if (snapshot === undefined) {
      const source = await this.open(parent);
      await source.finish();
      return this.add(listed, await this.make(listed, source.state), true);
    }
    const state = await this.make(listed);
    if ((await state.applied()) === 0) {
      await state.restore(await ledger.snapshot(snapshot.index));
    }
    return this.add(listed, state, false);
  }

  private add(listed: ListedLedgerShard, state: S, derived: boolean): ReplicaShard<S> {
    const ledger = this.adopted.get(listed.shard) ?? this.ledger.shard(listed.shard);
    const shard = new ReplicaShard(this.session, ledger, listed, state, { derived });
    this.assign(shard);
    this.shards.set(shard.number, shard);
    return shard;
  }

  private async find(number: number): Promise<ListedLedgerShard> {
    for (;;) {
      const listed = this.listed.get(number);
      if (listed !== undefined) {
        return listed;
      }
      if (this.session.closed) {
        throw new Busy('the replica is closed');
      }
      await this.rest(TICK);
    }
  }

  // Ends `shard`, which this replica holds, and has a new shard for each of
  // `notes` take over from it. Each starts with the state that `make` takes from
  // the one of `shard`, and this replica holds them all. Before the end, the new
  // shards are made and claimed while `shard` still takes writes. If this fails,
  // `shard` stays as it is, unless the outcome is unknown.
  async split(shard: ReplicaShard<S>, notes: string[]): Promise<ReplicaShard<S>[]> {
    if (!shard.holding) {
      throw new NotHolder((await shard.ledger.tail()).holder ?? undefined);
    }
    const created = await shard.ledger.createSuccessors(notes).catch((error) => {
      throw shard.refused(error);
    });
    const numbers = created.map((each) => each.shard);
    try {
      for (const number of numbers) {
        const ledger = this.ledger.shard(number);
        await ledger.claim({ data: this.session.settings.data });
        this.adopted.set(number, ledger);
      }
      await shard.end(numbers);
    } catch (error) {
      for (const number of numbers) {
        this.adopted.delete(number);
      }
      throw error;
    }
    this.listed = new Map([...created.map((each) => [each.shard, each] as const), ...this.listed]);
    return Promise.all(
      numbers.map(async (number) => {
        const child = await this.open(number);
        await child.load();
        return child;
      }),
    );
  }
}
