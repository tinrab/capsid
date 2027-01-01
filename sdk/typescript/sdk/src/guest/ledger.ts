// Ledgers from inside a sandbox: logs of byte entries kept on up to three
// workers. A sandbox that claims a ledger is its only writer until it
// releases it or another claims it, and every later write carries the
// claim's epoch.
//
// A refused write throws `Conflict`, whose `details` say why in `cause`, such
// as `expect_next` or `not_holder`, with the ledger's `next`, `epoch`, and
// `holder` at that moment.
//
// A ledger can have several shards, each a log with its own claim and
// snapshots. Everything here is about shard 0 unless `shard` chose another.

import { randomUUID } from 'node:crypto';

import { Busy, CapsidError, fromFields, InvalidInput, TimedOut } from '../errors.ts';
import { decodeFrames, encodeFrame } from '../frame.ts';
import type {
  Appended,
  AssignedLedgerShard,
  AssignedLedgerShards,
  Claimed,
  CreateShardsRequest,
  LedgerAppendTo,
  LedgerAssignmentRequest,
  LedgerEnd,
  LedgerReadRequest,
  LedgerReaderReport,
  LedgerShardAppend,
  LedgerShardList,
  LedgerShardRead,
  LedgerShardTail,
  LedgerTailRequest,
  ListedLedgerShard,
  NewLedgerShard,
  PageHeader,
  SnapshotObject,
  SnapshotRef,
  Tail,
  Trimmed,
  Writer,
} from '../generated/api.ts';
import {
  MAX_LEDGER_WAIT_MS,
  SNAPSHOT_DIGEST_HEADER,
  SNAPSHOT_INDEX_HEADER,
  SNAPSHOT_OBJECTS_TYPE,
} from '../generated/constants.ts';
import { segment } from '../route.ts';
import { deadline, milliseconds, now, sleep } from '../time.ts';
import type { Query, Transport } from '../transport.ts';
import { type Retried, requestHeaders } from './request.ts';

// How long a write is sent again under its request ID while nobody knows its
// outcome or the ledger is busy; the ledger recognizes a retry for 60 s.
const RETRY_TIMEOUT = 30;

const RETRY_INTERVAL = 0.5;

const ENTRIES = 'application/x-capsid-entries';

// The sandbox has no guest API, or ended.
const NO_GUEST_API = new Set(['ENOENT', 'ECONNREFUSED']);

export type {
  Appended,
  AssignedLedgerShard,
  AssignedLedgerShards,
  Claimed,
  LedgerEnd,
  LedgerShardList,
  ListedLedgerShard,
  SnapshotObject,
  SnapshotRef,
  Tail,
  Trimmed,
  Writer,
};

// The longest a read waits for entries.
export const MAX_WAIT = MAX_LEDGER_WAIT_MS / 1000;

// How many shards one request can name.
export const MAX_SHARDS = 1000;

// A write that nobody can tell the outcome of: the ledger may hold it, or get
// it later.
export class UnknownOutcome extends TimedOut {}

function reached(failure: CapsidError): boolean {
  const cause = failure.cause as { code?: string } | undefined;
  return !NO_GUEST_API.has(cause?.code ?? '');
}

export type Entry = PageHeader['entries'][number] & { data: Buffer };

export interface Page {
  next: number;
  tail: number;
  generation: number;
  // Set when the first entry asked for is gone: the snapshot that has what it
  // did. The page then has no entries.
  trimmed: SnapshotRef | null;
  // Set once the shard ended: nothing comes after that index.
  ended: LedgerEnd | null;
  entries: Entry[];
}

export interface Snapshot {
  index: number;
  digest: string;
  objects: boolean;
  data: Buffer;
}

// What `readShards` says of one shard: a page, or why it didn't answer.
export interface ShardRead {
  shard: number;
  page?: Page;
  failure?: CapsidError;
}

export interface ShardTail {
  shard: number;
  tail?: Tail;
  failure?: CapsidError;
}

// One entry of `appendAll`. The same `requestId` asks again for one whose
// outcome isn't known.
export interface AppendTo {
  shard: number;
  data: Uint8Array | string;
  epoch?: number;
  expectNext?: number;
  requestId?: string;
}

// What came of one entry of `appendAll`: it was appended, or refused with a
// failure, or not written since the one at the position `after`, for the same
// shard, wasn't.
export interface ShardAppend {
  requestId: string;
  appended?: Appended;
  failure?: CapsidError;
  after?: number;
}

function pageOf(header: PageHeader, bodies: Iterator<Buffer>): Page {
  return {
    next: header.next,
    tail: header.tail,
    generation: header.generation,
    trimmed: header.trimmed ?? null,
    ended: header.ended ?? null,
    entries: header.entries.map((entry) => ({ ...entry, data: bodies.next().value as Buffer })),
  };
}

// A shard of a ledger bound to this sandbox, by its binding name: the first
// one, which is the only one of most ledgers, unless `shard` chose another.
// After `claim`, it keeps the epoch and sends it with every write.
export class Ledger {
  private readonly transport: Transport;

  readonly name: string;

  readonly number: number;

  epoch: number | undefined;

  constructor(transport: Transport, name: string, number = 0) {
    this.transport = transport;
    this.name = name;
    this.number = number;
  }

  // Another shard of this ledger, with a claim of its own.
  shard(number: number): Ledger {
    return new Ledger(this.transport, this.name, number);
  }

  private route(suffix: string): string {
    return `/ledgers/${segment(this.name)}${suffix}`;
  }

  // Sends a write, and again under the same request ID while the ledger is
  // busy or nobody knows the outcome, for up to `RETRY_TIMEOUT` seconds.
  private async write<T>(
    method: string,
    suffix: string,
    options: Retried & { query?: Query; raw?: Uint8Array; contentType?: string },
  ): Promise<T> {
    const request = {
      query: { shard: this.number, ...options.query },
      raw: options.raw ?? new Uint8Array(),
      headers: {
        ...requestHeaders(options),
        'content-type': options.contentType ?? 'application/octet-stream',
      },
    };
    const end = deadline(RETRY_TIMEOUT);
    // The ledger's 60 s pass while this sandbox is captured, too.
    const wallEnd = Date.now() + milliseconds(RETRY_TIMEOUT);
    let unknown: UnknownOutcome | undefined;
    for (;;) {
      let failure: CapsidError;
      try {
        return await this.transport.call<T>(method, this.route(suffix), request);
      } catch (error) {
        if (!(error instanceof CapsidError) || !reached(error)) {
          throw error;
        }
        failure = error;
      }
      const { reason, status, details } = failure;
      if (status === undefined || details.done === 'unknown') {
        failure = unknown = new UnknownOutcome(reason, { status, details, cause: failure });
        // With a cause, asking again brings the same answer.
        if (details.cause !== undefined) {
          throw failure;
        }
        // Past the append rate, it says when to ask again.
      } else if (!(failure instanceof Busy) && details.retry_after_ms === undefined) {
        throw failure;
      }
      const wait =
        typeof details.retry_after_ms === 'number' ? details.retry_after_ms / 1000 : RETRY_INTERVAL;
      const pause = milliseconds(wait);
      if (now() + pause >= end || Date.now() + pause >= wallEnd) {
        throw unknown ?? failure;
      }
      await sleep(wait);
    }
  }

  // Appends `entry`, at most 1 MiB; a string is stored as UTF-8. With
  // `expectNext`, the entry must get that index. Then the same `requestId`
  // always gets the first append's answer again, and without it for 60 s,
  // from any attempt of this sandbox.
  append(
    entry: Uint8Array | string,
    options: { expectNext?: number } & Retried = {},
  ): Promise<Appended> {
    return this.write('POST', '/entries', {
      ...options,
      query: { expect_next: options.expectNext, epoch: this.epoch },
      raw: Buffer.from(entry),
    });
  }

  // The entries from `from`; with `wait`, waits that many seconds for one.
  // When `from` was trimmed, the page has `trimmed` and no entries: load that
  // snapshot, and read on after its index.
  async read(options: { from?: number; limit?: number; wait?: number } = {}): Promise<Page> {
    const reply = await this.transport.read('GET', this.route('/entries'), {
      query: {
        shard: this.number,
        from: options.from ?? 1,
        limit: options.limit,
        wait_ms: milliseconds(Math.min(options.wait ?? 0, MAX_WAIT)),
      },
    });
    const [head, ...bodies] = decodeFrames(reply.body);
    return pageOf(JSON.parse(head.toString()) as PageHeader, bodies.values());
  }

  // Every entry from `from` on, until the shard ends. When the next one was
  // trimmed, the snapshot that has what it did comes in its place, and then
  // the entries after the snapshot.
  async *follow(options: { from?: number } = {}): AsyncGenerator<Entry | { trimmed: SnapshotRef }> {
    let next = options.from ?? 1;
    for (;;) {
      const page = await this.read({ from: next, wait: MAX_WAIT });
      if (page.trimmed !== null) {
        yield { trimmed: page.trimmed };
        next = page.trimmed.index + 1;
        continue;
      }
      yield* page.entries;
      next = page.next;
      if (page.ended !== null && next > page.ended.index) {
        return;
      }
    }
  }

  // Where the ledger ends, which a majority of its replicas confirm: every
  // entry acknowledged before the call is below `next`.
  tail(): Promise<Tail> {
    return this.transport.call('GET', this.route('/tail'), { query: { shard: this.number } });
  }

  // Becomes the ledger's only writer, in a new epoch. With `expectNext`, the
  // claim succeeds only at that index, so of several candidates that read the
  // same tail one wins. Whoever asks for the holder gets `data`, at most 1 KiB,
  // such as this program's address.
  async claim(options: { expectNext?: number; data?: string } & Retried = {}): Promise<Claimed> {
    const claimed = await this.write<Claimed>('POST', '/claim', {
      ...options,
      query: { expect_next: options.expectNext },
      raw: Buffer.from(options.data ?? ''),
    });
    this.epoch = claimed.epoch;
    return claimed;
  }

  // Gives up the claim; until the next claim the ledger takes no writes.
  async release(options: Retried = {}): Promise<Claimed> {
    const released = await this.write<Claimed>('POST', '/release', {
      ...options,
      query: { epoch: this.held() },
    });
    this.epoch = undefined;
    return released;
  }

  // Closes this shard for good, and has `successors` take over from it, which
  // come from `createSuccessors` under the claim that this program holds. A
  // shard that follows another one ends only once it has a snapshot of its own.
  async end(
    options: { successors?: number[]; expectNext?: number } & Retried = {},
  ): Promise<Claimed> {
    const ended = await this.write<Claimed>('POST', '/end', {
      ...options,
      query: { epoch: this.held(), expect_next: options.expectNext },
      raw: Buffer.from(JSON.stringify({ successors: options.successors ?? [] })),
      contentType: 'application/json',
    });
    this.epoch = undefined;
    return ended;
  }

  // The shards of the ledger that changed after version `after`, or all of
  // them; with `wait`, waits that many seconds for a change.
  shards(
    options: { after?: number; wait?: number; signal?: AbortSignal } = {},
  ): Promise<LedgerShardList> {
    return this.transport.call('GET', this.route('/shards'), {
      query: {
        after: options.after ?? 0,
        wait_ms: milliseconds(Math.min(options.wait ?? 0, MAX_WAIT)),
      },
      signal: options.signal,
    });
  }

  // The shards that this replica of a service should have, whose binding of the
  // ledger has `assign`. It says that it could hold those in `ready`, and with
  // `after`, waits up to `wait` seconds, at most 3, for another version. One
  // that doesn't ask for 10 seconds loses its shards.
  assigned(
    options: { after?: string; ready?: number[]; wait?: number; signal?: AbortSignal } = {},
  ): Promise<AssignedLedgerShards> {
    const body: LedgerAssignmentRequest = {
      ledger: this.name,
      after: options.after,
      ready: options.ready,
      wait_ms: milliseconds(options.wait ?? 0),
    };
    return this.transport.call('POST', '/self/shards', { body, signal: options.signal });
  }

  // Creates a shard for each of `notes`, all or none. A note is up to 1 KiB of
  // text that says what the shard is for, such as its range of keys. The same
  // `requestId` returns the same shards.
  createShards(notes: (string | undefined)[], options: Retried = {}): Promise<ListedLedgerShard[]> {
    return this.create(
      notes.map((note) => ({ note })),
      options,
    );
  }

  // Creates shards that are to take over from this one, which this program
  // holds. They can be claimed at once, and take entries after `end`.
  async createSuccessors(
    notes: (string | undefined)[],
    options: Retried = {},
  ): Promise<ListedLedgerShard[]> {
    const parent = { shard: this.number, epoch: this.held() };
    return this.create(
      notes.map((note) => ({ note, parent })),
      options,
    );
  }

  private create(shards: NewLedgerShard[], options: Retried): Promise<ListedLedgerShard[]> {
    const body: CreateShardsRequest = { request_id: options.requestId ?? randomUUID(), shards };
    return this.transport.call('POST', this.route('/shards'), { body });
  }

  private held(): number {
    if (this.epoch === undefined) {
      throw new InvalidInput('this sandbox has not claimed the ledger');
    }
    return this.epoch;
  }

  // The entries of many shards, up to 1,000, each from its own index; with
  // `wait`, waits that many seconds until one of them has some. Only the shards
  // that have entries, were trimmed, ended, or didn't answer are in the reply.
  async readShards(
    starts: Map<number, number>,
    options: { limit?: number; wait?: number; signal?: AbortSignal } = {},
  ): Promise<ShardRead[]> {
    const body: LedgerReadRequest = {
      shards: Array.from(starts, ([shard, from]) => ({ shard, from })),
      wait_ms: milliseconds(Math.min(options.wait ?? 0, MAX_WAIT)),
      limit: options.limit,
    };
    const reply = await this.transport.read('POST', this.route('/read'), {
      body,
      signal: options.signal,
    });
    const [head, ...frames] = decodeFrames(reply.body);
    const bodies = frames.values();
    return (JSON.parse(head.toString()) as LedgerShardRead[]).map((read) =>
      'page' in read
        ? { shard: read.shard, page: pageOf(read.page, bodies) }
        : { shard: read.shard, failure: fromFields({ ...read.failure }) },
    );
  }

  // The `tail` of many shards, up to 1,000.
  async tails(shards: number[]): Promise<ShardTail[]> {
    const body: LedgerTailRequest = { shards };
    const found = await this.transport.call<LedgerShardTail[]>('POST', this.route('/tail'), {
      body,
    });
    return found.map((each) =>
      'tail' in each
        ? { shard: each.shard, tail: each.tail }
        : { shard: each.shard, failure: fromFields({ ...each.failure }) },
    );
  }

  // Says how far this sandbox is, whose binding of the ledger has a `reader`: for
  // each shard, the index of the last entry that it needs no more. The ledger
  // keeps those after it, within its `hold_mib`.
  async report(positions: ReadonlyMap<number, number>): Promise<void> {
    const rows = Array.from(positions, ([shard, index]) => ({ shard, index }));
    // An empty report says that this is the reader.
    for (let first = 0; first < Math.max(rows.length, 1); first += MAX_SHARDS) {
      const body: LedgerReaderReport = { positions: rows.slice(first, first + MAX_SHARDS) };
      await this.transport.call('PUT', this.route('/reader'), { body });
    }
  }

  // Appends up to 1,000 entries, of 4 MiB in all, to one shard or many. Those
  // for one shard are written in their order, up to the first that is refused,
  // and nothing is promised between shards. Nothing is sent again: what came of
  // each entry is in the reply, in the order of `appends`, and never thrown.
  async appendAll(appends: AppendTo[]): Promise<ShardAppend[]> {
    const ids = appends.map((append) => append.requestId ?? randomUUID());
    const head: LedgerAppendTo[] = appends.map((append, index) => ({
      shard: append.shard,
      request_id: ids[index],
      epoch: append.epoch,
      expect_next: append.expectNext,
    }));
    const frames = [JSON.stringify(head), ...appends.map((append) => append.data)];
    const reply = await this.transport.read('POST', this.route('/append'), {
      raw: Buffer.concat(frames.map((frame) => encodeFrame(Buffer.from(frame)))),
      headers: { 'content-type': ENTRIES },
    });
    const lines = reply.body.toString().split('\n').filter(Boolean);
    const outcomes = lines.map((line) => JSON.parse(line) as LedgerShardAppend);
    outcomes.sort((one, other) => one.append - other.append);
    return outcomes.map((outcome) => {
      const requestId = ids[outcome.append];
      if ('appended' in outcome) {
        return { requestId, appended: outcome.appended };
      }
      return 'failed' in outcome
        ? { requestId, failure: fromFields({ ...outcome.failed }) }
        : { requestId, after: outcome.skipped.after };
    });
  }

  // Stores the application's state after every entry through `index`; the
  // ledger may then be trimmed up to `index`.
  putSnapshot(
    index: number,
    data: Uint8Array | string,
    options: Retried = {},
  ): Promise<SnapshotRef> {
    return this.write('PUT', `/snapshots/${index}`, {
      ...options,
      query: { epoch: this.epoch },
      raw: Buffer.from(data),
    });
  }

  // Stores a list of bucket objects as the snapshot at `index`. Each object
  // must have that ETag now, and can't be overwritten or removed while the
  // ledger keeps the snapshot.
  putSnapshotObjects(
    index: number,
    objects: SnapshotObject[],
    options: Retried = {},
  ): Promise<SnapshotRef> {
    return this.write('PUT', `/snapshots/${index}`, {
      ...options,
      query: { epoch: this.epoch },
      raw: Buffer.from(JSON.stringify(objects)),
      contentType: SNAPSHOT_OBJECTS_TYPE,
    });
  }

  // The snapshots the ledger keeps, oldest first.
  snapshots(): Promise<SnapshotRef[]> {
    return this.transport.call('GET', this.route('/snapshots'), {
      query: { shard: this.number },
    });
  }

  // The bytes of the snapshot at `index`, or the latest.
  async snapshot(index: number | 'latest' = 'latest'): Promise<Snapshot> {
    const { headers, body } = await this.transport.read('GET', this.route(`/snapshots/${index}`), {
      query: { shard: this.number },
    });
    return {
      index: Number(headers[SNAPSHOT_INDEX_HEADER]),
      digest: String(headers[SNAPSHOT_DIGEST_HEADER]),
      objects: (headers['content-type'] ?? '').startsWith(SNAPSHOT_OBJECTS_TYPE),
      data: body,
    };
  }

  // Drops the entries through `through`, at most the latest snapshot's index.
  // The entries after the oldest snapshot that the ledger keeps stay, and so
  // do those of the last 60 s.
  trim(through: number): Promise<Trimmed> {
    return this.write('POST', '/trim', { query: { through, epoch: this.epoch } });
  }
}
