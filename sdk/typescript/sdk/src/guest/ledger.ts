// Ledgers from inside a sandbox: logs of byte entries kept on up to three
// workers. A sandbox that claims a ledger is its only writer until it
// releases it or another claims it, and every later write carries the
// claim's epoch.

import { randomUUID } from 'node:crypto';

import { TimedOut, fromBody } from '../errors.ts';
import type { Query, Reply, Transport } from '../transport.ts';
import { guest } from './index.ts';

export const ENTRIES = 'application/x-capsid-entries';

// A snapshot that is a JSON list of bucket objects, which the ledger keeps
// from being overwritten or deleted while it keeps the snapshot.
export const SNAPSHOT_OBJECTS = 'application/x-capsid-snapshot-objects';

const REQUEST_HEADER = 'x-capsid-request-id';
const SNAPSHOT_INDEX_HEADER = 'x-capsid-snapshot-index';
const SNAPSHOT_DIGEST_HEADER = 'x-capsid-snapshot-digest';

// How long a write is sent again under its request ID after a 503, a 504, or
// a dropped connection; the ledger recognizes a retry for 60 s.
const RETRY_FOR_MS = 30_000;
const RETRY_INTERVAL_MS = 500;

// The longest a read waits for entries.
const MAX_WAIT = 30;

// A write whose retries ran out: the ledger may or may not hold it.
export class UnknownOutcome extends TimedOut {}

export type Writer = { kind: 'operator' } | { kind: 'attempt'; instance: string; attempt: string };

export interface Appended {
  start: number;
  end: number;
  tail: number;
  epoch: number;
}

export interface SnapshotRef {
  index: number;
  size_bytes: number;
  digest: string;
  epoch: number;
  holder?: Writer;
  objects?: boolean;
}

// A bucket object a snapshot names, at the ETag it had.
export interface SnapshotObject {
  bucket: string;
  key: string;
  etag: string;
}

export interface Entry {
  index: number;
  generation: number;
  epoch: number;
  kind: 'data' | 'claim' | 'release';
  writer: Writer;
  request: string;
  committed_ms: number;
  size_bytes: number;
  data: Buffer;
}

export interface Page {
  next: number;
  tail: number;
  // Set when the read started below the trim point: the entries follow the
  // snapshot's index.
  snapshot: SnapshotRef | null;
  entries: Entry[];
}

export interface Tail {
  first: number;
  next: number;
  epoch: number;
  holder?: { writer: Writer; state: 'running' | 'stopped' | 'unknown' };
  snapshot?: SnapshotRef;
}

export interface Snapshot {
  index: number;
  digest: string;
  objects: boolean;
  data: Buffer;
}

export function encodeFrames(frames: Uint8Array[]): Buffer {
  return Buffer.concat(
    frames.flatMap((frame) => {
      const length = Buffer.alloc(4);
      length.writeUInt32BE(frame.byteLength);
      return [length, frame];
    }),
  );
}

export function decodeFrames(data: Buffer): Buffer[] {
  const frames: Buffer[] = [];
  let offset = 0;
  while (offset < data.byteLength) {
    if (offset + 4 > data.byteLength) {
      throw new RangeError("a frame's length is cut short");
    }
    const length = data.readUInt32BE(offset);
    offset += 4;
    if (offset + length > data.byteLength) {
      throw new RangeError('a frame is cut short');
    }
    frames.push(data.subarray(offset, offset + length));
    offset += length;
  }
  return frames;
}

function bytes(value: Uint8Array | string): Buffer {
  return typeof value === 'string' ? Buffer.from(value) : Buffer.from(value);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// A ledger bound to this sandbox, by its binding name. After `claim`, it
// keeps the epoch and sends it with every write.
export class Ledger {
  readonly name: string;

  epoch: number | undefined;

  private readonly transport: Transport;

  constructor(name: string, transport?: Transport) {
    this.name = name;
    this.transport = guest(transport);
  }

  private path(route: string): string {
    return `/ledgers/${encodeURIComponent(this.name)}${route}`;
  }

  private async get(route: string, query: Query = {}): Promise<Reply> {
    const reply = await this.transport.send('GET', this.path(route), { query });
    if (reply.status < 200 || reply.status >= 300) {
      throw fromBody(reply.body, reply.status);
    }
    return reply;
  }

  // Sends a write, and again under the same request ID while the ledger is
  // busy or the connection drops, for up to `RETRY_FOR_MS`.
  private async write<T>(
    method: string,
    route: string,
    query: Query,
    raw: Uint8Array,
    contentType: string,
    requestId: string | undefined,
  ): Promise<T> {
    const headers = { [REQUEST_HEADER]: requestId ?? randomUUID(), 'content-type': contentType };
    const deadline = Date.now() + RETRY_FOR_MS;
    for (;;) {
      let reply: Reply;
      try {
        reply = await this.transport.send(method, this.path(route), { query, raw, headers });
      } catch (error) {
        if (Date.now() >= deadline) {
          throw new UnknownOutcome('timed_out', `the connection failed: ${String(error)}`);
        }
        await sleep(RETRY_INTERVAL_MS);
        continue;
      }
      if (reply.status >= 200 && reply.status < 300) {
        return JSON.parse(reply.body.toString() || 'null') as T;
      }
      const refused = fromBody(reply.body, reply.status);
      if (reply.status !== 503 && reply.status !== 504) {
        throw refused;
      }
      if (Date.now() >= deadline) {
        throw new UnknownOutcome('timed_out', refused.reason, reply.status, refused.details);
      }
      await sleep(RETRY_INTERVAL_MS);
    }
  }

  // Appends the entries as one batch, at consecutive indexes; strings are
  // stored as UTF-8. With `expectNext`, the batch must start at that index.
  // The same `requestId` again within 60 s, from any attempt of this
  // sandbox, answers the first append.
  append(
    entries: (Uint8Array | string)[],
    options: { expectNext?: number; requestId?: string } = {},
  ): Promise<Appended> {
    if (entries.length === 0) {
      throw new RangeError('an append holds at least one entry');
    }
    return this.write(
      'POST',
      '/entries',
      { expect_next: options.expectNext, epoch: this.epoch },
      encodeFrames(entries.map(bytes)),
      ENTRIES,
      options.requestId,
    );
  }

  // The entries from `from`; with `wait`, waits that many seconds for one.
  async read(options: { from?: number; limit?: number; wait?: number } = {}): Promise<Page> {
    const wait = Math.min(options.wait ?? 0, MAX_WAIT);
    const reply = await this.get('/entries', {
      from: options.from ?? 1,
      limit: options.limit,
      wait_ms: Math.round(wait * 1000),
    });
    const [head, ...bodies] = decodeFrames(reply.body);
    const page = JSON.parse(head.toString()) as Omit<Page, 'entries' | 'snapshot'> & {
      snapshot?: SnapshotRef;
      entries: Omit<Entry, 'data'>[];
    };
    return {
      next: page.next,
      tail: page.tail,
      snapshot: page.snapshot ?? null,
      entries: page.entries.map((header, index) => ({ ...header, data: bodies[index] })),
    };
  }

  // Every entry from `from` on, forever; when `from` was trimmed, the
  // snapshot that replaces the entries comes first.
  async *follow(from = 1): AsyncGenerator<Entry | { snapshot: SnapshotRef }> {
    let next = from;
    for (;;) {
      const page = await this.read({ from: next, wait: MAX_WAIT });
      if (page.snapshot !== null) {
        yield { snapshot: page.snapshot };
      }
      yield* page.entries;
      next = page.next;
    }
  }

  // Where the ledger ends. With `linearizable`, a majority of its replicas
  // confirmed it, so every entry acknowledged before the call is below
  // `next`.
  async tail(options: { linearizable?: boolean } = {}): Promise<Tail> {
    const reply = await this.get('/tail', options.linearizable ? { linearizable: true } : {});
    return JSON.parse(reply.body.toString()) as Tail;
  }

  // Becomes the ledger's only writer and returns the new epoch. With
  // `expectNext`, the claim succeeds only at that index, so of several
  // candidates that read the same tail one wins.
  async claim(options: { expectNext?: number; requestId?: string } = {}): Promise<number> {
    const claimed = await this.write<{ epoch: number }>(
      'POST',
      '/claim',
      { expect_next: options.expectNext },
      new Uint8Array(),
      ENTRIES,
      options.requestId,
    );
    this.epoch = claimed.epoch;
    return claimed.epoch;
  }

  // Gives up the claim; until the next claim the ledger takes no writes.
  async release(requestId?: string): Promise<number> {
    if (this.epoch === undefined) {
      throw new RangeError('the ledger is not claimed by this sandbox');
    }
    const released = await this.write<{ epoch: number }>(
      'POST',
      '/release',
      { epoch: this.epoch },
      new Uint8Array(),
      ENTRIES,
      requestId,
    );
    this.epoch = undefined;
    return released.epoch;
  }

  // Stores the application's state after every entry through `index`; the
  // ledger may then be trimmed up to `index`.
  putSnapshot(index: number, data: Uint8Array | string, requestId?: string): Promise<SnapshotRef> {
    return this.write(
      'PUT',
      `/snapshots/${index}`,
      { epoch: this.epoch },
      bytes(data),
      'application/octet-stream',
      requestId,
    );
  }

  // Stores a list of bucket objects as the snapshot at `index`. Each object
  // must have that ETag now, and can't be overwritten or deleted while the
  // ledger keeps the snapshot.
  putSnapshotObjects(
    index: number,
    objects: SnapshotObject[],
    requestId?: string,
  ): Promise<SnapshotRef> {
    return this.write(
      'PUT',
      `/snapshots/${index}`,
      { epoch: this.epoch },
      Buffer.from(JSON.stringify(objects)),
      SNAPSHOT_OBJECTS,
      requestId,
    );
  }

  // The snapshots the ledger keeps, oldest first.
  async snapshots(): Promise<SnapshotRef[]> {
    const reply = await this.get('/snapshots');
    return JSON.parse(reply.body.toString()) as SnapshotRef[];
  }

  // The bytes of the snapshot at `index`, or the latest.
  async snapshot(index: number | 'latest' = 'latest'): Promise<Snapshot> {
    const reply = await this.get(`/snapshots/${index}`);
    return {
      index: Number(reply.headers[SNAPSHOT_INDEX_HEADER]),
      digest: String(reply.headers[SNAPSHOT_DIGEST_HEADER]),
      objects: (reply.headers['content-type'] ?? '').startsWith(SNAPSHOT_OBJECTS),
      data: reply.body,
    };
  }

  // Drops the entries through `through`, at most the latest snapshot's
  // index, and returns the first index kept, which is after the oldest
  // snapshot the ledger keeps.
  async trim(through: number, requestId?: string): Promise<number> {
    const trimmed = await this.write<{ first: number }>(
      'POST',
      '/trim',
      { through, epoch: this.epoch },
      new Uint8Array(),
      ENTRIES,
      requestId,
    );
    return trimmed.first;
  }
}
