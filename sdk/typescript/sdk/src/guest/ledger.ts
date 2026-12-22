// Ledgers from inside a sandbox: logs of byte entries kept on up to three
// workers. A sandbox that claims a ledger is its only writer until it
// releases it or another claims it, and every later write carries the
// claim's epoch.

import { InvalidInput, TimedOut } from '../errors.ts';
import { decodeFrames, encodeFrames } from '../frame.ts';
import {
  LEDGER_ENTRIES_TYPE,
  MAX_LEDGER_WAIT_MS,
  SNAPSHOT_DIGEST_HEADER,
  SNAPSHOT_INDEX_HEADER,
  SNAPSHOT_OBJECTS_TYPE,
} from '../generated/constants.ts';
import { passes, retried } from '../retry.ts';
import { segment } from '../route.ts';
import { milliseconds } from '../time.ts';
import type { Query, Transport } from '../transport.ts';
import { type Retried, requestHeaders } from './request.ts';

// A ledger that is moving or whose replicas are slow may take the same write
// later, and recognizes its request ID for 60 s.
const PASSING = new Set([503, 504]);

const RETRY_TIMEOUT = 30;

// The longest a read waits for entries.
export const MAX_WAIT = MAX_LEDGER_WAIT_MS / 1000;

// A write whose retries ran out: the ledger may or may not hold it.
export class UnknownOutcome extends TimedOut {}

export type Writer = { kind: 'operator' } | { kind: 'attempt'; instance: string; attempt: string };

export interface Appended {
  start: number;
  end: number;
  tail: number;
  epoch: number;
}

// A claim or a release: the epoch it began, and its entry's index.
export interface Claimed {
  epoch: number;
  index: number;
}

export interface Trimmed {
  // The first index the ledger keeps.
  first: number;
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
  request_id: string;
  committed_at: number;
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

// A ledger bound to this sandbox, by its binding name. After `claim`, it
// keeps the epoch and sends it with every write.
export class Ledger {
  private readonly transport: Transport;

  readonly name: string;

  epoch: number | undefined;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
  }

  private route(suffix: string): string {
    return `/ledgers/${segment(this.name)}${suffix}`;
  }

  // Sends a write, and again under the same request ID while the ledger is
  // busy or the connection drops, for up to `RETRY_TIMEOUT` seconds.
  private async write<T>(
    method: string,
    suffix: string,
    options: Retried & { query?: Query; raw?: Uint8Array; contentType?: string },
  ): Promise<T> {
    const request = {
      query: options.query,
      raw: options.raw ?? new Uint8Array(),
      headers: {
        ...requestHeaders(options),
        'content-type': options.contentType ?? LEDGER_ENTRIES_TYPE,
      },
    };
    try {
      return await retried(
        () => this.transport.call<T>(method, this.route(suffix), request),
        PASSING,
        RETRY_TIMEOUT,
      );
    } catch (error) {
      if (passes(error, PASSING)) {
        const { reason, status, details } = error;
        throw new UnknownOutcome(reason, { status, details, cause: error });
      }
      throw error;
    }
  }

  // Appends the entries as one batch, at consecutive indexes; strings are
  // stored as UTF-8. With `expectNext`, the batch must start at that index.
  // The same `requestId` again within 60 s, from any attempt of this
  // sandbox, answers the first append.
  append(
    entries: (Uint8Array | string)[],
    options: { expectNext?: number } & Retried = {},
  ): Promise<Appended> {
    if (entries.length === 0) {
      throw new InvalidInput('an append holds at least one entry');
    }
    return this.write('POST', '/entries', {
      ...options,
      query: { expect_next: options.expectNext, epoch: this.epoch },
      raw: encodeFrames(entries.map((entry) => Buffer.from(entry))),
    });
  }

  // The entries from `from`; with `wait`, waits that many seconds for one.
  async read(options: { from?: number; limit?: number; wait?: number } = {}): Promise<Page> {
    const reply = await this.transport.read('GET', this.route('/entries'), {
      query: {
        from: options.from ?? 1,
        limit: options.limit,
        wait_ms: milliseconds(Math.min(options.wait ?? 0, MAX_WAIT)),
      },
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
  async *follow(
    options: { from?: number } = {},
  ): AsyncGenerator<Entry | { snapshot: SnapshotRef }> {
    let next = options.from ?? 1;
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
  tail(options: { linearizable?: boolean } = {}): Promise<Tail> {
    return this.transport.call('GET', this.route('/tail'), {
      query: { linearizable: options.linearizable },
    });
  }

  // Becomes the ledger's only writer, in a new epoch. With `expectNext`, the
  // claim succeeds only at that index, so of several candidates that read the
  // same tail one wins.
  async claim(options: { expectNext?: number } & Retried = {}): Promise<Claimed> {
    const claimed = await this.write<Claimed>('POST', '/claim', {
      ...options,
      query: { expect_next: options.expectNext },
    });
    this.epoch = claimed.epoch;
    return claimed;
  }

  // Gives up the claim; until the next claim the ledger takes no writes.
  async release(options: Retried = {}): Promise<Claimed> {
    if (this.epoch === undefined) {
      throw new InvalidInput('this sandbox has not claimed the ledger');
    }
    const released = await this.write<Claimed>('POST', '/release', {
      ...options,
      query: { epoch: this.epoch },
    });
    this.epoch = undefined;
    return released;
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
      contentType: 'application/octet-stream',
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
    return this.transport.call('GET', this.route('/snapshots'));
  }

  // The bytes of the snapshot at `index`, or the latest.
  async snapshot(index: number | 'latest' = 'latest'): Promise<Snapshot> {
    const { headers, body } = await this.transport.read('GET', this.route(`/snapshots/${index}`));
    return {
      index: Number(headers[SNAPSHOT_INDEX_HEADER]),
      digest: String(headers[SNAPSHOT_DIGEST_HEADER]),
      objects: (headers['content-type'] ?? '').startsWith(SNAPSHOT_OBJECTS_TYPE),
      data: body,
    };
  }

  // Drops the entries through `through`, at most the latest snapshot's index.
  // The ledger keeps those after the oldest snapshot it has.
  trim(through: number, options: Retried = {}): Promise<Trimmed> {
    return this.write('POST', '/trim', { ...options, query: { through, epoch: this.epoch } });
  }
}
