// Ledgers from inside a sandbox: logs of byte entries kept on up to three
// workers. A sandbox that claims a ledger is its only writer until it
// releases it or another claims it, and every later write carries the
// claim's epoch.
//
// A refused write throws `Conflict`, whose `details` say why in `cause`, such
// as `expect_next` or `not_holder`, with the ledger's `next`, `epoch`, and
// `holder` at that moment.

import { Busy, CapsidError, InvalidInput, TimedOut } from '../errors.ts';
import { decodeFrames } from '../frame.ts';
import type {
  Appended,
  Claimed,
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
import { deadline, milliseconds, sleep } from '../time.ts';
import type { Query, Transport } from '../transport.ts';
import { type Retried, requestHeaders } from './request.ts';

// How long a write is sent again under its request ID while nobody knows its
// outcome or the ledger is busy; the ledger recognizes a retry for 60 s.
const RETRY_TIMEOUT = 30;

const RETRY_INTERVAL = 0.5;

// The sandbox has no guest API, or ended.
const NO_GUEST_API = new Set(['ENOENT', 'ECONNREFUSED']);

export type { Appended, Claimed, SnapshotObject, SnapshotRef, Tail, Trimmed, Writer };

// The longest a read waits for entries.
export const MAX_WAIT = MAX_LEDGER_WAIT_MS / 1000;

// A write that nobody can tell the outcome of: the ledger may hold it, or get
// it later.
export class UnknownOutcome extends TimedOut {}

function reached(failure: CapsidError): boolean {
  const cause = failure.cause as { code?: string } | undefined;
  return !NO_GUEST_API.has(cause?.code ?? '');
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
  generation: number;
  // Set when the first entry asked for is gone: the snapshot that has what it
  // did. The page then has no entries.
  trimmed: SnapshotRef | null;
  entries: Entry[];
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
  // busy or nobody knows the outcome, for up to `RETRY_TIMEOUT` seconds.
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
        'content-type': options.contentType ?? 'application/octet-stream',
      },
    };
    const end = deadline(RETRY_TIMEOUT);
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
      } else if (!(failure instanceof Busy)) {
        throw failure;
      }
      const wait =
        typeof details.retry_after_ms === 'number' ? details.retry_after_ms / 1000 : RETRY_INTERVAL;
      if (Date.now() + milliseconds(wait) >= end) {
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
        from: options.from ?? 1,
        limit: options.limit,
        wait_ms: milliseconds(Math.min(options.wait ?? 0, MAX_WAIT)),
      },
    });
    const [head, ...bodies] = decodeFrames(reply.body);
    const page = JSON.parse(head.toString()) as Omit<Page, 'entries' | 'trimmed'> & {
      trimmed?: SnapshotRef;
      entries: Omit<Entry, 'data'>[];
    };
    return {
      next: page.next,
      tail: page.tail,
      generation: page.generation,
      trimmed: page.trimmed ?? null,
      entries: page.entries.map((header, index) => ({ ...header, data: bodies[index] })),
    };
  }

  // Every entry from `from` on, forever. When the next one was trimmed, the
  // snapshot that has what it did comes in its place, and then the entries
  // after the snapshot.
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
    }
  }

  // Where the ledger ends, which a majority of its replicas confirm: every
  // entry acknowledged before the call is below `next`.
  tail(): Promise<Tail> {
    return this.transport.call('GET', this.route('/tail'));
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
  // The entries after the oldest snapshot that the ledger keeps stay, and so
  // do those of the last 60 s.
  trim(through: number): Promise<Trimmed> {
    return this.write('POST', '/trim', { query: { through, epoch: this.epoch } });
  }
}
