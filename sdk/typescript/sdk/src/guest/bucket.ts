// Buckets from inside a sandbox: named objects that the project's sandboxes
// share. An object never changes; a put replaces it whole, and is
// acknowledged once two of the three workers that keep its bytes hold them.

import { randomUUID } from 'node:crypto';

import { NotFound } from '../errors.ts';
import { BUCKET_METADATA_PREFIX } from '../generated/constants.ts';
import { segment } from '../route.ts';
import type { Transport } from '../transport.ts';
import type { Ledger } from './ledger.ts';
import { type Retried, requestHeaders } from './request.ts';

// The most keys that one request removes.
const MAX_REMOVE = 1_000;

export interface BucketObject {
  key: string;
  // The digest in quotes, as `if-match` takes it.
  etag: string;
  size: number;
  content_type: string;
  written_at: number;
  metadata: Record<string, string>;
}

export interface Listing {
  objects: BucketObject[];
  prefixes: string[];
  next: string | null;
}

// An object that `removeMany` left, and why.
export interface Kept {
  key: string;
  failure: string;
  reason: string;
}

export interface Removal {
  removed: number;
  waiting: number;
  kept: Kept[];
}

interface ObjectRecord {
  key: string;
  digest: string;
  bytes: number;
  content_type: string;
  written_at: number;
  metadata?: Record<string, string>;
}

function objectOf(record: ObjectRecord): BucketObject {
  return {
    key: record.key,
    etag: `"${record.digest.replace(/^sha256:/, '')}"`,
    size: record.bytes,
    content_type: record.content_type,
    written_at: record.written_at,
    metadata: record.metadata ?? {},
  };
}

// A bucket that the sandbox's launch binds.
export class Bucket {
  private readonly transport: Transport;

  readonly name: string;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
  }

  private route(suffix: string): string {
    return `/buckets/${segment(this.name)}${suffix}`;
  }

  // Writes `data` as the object `key`. With `ifMatch`, only replaces the
  // object with that ETag; with `ifAbsent`, only writes a key that has none.
  // A retry under the same `requestId` of a put whose answer was lost
  // succeeds, even when its condition no longer holds.
  async put(
    key: string,
    data: Uint8Array | string,
    options: {
      contentType?: string;
      metadata?: Record<string, string>;
      ifMatch?: string;
      ifAbsent?: boolean;
    } & Retried = {},
  ): Promise<BucketObject> {
    const headers = requestHeaders(options);
    if (options.contentType !== undefined) {
      headers['content-type'] = options.contentType;
    }
    for (const [name, value] of Object.entries(options.metadata ?? {})) {
      headers[BUCKET_METADATA_PREFIX + name] = value;
    }
    if (options.ifMatch !== undefined) {
      headers['if-match'] = options.ifMatch;
    }
    if (options.ifAbsent) {
      headers['if-none-match'] = '*';
    }
    const written = await this.transport.call<ObjectRecord>('PUT', this.route('/objects'), {
      query: { key },
      headers,
      raw: Buffer.from(data),
    });
    return objectOf(written);
  }

  // The object's bytes, or those from `range[0]` through `range[1]`.
  async get(
    key: string,
    options: { range?: [number, number | undefined]; ifMatch?: string } = {},
  ): Promise<Buffer> {
    const headers: Record<string, string> = {};
    if (options.range !== undefined) {
      const [start, end] = options.range;
      headers.range = `bytes=${start}-${end ?? ''}`;
    }
    if (options.ifMatch !== undefined) {
      headers['if-match'] = options.ifMatch;
    }
    const reply = await this.transport.read('GET', this.route('/objects'), {
      query: { key },
      headers,
    });
    return reply.body;
  }

  async head(key: string): Promise<BucketObject> {
    return objectOf(await this.transport.call('GET', this.route('/head'), { query: { key } }));
  }

  // Writes another object's bytes under `key`; no bytes move.
  async copy(
    source: string,
    key: string,
    options: { sourceBucket?: string; ifAbsent?: boolean } = {},
  ): Promise<BucketObject> {
    const copy: Record<string, unknown> = {
      source_bucket: options.sourceBucket ?? this.name,
      source_key: source,
      key,
    };
    if (options.ifAbsent) {
      copy.conditions = { if_none_match: { kind: 'any' } };
    }
    const copied = await this.transport.call<ObjectRecord>('POST', this.route('/copy'), {
      body: { request_id: randomUUID(), copy },
    });
    return objectOf(copied);
  }

  // Removes the object, and returns what was removed, if anything was.
  async remove(key: string, options: { ifMatch?: string } = {}): Promise<BucketObject | null> {
    try {
      const removed = await this.transport.call<ObjectRecord>('DELETE', this.route('/objects'), {
        query: { key, if_match: options.ifMatch },
      });
      return objectOf(removed);
    } catch (error) {
      // The failure names the key when the object, not the bucket, is missing.
      if (error instanceof NotFound && error.details.key !== undefined) {
        return null;
      }
      throw error;
    }
  }

  // Removes the objects under `keys`. With `after`, a shard and the index of the
  // entry that dropped them, each stays until the shard is trimmed past that
  // entry and no snapshot names it.
  async removeMany(
    keys: string[],
    options: { after?: { ledger: Ledger; index: number } } = {},
  ): Promise<Removal> {
    const { after } = options;
    const dropped = after && {
      ledger: after.ledger.name,
      shard: after.ledger.number,
      index: after.index,
    };
    const removal: Removal = { removed: 0, waiting: 0, kept: [] };
    for (let start = 0; start < keys.length; start += MAX_REMOVE) {
      const batch = keys.slice(start, start + MAX_REMOVE);
      const deletion = await this.transport.call<{
        deleted: number;
        waiting: number;
        refused?: Kept[];
      }>('POST', this.route('/delete'), { body: { keys: batch, after: dropped } });
      removal.removed += deletion.deleted;
      removal.waiting += deletion.waiting;
      removal.kept.push(...(deletion.refused ?? []));
    }
    return removal;
  }

  // One page of the objects under `prefix`, in key order; `next` is the
  // `after` of the following one.
  async page(
    options: { prefix?: string; delimiter?: string; after?: string; limit?: number } = {},
  ): Promise<Listing> {
    const listing = await this.transport.call<{
      objects: ObjectRecord[];
      prefixes?: string[];
      next?: string | null;
    }>('GET', this.route('/list'), { query: { prefix: '', ...options } });
    return {
      objects: listing.objects.map(objectOf),
      prefixes: listing.prefixes ?? [],
      next: listing.next ?? null,
    };
  }

  // Every object under `prefix`, in key order, a page at a time.
  async *list(options: { prefix?: string; delimiter?: string } = {}): AsyncGenerator<BucketObject> {
    let after: string | undefined;
    do {
      const listing = await this.page({ ...options, after });
      yield* listing.objects;
      after = listing.next ?? undefined;
    } while (after !== undefined);
  }
}
