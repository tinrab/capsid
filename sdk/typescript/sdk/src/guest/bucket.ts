// Buckets from inside a sandbox: named objects that the project's sandboxes
// share. An object never changes; a put replaces it whole, and is
// acknowledged once two of the three workers that keep its bytes hold them.

import { randomUUID } from 'node:crypto';

import { fromBody } from '../errors.ts';
import type { Query, Request, Transport } from '../transport.ts';
import { guest } from './index.ts';

const REQUEST_HEADER = 'x-capsid-request-id';
const METADATA_PREFIX = 'x-capsid-meta-';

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
  readonly name: string;

  private readonly transport: Transport;

  constructor(name: string, transport?: Transport) {
    this.name = name;
    this.transport = guest(transport);
  }

  private call<T>(method: string, operation: string, request: Request = {}): Promise<T> {
    return this.transport.call(
      method,
      `/buckets/${encodeURIComponent(this.name)}/${operation}`,
      request,
    );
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
      requestId?: string;
    } = {},
  ): Promise<BucketObject> {
    const headers: Record<string, string> = { [REQUEST_HEADER]: options.requestId ?? randomUUID() };
    if (options.contentType !== undefined) {
      headers['content-type'] = options.contentType;
    }
    for (const [name, value] of Object.entries(options.metadata ?? {})) {
      headers[METADATA_PREFIX + name] = value;
    }
    if (options.ifMatch !== undefined) {
      headers['if-match'] = options.ifMatch;
    }
    if (options.ifAbsent) {
      headers['if-none-match'] = '*';
    }
    const raw = typeof data === 'string' ? Buffer.from(data) : data;
    return objectOf(await this.call('PUT', 'objects', { query: { key }, headers, raw }));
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
    const reply = await this.transport.send(
      'GET',
      `/buckets/${encodeURIComponent(this.name)}/objects`,
      { query: { key }, headers },
    );
    if (reply.status < 200 || reply.status >= 300) {
      throw fromBody(reply.body, reply.status);
    }
    return reply.body;
  }

  async head(key: string): Promise<BucketObject> {
    return objectOf(await this.call('GET', 'head', { query: { key } }));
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
    return objectOf(await this.call('POST', 'copy', { body: { request_id: randomUUID(), copy } }));
  }

  // Deletes the object, and returns what was deleted, if anything was.
  async delete(key: string, options: { ifMatch?: string } = {}): Promise<BucketObject | null> {
    const deleted = await this.call<ObjectRecord | null>('DELETE', 'objects', {
      query: { key, if_match: options.ifMatch },
    });
    return deleted === null ? null : objectOf(deleted);
  }

  async page(
    prefix = '',
    options: { delimiter?: string; after?: string; limit?: number } = {},
  ): Promise<Listing> {
    const query: Query = {
      prefix,
      delimiter: options.delimiter,
      after: options.after,
      limit: options.limit,
    };
    const listing = await this.call<{
      objects: ObjectRecord[];
      prefixes?: string[];
      next?: string | null;
    }>('GET', 'list', { query });
    return {
      objects: listing.objects.map(objectOf),
      prefixes: listing.prefixes ?? [],
      next: listing.next ?? null,
    };
  }

  // Every object under `prefix`, in key order, a page at a time.
  async *list(prefix = '', options: { delimiter?: string } = {}): AsyncGenerator<BucketObject> {
    let after: string | undefined;
    for (;;) {
      const listing = await this.page(prefix, { ...options, after });
      yield* listing.objects;
      if (listing.next === null) {
        return;
      }
      after = listing.next;
    }
  }
}

// The names of the buckets the sandbox's launch binds.
export async function buckets(transport?: Transport): Promise<string[]> {
  const bound = await guest(transport).call<{ name: string }[]>('GET', '/buckets');
  return bound.map((bucket) => bucket.name);
}
