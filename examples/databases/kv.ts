// A key-value store whose replicas keep their data only in memory, following
// the `kv` ledger, or `KV_LEDGER`. A replica that starts, on any worker, reads
// the latest snapshot and the entries after it, so the store keeps no volume.
//
// The replica that holds the ledger's claim takes writes; another forwards a
// write to it through the private network's holder name, `holder.kv`. The
// holder decides a write's condition once it has applied every entry before
// it, so the ledger has only writes that took effect.
//
// A read waits until its replica has applied every entry the ledger held when
// it asked, so it sees every write acknowledged before it began. A write
// answers with the index of its entry, and a read that passes it back waits
// for that entry alone.
//
// A write that answers 503 didn't go in, and one that answers 504 may have. A
// client that sends either again with the same `x-kv-request` stores its value
// once: the store keeps the newest of these IDs beside the keys, with the
// index each got.
//
//   GET /kv/KEY              the value, and its version in `etag`
//   GET /kv/KEY?index=N      the same, once the replica applied entry N
//   PUT /kv/KEY              stores the body; answers the index
//     if-match: VERSION      only while the key has this version
//     if-none-match: *       only while the key is absent
//   POST /kv/KEY             adds the body to the value, as a line
//   DELETE /kv/KEY           removes the key
//   GET /kv?from=A&to=B      the keys from A to before B, at most `limit`
//   GET /role                holder or follower
//   POST /crash              ends the process at once
//
// `capsid check run kv:8080` tests it with these requests.

import http from 'node:http';

import { Busy, TimedOut } from '@capsidjs/sdk';
import { NotHolder, UnknownOutcome, guest } from '@capsidjs/sdk/guest';
import type { Entry, Snapshot, State } from '@capsidjs/sdk/guest';

const PORT = Number(process.env.KV_PORT ?? '8080');
const LEDGER = process.env.KV_LEDGER ?? 'kv';
const HOLDER = process.env.KV_HOLDER ?? 'http://holder.kv:8080';
const SNAPSHOT_EVERY = Number(process.env.KV_SNAPSHOT_EVERY ?? '1000');
// Marks a write another replica forwarded, which isn't forwarded again.
const FORWARDED = 'x-kv-forwarded';
const REQUEST = 'x-kv-request';
// What the holder reads of a write beside its key and value.
const PASSED = ['if-match', 'if-none-match', REQUEST];
const REQUESTS = 10_000;
const MAX_LIMIT = 1000;
const FORWARD_TIMEOUT_MS = 60_000;
// What a connection fails with before it carried anything.
const UNREACHED = new Set(['EAI_AGAIN', 'ECONNREFUSED', 'EHOSTUNREACH', 'ENOTFOUND']);

// What an entry says.
interface Change {
  op: 'put' | 'add' | 'delete';
  key: string;
  value: string;
  request?: string;
}

interface Item {
  value: string;
  // The index of the entry that changed it last.
  version: number;
}

interface Answer {
  status: number;
  text?: string;
  version?: string;
}

class Memory implements State {
  index = 0;

  items = new Map<string, Item>();

  // The index each of the newest requests got.
  requests = new Map<string, number>();

  applied(): number {
    return this.index;
  }

  apply(entries: Entry[]): void {
    for (const entry of entries) {
      if (entry.kind === 'data') {
        this.change(JSON.parse(entry.data.toString()) as Change, entry.index);
      }
    }
    for (const request of this.requests.keys()) {
      if (this.requests.size <= REQUESTS) {
        break;
      }
      this.requests.delete(request);
    }
    this.index = entries[entries.length - 1].index;
  }

  private change({ op, key, value, request }: Change, index: number): void {
    if (op === 'delete') {
      this.items.delete(key);
    } else {
      const before = op === 'add' ? (this.items.get(key)?.value ?? '') : '';
      this.items.set(key, { value: before + value, version: index });
    }
    if (request !== undefined) {
      this.requests.set(request, index);
    }
  }

  snapshot(): Uint8Array {
    return Buffer.from(JSON.stringify({ items: [...this.items], requests: [...this.requests] }));
  }

  restore(snapshot: Snapshot): void {
    const { items, requests } = JSON.parse(snapshot.data.toString()) as {
      items: [string, Item][];
      requests: [string, number][];
    };
    this.items = new Map(items);
    this.requests = new Map(requests);
    this.index = snapshot.index;
  }
}

const memory = new Memory();
const replica = await guest().replica(LEDGER, memory, { snapshotEvery: SNAPSHOT_EVERY }).start();
// A replica is ready once it holds every write acknowledged before it began.
let ready = false;
void replica.barrier({ timeout: 300 }).then(() => {
  ready = true;
});

async function body(message: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of message) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString();
}

function etag(version: number | undefined): string | undefined {
  return version === undefined ? undefined : `"${version}"`;
}

// Whether the key's version is the one the request expects.
function met(headers: http.IncomingHttpHeaders, version: string | undefined): boolean {
  if (headers['if-none-match'] !== undefined) {
    return version === undefined;
  }
  return headers['if-match'] === undefined || headers['if-match'] === version;
}

// Decides about the change as the holder and appends it, unless its request
// got an index before.
function store(change: Change, headers: http.IncomingHttpHeaders): Promise<Answer> {
  return replica.writing(async (writer) => {
    let index = change.request && memory.requests.get(change.request);
    if (!index) {
      const version = etag(memory.items.get(change.key)?.version);
      if (!met(headers, version)) {
        return { status: 412, text: 'the key has another version', version };
      }
      if (change.op === 'delete' && version === undefined) {
        return { status: 404, text: 'the key is absent' };
      }
      ({ index } = await writer.append(JSON.stringify(change)));
    }
    return { status: 200, text: String(index), version: etag(index) };
  });
}

// Sends the write to the holder and returns its answer.
function forward(request: http.IncomingMessage, value: string): Promise<Answer> {
  return new Promise((resolve, reject) => {
    const headers: http.OutgoingHttpHeaders = { [FORWARDED]: '1' };
    for (const name of PASSED) {
      if (request.headers[name] !== undefined) {
        headers[name] = request.headers[name];
      }
    }
    const sent = http.request(
      new URL(request.url ?? '/', HOLDER),
      {
        method: request.method,
        headers,
        // An open connection would still lead to the holder before this one.
        agent: false,
        timeout: FORWARD_TIMEOUT_MS,
      },
      (response) => {
        const { statusCode: status = 504, headers: answered } = response;
        body(response).then((text) => resolve({ status, text, version: answered.etag }), reject);
      },
    );
    sent.on('timeout', () => sent.destroy(new Error('the holder gave no answer')));
    sent.on('error', reject);
    sent.end(value);
  });
}

async function write(request: http.IncomingMessage, op: Change['op'], key: string) {
  const id = request.headers[REQUEST];
  const sent = await body(request);
  const change: Change = {
    op,
    key,
    value: op === 'add' ? `${sent}\n` : sent,
    request: typeof id === 'string' ? id : undefined,
  };
  try {
    return await store(change, request.headers);
  } catch (error) {
    if (!(error instanceof NotHolder)) {
      throw error;
    }
  }
  if (request.headers[FORWARDED] !== undefined) {
    // The holder moved after the name led here; the client tries again.
    return { status: 503, text: 'this replica no longer holds the ledger' };
  }
  try {
    return await forward(request, sent);
  } catch (error) {
    if (UNREACHED.has((error as NodeJS.ErrnoException).code ?? '')) {
      return { status: 503, text: 'no replica holds the ledger now' };
    }
    return { status: 504, text: 'nobody knows whether the write went in' };
  }
}

async function read(key: string, index: string | null): Promise<Answer> {
  await (index === null ? replica.barrier() : replica.waitFor(Number(index)));
  const item = memory.items.get(key);
  return item === undefined
    ? { status: 404 }
    : { status: 200, text: item.value, version: etag(item.version) };
}

async function range(query: URLSearchParams): Promise<Answer> {
  const from = query.get('from') ?? '';
  const to = query.get('to');
  const limit = Math.min(Number(query.get('limit') ?? MAX_LIMIT), MAX_LIMIT);
  await replica.barrier();
  const keys = [...memory.items.keys()]
    .filter((key) => key >= from && (to === null || key < to))
    .toSorted();
  const items = keys.slice(0, limit).map((key) => ({ key, value: memory.items.get(key)?.value }));
  return { status: 200, text: JSON.stringify({ items, next: keys[limit] ?? null }) };
}

async function answer(request: http.IncomingMessage): Promise<Answer> {
  const { pathname, searchParams } = new URL(request.url ?? '/', 'http://kv');
  const { method } = request;
  if (method === 'GET' && pathname === '/health') {
    return ready ? { status: 200, text: 'ok' } : { status: 503, text: 'catching up' };
  }
  if (method === 'GET' && pathname === '/role') {
    return { status: 200, text: replica.holding ? 'holder' : 'follower' };
  }
  if (method === 'POST' && pathname === '/crash') {
    process.exit(1);
  }
  if (method === 'GET' && pathname === '/kv') {
    return range(searchParams);
  }
  if (!pathname.startsWith('/kv/')) {
    return { status: 404, text: 'there is only /kv' };
  }
  const key = decodeURIComponent(pathname.slice('/kv/'.length));
  switch (method) {
    case 'GET':
      return read(key, searchParams.get('index'));
    case 'PUT':
      return write(request, 'put', key);
    case 'POST':
      return write(request, 'add', key);
    case 'DELETE':
      return write(request, 'delete', key);
    default:
      return { status: 405 };
  }
}

function failure(error: unknown): Answer {
  if (error instanceof UnknownOutcome) {
    return { status: 504, text: 'nobody knows whether the write went in' };
  }
  if (error instanceof Busy || error instanceof TimedOut) {
    return { status: 503, text: error.reason };
  }
  return { status: 500, text: String(error) };
}

http
  .createServer((request, response) => {
    void answer(request)
      .catch(failure)
      .then(({ status, text, version }) => {
        response.writeHead(status, version === undefined ? {} : { etag: version });
        response.end(text);
      });
  })
  .listen(PORT);
