// A key-value store that spreads its keys over the shards of the `kv` ledger,
// or `KV_LEDGER`. Each shard has a range of keys, which its note says, and
// Capsid says which replica holds it and which one follows it. A replica keeps
// the keys of its shards only in memory: one that gets a shard reads the latest
// snapshot and the entries after it, so the store has no volume.
//
// The holder of a shard takes its writes. It decides a write's condition once
// it has applied every entry before it, so the ledger has only writes that took
// effect. A replica that can't serve a request sends it to the holder, whose
// address is in the data of its claim.
//
// A read waits until its replica has applied every entry that the shard had when
// it was asked, so it sees every write acknowledged before it began. A write
// answers with its version, the shard and the index of its entry, and a read
// that passes it back waits for that write alone.
//
// A write that answers 503 didn't go in, and one that answers 504 may have. A
// client that sends either again with the same `idempotency-key` stores its value
// once: a shard remembers such a key for ten minutes, beside its data.
//
// A shard with more than `KV_SPLIT_BYTES` is split in the middle. Its two
// halves start with what each has of its keys and request IDs.
//
//   GET /kv/KEY               the value, and its version in `etag`
//   GET /kv/KEY?after=VERSION the same, maybe older, but not than this write
//   PUT /kv/KEY               stores the body; answers the version
//     if-match: VERSION       only while the key has this version
//     if-none-match: *        only while the key is absent
//   POST /kv/KEY              adds the body to the value, as a line
//   DELETE /kv/KEY            removes the key
//   GET /kv?from=A&to=B       the keys from A to before B, at most `limit`
//   GET /shards               the shards that this replica has
//   POST /kv-test/split?key=KEY  splits the shard that has the key
//   POST /crash               ends the process at once
//
// `capsid check run kv:8080` tests it with these requests.

import http from 'node:http';
import { setTimeout } from 'node:timers/promises';

import { Busy, InvalidInput, TimedOut } from '@capsidjs/sdk';
import { NotHolder, UnknownOutcome, guest } from '@capsidjs/sdk/guest';
import type { Entry, ListedLedgerShard, ReplicaShard, Snapshot, State } from '@capsidjs/sdk/guest';

const PORT = Number(process.env.KV_PORT ?? '8080');
const LEDGER = process.env.KV_LEDGER ?? 'kv';
const SNAPSHOT_EVERY = Number(process.env.KV_SNAPSHOT_EVERY ?? '1000');
const SPLIT_BYTES = Number(process.env.KV_SPLIT_BYTES ?? String(32 * 1024 * 1024));
const SPLIT_CHECK_MS = 1000;
// Marks a request that another replica forwarded, which isn't forwarded again.
const FORWARDED = 'x-kv-forwarded';
const REQUEST = 'idempotency-key';
// What the holder reads of a request beside its URL and body.
const PASSED = ['if-match', 'if-none-match', REQUEST];
const REQUEST_TTL_MS = 10 * 60_000;
const MAX_LIMIT = 1000;
const FORWARD_TIMEOUT_MS = 60_000;
// How often a request that did nothing is tried, while a shard moves.
const ATTEMPTS = 5;
const RETRY_DELAY_MS = 100;
const READ_TIMEOUT = 10;
// What a connection fails with before it carried anything.
const UNREACHED = new Set(['EAI_AGAIN', 'ECONNREFUSED', 'EHOSTUNREACH', 'ENOTFOUND']);

// The keys of a shard, from `from` to before `to`. Its note has them as JSON, and
// shard 0, which has no note, starts with every key.
interface Range {
  from: string;
  to: string | null;
}

// What an entry says.
interface Change {
  op: 'put' | 'add' | 'delete';
  key: string;
  value: string;
  request?: string;
}

// Entries of two shards can have the same index, so a version has both.
interface Item {
  value: string;
  version: string;
}

// What a request changed, the version it made, and when.
interface Done {
  key: string;
  version: string;
  at: number;
}

interface Answer {
  status: number;
  text?: string;
  version?: string;
}

function rangeOf({ note }: ListedLedgerShard): Range {
  return note ? (JSON.parse(note) as Range) : { from: '', to: null };
}

function inside({ from, to }: Range, key: string): boolean {
  return key >= from && (to === null || key < to);
}

class Keys implements State {
  readonly shard: number;

  readonly range: Range;

  index = 0;

  bytes = 0;

  items = new Map<string, Item>();

  // The newest requests, oldest first.
  requests = new Map<string, Done>();

  constructor(listed: ListedLedgerShard, parent?: Keys) {
    this.shard = listed.shard;
    this.range = rangeOf(listed);
    if (parent !== undefined) {
      this.fill([...parent.items], [...parent.requests]);
    }
  }

  private fill(items: [string, Item][], requests: [string, Done][]) {
    this.items = new Map(items.filter(([key]) => inside(this.range, key)));
    this.requests = new Map(requests.filter(([, { key }]) => inside(this.range, key)));
    this.bytes = 0;
    for (const [key, { value }] of this.items) {
      this.bytes += key.length + value.length;
    }
  }

  applied(): number {
    return this.index;
  }

  apply(entries: Entry[], index: number): void {
    for (const entry of entries) {
      this.change(JSON.parse(entry.data.toString()) as Change, entry);
    }
    // By the ledger's clock, so that every copy forgets the same.
    const oldest = (entries.at(-1)?.committed_at ?? 0) - REQUEST_TTL_MS;
    for (const [request, { at }] of this.requests) {
      if (at >= oldest) {
        break;
      }
      this.requests.delete(request);
    }
    this.index = index;
  }

  version(index: number): string {
    return `${this.shard}.${index}`;
  }

  private change({ op, key, value, request }: Change, { index, committed_at: at }: Entry): void {
    const version = this.version(index);
    const before = this.items.get(key);
    if (before !== undefined) {
      this.bytes -= key.length + before.value.length;
    }
    if (op === 'delete') {
      this.items.delete(key);
    } else {
      const item = { value: (op === 'add' ? (before?.value ?? '') : '') + value, version };
      this.items.set(key, item);
      this.bytes += key.length + item.value.length;
    }
    if (request !== undefined) {
      this.requests.set(request, { key, version, at });
    }
  }

  snapshot(): Uint8Array {
    return Buffer.from(JSON.stringify({ items: [...this.items], requests: [...this.requests] }));
  }

  restore(snapshot: Snapshot): void {
    const { items, requests } = JSON.parse(snapshot.data.toString()) as {
      items: [string, Item][];
      requests: [string, Done][];
    };
    this.fill(items, requests);
    this.index = snapshot.index;
  }

  // The key at which a half of the shard's bytes comes before.
  middle(): string | undefined {
    const keys = [...this.items.keys()].toSorted();
    let before = 0;
    for (const [position, key] of keys.entries()) {
      if (position > 0 && before >= this.bytes / 2) {
        return key;
      }
      before += key.length + (this.items.get(key)?.value.length ?? 0);
    }
    return keys.length > 1 ? keys[keys.length - 1] : undefined;
  }
}

type Shard = ReplicaShard<Keys>;

const self = await guest().identity();
const address = `${self.address}:${PORT}`;
const replica = await guest()
  .replica(LEDGER, (listed, parent?: Keys) => new Keys(listed, parent), {
    data: address,
    snapshotEvery: SNAPSHOT_EVERY,
  })
  .start();

// The shard that takes the writes of the key now. The list of shards can be some
// seconds old, and this replica knows sooner of a split of its own shards.
function owner(key: string): number | undefined {
  const listed = [...replica.listed.values()].filter((each) => inside(rangeOf(each), key));
  let found = listed.find(({ writable }) => writable)?.shard;
  while (found !== undefined) {
    const ended = replica.shard(found)?.ended;
    if (ended === undefined) {
      break;
    }
    found = listed.find(({ shard }) => ended.successors?.includes(shard))?.shard;
  }
  return found;
}

const unavailable = (text: string): Answer => ({ status: 503, text });

const unknown: Answer = { status: 504, text: 'nobody knows whether the write went in' };

async function body(message: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of message) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString();
}

// Sends the request to the holder, and returns its answer.
function forward(request: http.IncomingMessage, sent: string, holder: string): Promise<Answer> {
  return new Promise((resolve) => {
    const fail = (error: NodeJS.ErrnoException) => {
      const harmless = request.method === 'GET' || UNREACHED.has(error.code ?? '');
      resolve(harmless ? unavailable(`the holder gave no answer: ${error.message}`) : unknown);
    };
    const headers: http.OutgoingHttpHeaders = { [FORWARDED]: '1' };
    for (const name of PASSED) {
      if (request.headers[name] !== undefined) {
        headers[name] = request.headers[name];
      }
    }
    const { method } = request;
    const options = { method, headers, agent: false, timeout: FORWARD_TIMEOUT_MS };
    const out = http.request(new URL(request.url ?? '/', `http://${holder}`), options, (answer) => {
      const { statusCode: status = 504 } = answer;
      body(answer).then((text) => resolve({ status, text, version: answer.headers.etag }), fail);
    });
    out.on('timeout', () => out.destroy(new Error('it took too long')));
    out.on('error', fail);
    out.end(sent);
  });
}

// Has `work` answer from this replica's copy of the key's shard, or the holder
// answer in its place.
async function attempt(
  request: http.IncomingMessage,
  key: string,
  sent: string,
  work: (shard: Shard) => Promise<Answer>,
): Promise<Answer> {
  const number = owner(key);
  if (number === undefined) {
    return unavailable('no shard has the key now');
  }
  const shard = replica.shard(number);
  let holder;
  if (shard?.ready) {
    try {
      return await work(shard);
    } catch (error) {
      if (!(error instanceof NotHolder)) {
        throw error;
      }
      ({ holder } = error);
    }
  } else {
    ({ holder } = await replica.ledger.shard(number).tail());
  }
  if (!holder?.data || holder.data === address || request.headers[FORWARDED] !== undefined) {
    return unavailable(`this replica can't serve shard ${number}, and knows no other that can`);
  }
  return forward(request, sent, holder.data);
}

// A request that did nothing is tried again, since shards move and split.
async function routed(
  request: http.IncomingMessage,
  key: string,
  work: (shard: Shard, sent: string) => Promise<Answer>,
): Promise<Answer> {
  const sent = await body(request);
  for (let left = ATTEMPTS; ; left -= 1) {
    const answer = await attempt(request, key, sent, (shard) => work(shard, sent)).catch(failure);
    if (answer.status !== 503 || left === 1 || request.headers[FORWARDED] !== undefined) {
      return answer;
    }
    await setTimeout(RETRY_DELAY_MS);
  }
}

function etag(version: string | undefined): string | undefined {
  return version === undefined ? undefined : `"${version}"`;
}

// Whether the key's version is the one the request expects.
function met(headers: http.IncomingHttpHeaders, version: string | undefined): boolean {
  if (headers['if-none-match'] !== undefined) {
    return version === undefined;
  }
  return headers['if-match'] === undefined || headers['if-match'] === version;
}

// Decides about the change as the holder and appends it, unless its request was
// done before.
function write(request: http.IncomingMessage, op: Change['op'], key: string): Promise<Answer> {
  const { headers } = request;
  const id = headers[REQUEST];
  return routed(request, key, (shard, sent) =>
    shard.writing(async (writer) => {
      const { items, requests } = shard.state;
      const done = typeof id === 'string' ? requests.get(id)?.version : undefined;
      if (done !== undefined) {
        return { status: 200, text: done, version: etag(done) };
      }
      const before = etag(items.get(key)?.version);
      if (!met(headers, before)) {
        return { status: 412, text: 'the key has another version', version: before };
      }
      if (op === 'delete' && before === undefined) {
        return { status: 404, text: 'the key is absent' };
      }
      const change: Change = {
        op,
        key,
        value: op === 'add' ? `${sent}\n` : sent,
        request: typeof id === 'string' ? id : undefined,
      };
      const { index } = await writer.append(JSON.stringify(change));
      const version = shard.state.version(index);
      return { status: 200, text: version, version: etag(version) };
    }),
  );
}

// Waits until the copy has the write that made `version`, or without one, every
// write acknowledged so far.
async function reach(shard: Shard, version: string | null): Promise<void> {
  const [number, index] = (version ?? '').split('.').map(Number);
  if (version === null) {
    await shard.barrier({ timeout: READ_TIMEOUT });
  } else if (number === shard.number) {
    await shard.waitFor(index, { timeout: READ_TIMEOUT });
  } else if (number > shard.number) {
    // A shard that took over from another has a higher number.
    throw new Busy('this replica has not heard of that shard');
  }
  if (shard.ended !== undefined) {
    throw new Busy('the shard was split');
  }
}

function read(request: http.IncomingMessage, key: string, after: string | null): Promise<Answer> {
  return routed(request, key, async (shard) => {
    await reach(shard, after);
    const item = shard.state.items.get(key);
    return item === undefined
      ? { status: 404 }
      : { status: 200, text: item.value, version: etag(item.version) };
  });
}

// A page has keys of one shard, so that all of it is from one moment, and says
// where the next one starts.
function page(request: http.IncomingMessage, query: URLSearchParams): Promise<Answer> {
  const asked = { from: query.get('from') ?? '', to: query.get('to') };
  const limit = Math.min(Number(query.get('limit') ?? MAX_LIMIT), MAX_LIMIT);
  return routed(request, asked.from, async (shard) => {
    await reach(shard, null);
    const { items: kept, range } = shard.state;
    const keys = [...kept.keys()].filter((key) => inside(asked, key)).toSorted();
    const items = keys.slice(0, limit).map((key) => ({ key, value: kept.get(key)?.value }));
    const beyond = range.to !== null && (asked.to === null || range.to < asked.to);
    const next = keys[limit] ?? (beyond ? range.to : null);
    return { status: 200, text: JSON.stringify({ items, next }) };
  });
}

async function split(shard: Shard): Promise<Answer> {
  const { from, to } = shard.state.range;
  const middle = shard.state.middle();
  if (middle === undefined) {
    return { status: 409, text: `shard ${shard.number} has fewer than two keys` };
  }
  const ranges: Range[] = [
    { from, to: middle },
    { from: middle, to },
  ];
  const halves = await replica.split(
    shard,
    ranges.map((range) => JSON.stringify(range)),
  );
  return { status: 200, text: halves.map(({ number }) => number).join(' ') };
}

async function splitLargeShards(): Promise<void> {
  for (;;) {
    await setTimeout(SPLIT_CHECK_MS);
    for (const shard of replica.shards.values()) {
      if (shard.holding && shard.ready && shard.state.bytes > SPLIT_BYTES) {
        await split(shard).catch((error) => console.error(`shard ${shard.number}: ${error}`));
      }
    }
  }
}

function shards(): Answer {
  const rows = [...replica.shards.values()].map(({ number, holding, ready, ended, state }) => ({
    shard: number,
    ...state.range,
    holding,
    ready,
    ended: ended !== undefined,
    keys: state.items.size,
    bytes: state.bytes,
  }));
  return { status: 200, text: JSON.stringify(rows) };
}

async function answer(request: http.IncomingMessage): Promise<Answer> {
  const { pathname, searchParams: query } = new URL(request.url ?? '/', 'http://kv');
  const { method } = request;
  switch (`${method} ${pathname}`) {
    case 'GET /health':
      // Whether it can serve a shard is known to Capsid for each one.
      return { status: 200, text: 'ok' };
    case 'GET /shards':
      return shards();
    case 'GET /kv':
      return page(request, query);
    case 'POST /kv-test/split':
      return routed(request, query.get('key') ?? '', split);
    case 'POST /crash':
      process.exit(1);
  }
  if (!pathname.startsWith('/kv/')) {
    return { status: 404, text: 'there is only /kv' };
  }
  const key = decodeURIComponent(pathname.slice('/kv/'.length));
  switch (method) {
    case 'GET':
      return read(request, key, query.get('after'));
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
    return unknown;
  }
  if (error instanceof Busy || error instanceof TimedOut || error instanceof NotHolder) {
    return unavailable(error.reason);
  }
  if (error instanceof InvalidInput) {
    return { status: 400, text: error.reason };
  }
  return { status: 500, text: String(error) };
}

process.on('SIGTERM', () => {
  void replica.close().finally(() => process.exit());
});
void splitLargeShards();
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
