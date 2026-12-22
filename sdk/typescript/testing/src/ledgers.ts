// Ledgers kept in memory, for testing code that uses them without Capsid.
// `FakeLedgers` answers the guest API's ledger routes as Capsid does, for
// several sandboxes at once, each through its own `Guest`.
//
// With a `seed`, it also does what only a moving ledger does, at random but
// the same way for the same seed: it answers a write 503 before taking it,
// 504 after taking it or without, takes the claim away from its holder, and
// trims the entries a snapshot covers, so a reader behind gets the snapshot.
// `stop(sandbox)` tells a sandbox `stopping`, as a handover does.

import { createHash, randomUUID } from 'node:crypto';

import { Guest } from '@capsidjs/sdk/guest';
import {
  LEDGER_ENTRIES_TYPE,
  REQUEST_HEADER,
  SNAPSHOT_DIGEST_HEADER,
  SNAPSHOT_INDEX_HEADER,
  SNAPSHOT_OBJECTS_TYPE,
  type Reply,
  type Request,
  Transport,
  decodeFrames,
  encodeFrames,
} from '@capsidjs/sdk/protocol';

type Json = Record<string, unknown>;

type Answer = [status: number, body: unknown, raw?: Raw];

interface Raw {
  data: Buffer;
  contentType: string;
  headers: Record<string, string>;
}

interface Header {
  index: number;
  generation: number;
  epoch: number;
  kind: 'data' | 'claim' | 'release';
  writer: Json;
  request_id: string;
  committed_at: number;
  size_bytes: number;
}

interface Stored {
  ref: Json & { index: number; digest: string };
  data: Buffer;
  objects: boolean;
}

interface Log {
  entries: { header: Header; data: Buffer }[];
  first: number;
  snapshots: Stored[];
  epoch: number;
  holder: string | undefined;
  receipts: Map<string, { content: string; answer: Answer }>;
}

// The writer of the claims and releases that take a claim away.
const OPERATOR = { kind: 'operator' };

// A small seeded generator (mulberry32), so a seed gives the same faults.
function generator(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

function writer(sandbox: string): Json {
  return { kind: 'attempt', instance: sandbox, attempt: sandbox };
}

function failure(status: number, category: string, reason: string): Answer {
  return [status, { failure: category, reason }];
}

export interface FakeLedgersOptions {
  // Faults happen only with a seed.
  seed?: number;
  // How often each fault happens to a write.
  chance?: number;
}

export class FakeLedgers {
  private readonly logs = new Map<string, Log>();

  private readonly random: (() => number) | undefined;

  private readonly chance: number;

  private readonly lifecycles = new Map<string, Json[]>();

  private readonly stops = new Map<string, { reason: string; answered: boolean }>();

  private waiters: (() => void)[] = [];

  constructor(names: string[], options: FakeLedgersOptions = {}) {
    for (const name of names) {
      this.logs.set(name, {
        entries: [],
        first: 1,
        snapshots: [],
        epoch: 0,
        holder: undefined,
        receipts: new Map(),
      });
    }
    this.random = options.seed === undefined ? undefined : generator(options.seed);
    this.chance = options.chance ?? 0.05;
  }

  // The guest API of `sandbox`, whose instance and attempt are both `sandbox`.
  guest(sandbox: string): Guest {
    return new Guest(new FakeTransport(this, sandbox));
  }

  // The first index the ledger keeps and the next one it gives.
  bounds(name: string): { first: number; next: number } {
    const log = this.log(name);
    return { first: log.first, next: this.next(log) };
  }

  // Tells `sandbox` it is stopping in `deadline` seconds, as a workload with
  // `handover_ms` does.
  stop(sandbox: string, options: { reason?: string; deadline?: number } = {}): void {
    const { reason = 'retire', deadline = 60 } = options;
    this.stops.set(sandbox, { reason, answered: false });
    this.event(sandbox, 'stopping', { reason, deadline_at: deadline * 1000 });
  }

  // Whether `sandbox` answered its stop.
  handedOver(sandbox: string): boolean {
    return this.stops.get(sandbox)?.answered ?? false;
  }

  // Adds a lifecycle event, such as `woke` or `restored`, for `sandbox`.
  event(sandbox: string, kind: string, fields: Json = {}): void {
    const events = this.lifecycles.get(sandbox) ?? [];
    events.push({ sequence: events.length + 1, kind, ...fields });
    this.lifecycles.set(sandbox, events);
    this.notify();
  }

  // Claims and releases ledger `name` as the operator, so its holder's next
  // write is refused.
  takeClaim(name: string): void {
    this.takeFrom(this.log(name));
  }

  private log(name: string): Log {
    const log = this.logs.get(name);
    if (log === undefined) {
      throw new RangeError(`no ledger named ${name}`);
    }
    return log;
  }

  private next(log: Log): number {
    return log.first + log.entries.length;
  }

  private draw(): boolean {
    return this.random !== undefined && this.random() < this.chance;
  }

  private notify(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const wake of waiters) {
      wake();
    }
  }

  // Resolves at the next change, or after `ms`.
  private changed(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(resolve, ms);
      // A long poll that no one waits for doesn't keep a test running.
      timer.unref();
      this.waiters.push(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  private takeFrom(log: Log): void {
    const request = randomUUID();
    for (const kind of ['claim', 'release'] as const) {
      log.epoch += 1;
      this.add(log, kind, OPERATOR, request, Buffer.alloc(0));
    }
    log.holder = undefined;
  }

  private add(log: Log, kind: Header['kind'], by: Json, request: string, data: Buffer): number {
    const index = this.next(log);
    log.entries.push({
      header: {
        index,
        generation: 1,
        epoch: log.epoch,
        kind,
        writer: by,
        request_id: request,
        committed_at: Date.now(),
        size_bytes: data.byteLength,
      },
      data,
    });
    this.notify();
    return index;
  }

  private conflict(log: Log, reason: string): Answer {
    return [409, { failure: 'conflict', reason, next: this.next(log), epoch: log.epoch }];
  }

  private fenced(log: Log, sandbox: string, query: URLSearchParams): Answer | undefined {
    if (log.epoch === 0) {
      return undefined;
    }
    if (log.holder === undefined) {
      return this.conflict(log, 'the ledger was released; claim it first');
    }
    if (log.holder !== sandbox) {
      return this.conflict(log, 'another writer holds the ledger');
    }
    if (query.get('epoch') !== String(log.epoch)) {
      return this.conflict(log, 'the write names a stale epoch');
    }
    return undefined;
  }

  // Answers a retry of `request` from its receipt, and refuses the same
  // request with other content.
  private once(
    log: Log,
    sandbox: string,
    request: string,
    content: string,
    write: () => Answer,
  ): Answer {
    const key = `${sandbox}\n${request}`;
    const seen = log.receipts.get(key);
    if (seen !== undefined) {
      return seen.content === content
        ? seen.answer
        : this.conflict(log, 'the request ID was used for another write');
    }
    if (this.draw()) {
      return failure(503, 'busy', "the ledger's sequencer is starting");
    }
    if (this.draw()) {
      return failure(504, 'timed_out', "the ledger's replicas didn't answer");
    }
    if (this.draw()) {
      this.takeFrom(log);
    }
    const answer = write();
    if (answer[0] === 200) {
      log.receipts.set(key, { content, answer });
      if (this.draw()) {
        return failure(504, 'timed_out', 'the answer was lost');
      }
    }
    return answer;
  }

  async route(
    sandbox: string,
    method: string,
    path: string,
    query: URLSearchParams,
    headers: Record<string, string>,
    body: Buffer,
  ): Promise<Answer> {
    const parts = path.replace(/^\/+/, '').split('/');
    if (parts.length === 1 && parts[0] === 'self') {
      return [200, { instance: sandbox, attempt: sandbox, name: sandbox }];
    }
    if (parts[0] === 'self' && parts[1] === 'events') {
      return this.lifecycle(sandbox, query);
    }
    if (parts[0] === 'self' && parts[1] === 'stop' && method === 'POST') {
      const stop = this.stops.get(sandbox);
      if (stop === undefined) {
        return failure(409, 'conflict', 'the sandbox is not stopping');
      }
      stop.answered = true;
      return [200, stop];
    }
    if (parts[0] === 'ledgers' && parts.length >= 3) {
      return this.ledger(
        sandbox,
        method,
        decodeURIComponent(parts[1]),
        parts.slice(2),
        query,
        headers,
        body,
      );
    }
    return failure(404, 'not_found', 'unknown guest API route');
  }

  private async lifecycle(sandbox: string, query: URLSearchParams): Promise<Answer> {
    const after = Number(query.get('after') ?? 0);
    const deadline = Date.now() + Number(query.get('wait_ms') ?? 0);
    for (;;) {
      const events = (this.lifecycles.get(sandbox) ?? []).filter(
        (event) => (event.sequence as number) > after,
      );
      const remaining = deadline - Date.now();
      if (events.length > 0 || remaining <= 0) {
        const last = events.length > 0 ? (events[events.length - 1].sequence as number) : after;
        return [200, { events, next: last }];
      }
      await this.changed(remaining);
    }
  }

  private async ledger(
    sandbox: string,
    method: string,
    name: string,
    path: string[],
    query: URLSearchParams,
    headers: Record<string, string>,
    body: Buffer,
  ): Promise<Answer> {
    const log = this.logs.get(name);
    if (log === undefined) {
      return failure(404, 'not_found', 'this sandbox binds no such ledger');
    }
    const request = headers[REQUEST_HEADER] ?? randomUUID();
    const [action, argument] = path;
    if (method === 'POST' && action === 'entries') {
      return this.append(log, sandbox, request, query, headers, body);
    }
    if (method === 'GET' && action === 'entries') {
      return this.read(log, query);
    }
    if (method === 'GET' && action === 'tail') {
      return [200, this.tail(log)];
    }
    if (method === 'POST' && action === 'claim') {
      return this.once(log, sandbox, request, 'claim', () => {
        const expected = query.get('expect_next');
        if (expected !== null && Number(expected) !== this.next(log)) {
          return this.conflict(log, "the ledger's next index moved");
        }
        log.epoch += 1;
        log.holder = sandbox;
        const index = this.add(log, 'claim', writer(sandbox), request, Buffer.alloc(0));
        return [200, { epoch: log.epoch, index }];
      });
    }
    if (method === 'POST' && action === 'release') {
      return this.once(log, sandbox, request, 'release', () => {
        const refused = this.fenced(log, sandbox, query);
        if (refused !== undefined) {
          return refused;
        }
        log.epoch += 1;
        log.holder = undefined;
        const index = this.add(log, 'release', writer(sandbox), request, Buffer.alloc(0));
        return [200, { epoch: log.epoch, index }];
      });
    }
    if (method === 'PUT' && action === 'snapshots') {
      return this.putSnapshot(log, sandbox, request, query, headers, body, Number(argument));
    }
    if (method === 'GET' && action === 'snapshots' && argument === undefined) {
      return [200, log.snapshots.map((snapshot) => snapshot.ref)];
    }
    if (method === 'GET' && action === 'snapshots') {
      return this.snapshot(log, argument);
    }
    if (method === 'POST' && action === 'trim') {
      const through = Number(query.get('through'));
      return this.once(log, sandbox, request, `trim ${through}`, () => {
        const refused = this.fenced(log, sandbox, query);
        if (refused !== undefined) {
          return refused;
        }
        const latest = log.snapshots.at(-1);
        if (latest === undefined || through > latest.ref.index) {
          return this.conflict(log, 'a trim goes no further than the latest snapshot');
        }
        this.cut(log, Math.min(through, log.snapshots[0].ref.index));
        return [200, { first: log.first }];
      });
    }
    return failure(404, 'not_found', 'unknown ledger route');
  }

  private append(
    log: Log,
    sandbox: string,
    request: string,
    query: URLSearchParams,
    headers: Record<string, string>,
    body: Buffer,
  ): Answer {
    const batch = (headers['content-type'] ?? '').startsWith(LEDGER_ENTRIES_TYPE)
      ? decodeFrames(body)
      : [body];
    const content = `append ${createHash('sha256').update(body).digest('hex')}`;
    return this.once(log, sandbox, request, content, () => {
      const refused = this.fenced(log, sandbox, query);
      if (refused !== undefined) {
        return refused;
      }
      const expected = query.get('expect_next');
      if (expected !== null && Number(expected) !== this.next(log)) {
        return this.conflict(log, "the ledger's next index moved");
      }
      const indexes = batch.map((data) =>
        this.add(log, 'data', writer(sandbox), request, Buffer.from(data)),
      );
      if (log.snapshots.length > 0 && this.draw()) {
        this.cut(log, log.snapshots[0].ref.index);
      }
      return [
        200,
        { start: indexes[0], end: indexes.at(-1), tail: this.next(log), epoch: log.epoch },
      ];
    });
  }

  private tail(log: Log): Json {
    const reply: Json = { first: log.first, next: this.next(log), epoch: log.epoch };
    if (log.holder !== undefined) {
      reply.holder = { writer: writer(log.holder), state: 'running' };
    }
    const latest = log.snapshots.at(-1);
    if (latest !== undefined) {
      reply.snapshot = latest.ref;
    }
    return reply;
  }

  private putSnapshot(
    log: Log,
    sandbox: string,
    request: string,
    query: URLSearchParams,
    headers: Record<string, string>,
    body: Buffer,
    index: number,
  ): Answer {
    const digest = `sha256:${createHash('sha256').update(body).digest('hex')}`;
    return this.once(log, sandbox, request, `snapshot ${index} ${digest}`, () => {
      const refused = this.fenced(log, sandbox, query);
      if (refused !== undefined) {
        return refused;
      }
      const latest = log.snapshots.at(-1)?.ref.index ?? 0;
      if (!(latest < index && index < this.next(log))) {
        return failure(400, 'invalid_input', 'the snapshot index is out of range');
      }
      const objects = (headers['content-type'] ?? '').startsWith(SNAPSHOT_OBJECTS_TYPE);
      const ref = {
        index,
        size_bytes: body.byteLength,
        digest,
        epoch: log.epoch,
        ...(objects ? { objects: true } : {}),
      };
      // Like a ledger with `keep_snapshots = 2`.
      log.snapshots = [...log.snapshots.slice(-1), { ref, data: body, objects }];
      return [200, ref];
    });
  }

  private snapshot(log: Log, which: string): Answer {
    for (const stored of log.snapshots.toReversed()) {
      if (which === 'latest' || which === String(stored.ref.index)) {
        return [
          200,
          undefined,
          {
            data: stored.data,
            contentType: stored.objects ? SNAPSHOT_OBJECTS_TYPE : 'application/octet-stream',
            headers: {
              [SNAPSHOT_INDEX_HEADER]: String(stored.ref.index),
              [SNAPSHOT_DIGEST_HEADER]: stored.ref.digest,
            },
          },
        ];
      }
    }
    return failure(404, 'not_found', 'the replicas hold no such snapshot');
  }

  private cut(log: Log, through: number): void {
    log.entries = log.entries.filter((entry) => entry.header.index > through);
    log.first = Math.max(log.first, through + 1);
  }

  private async read(log: Log, query: URLSearchParams): Promise<Answer> {
    let start = Math.max(Number(query.get('from') ?? 1), 1);
    const deadline = Date.now() + Number(query.get('wait_ms') ?? 0);
    const limit = Number(query.get('limit') ?? 1000);
    for (;;) {
      let snapshot: Json | undefined;
      if (start < log.first) {
        snapshot = log.snapshots[0].ref;
        start = log.snapshots[0].ref.index + 1;
      }
      const entries = log.entries.filter((entry) => entry.header.index >= start).slice(0, limit);
      const remaining = deadline - Date.now();
      if (entries.length > 0 || snapshot !== undefined || remaining <= 0) {
        const head: Json = {
          next: entries.length > 0 ? entries[entries.length - 1].header.index + 1 : start,
          tail: this.next(log),
          entries: entries.map((entry) => entry.header),
          ...(snapshot === undefined ? {} : { snapshot }),
        };
        const frames = [Buffer.from(JSON.stringify(head)), ...entries.map((entry) => entry.data)];
        return [
          200,
          undefined,
          { data: encodeFrames(frames), contentType: LEDGER_ENTRIES_TYPE, headers: {} },
        ];
      }
      await this.changed(remaining);
    }
  }
}

// A transport whose requests `FakeLedgers` answers in process.
class FakeTransport extends Transport {
  private readonly ledgers: FakeLedgers;

  private readonly sandbox: string;

  constructor(ledgers: FakeLedgers, sandbox: string) {
    super({ prefix: '' });
    this.ledgers = ledgers;
    this.sandbox = sandbox;
  }

  override async send(method: string, route: string, request: Request = {}): Promise<Reply> {
    const query = new URLSearchParams();
    for (const [name, value] of Object.entries(request.query ?? {})) {
      if (value !== undefined) {
        query.set(name, String(value));
      }
    }
    const headers: Record<string, string> = {};
    for (const [name, value] of Object.entries(request.headers ?? {})) {
      headers[name.toLowerCase()] = value;
    }
    const body =
      request.body !== undefined
        ? Buffer.from(JSON.stringify(request.body))
        : Buffer.from(request.raw ?? new Uint8Array());
    const [status, reply, raw] = await this.ledgers.route(
      this.sandbox,
      method,
      route,
      query,
      headers,
      body,
    );
    if (raw !== undefined) {
      return {
        status,
        headers: { 'content-type': raw.contentType, ...raw.headers },
        body: raw.data,
      };
    }
    return {
      status,
      headers: { 'content-type': 'application/json' },
      body: Buffer.from(JSON.stringify(reply ?? null)),
    };
  }
}
