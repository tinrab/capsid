// For programs inside a Capsid sandbox: the guest API, which knows which
// sandbox asks, so it takes no credentials.

import { randomUUID } from 'node:crypto';

import { Internal, NotFound } from '../errors.ts';
import type { CustomObject } from '../generated/api.ts';
import { type Request, Transport, guestTarget } from '../transport.ts';

export { Bucket, buckets, type BucketObject, type Listing } from './bucket.ts';
export {
  Ledger,
  UnknownOutcome,
  ENTRIES,
  SNAPSHOT_OBJECTS,
  decodeFrames,
  encodeFrames,
  type Appended,
  type Entry,
  type Page,
  type Snapshot,
  type SnapshotObject,
  type SnapshotRef,
  type Tail,
  type Writer,
} from './ledger.ts';
export { operator, type Reconcile, type ReconcileContext } from './operator.ts';
export {
  NotHolder,
  Replica,
  ReplicaWriter,
  type Holder,
  type ReplicaOptions,
  type State,
} from './replica.ts';

let shared: Transport | undefined;

// The guest API of this sandbox; tests pass their own.
export function guest(transport?: Transport): Transport {
  if (transport !== undefined) {
    return transport;
  }
  shared ??= new Transport(guestTarget('/v1'));
  return shared;
}

function milliseconds(seconds: number): number {
  return Math.round(seconds * 1000);
}

export interface Options {
  transport?: Transport;
}

// This sandbox's identity: instance, attempt, workload, replica, and grants.
export function identity(options: Options = {}): Promise<Record<string, unknown>> {
  return guest(options.transport).call('GET', '/self');
}

// A signed JWT naming this attempt, for `audience`; `lifetime` is in seconds.
export async function token(
  audience: string,
  options: Options & { lifetime?: number } = {},
): Promise<string> {
  const body: Record<string, unknown> = { audience };
  if (options.lifetime !== undefined) {
    body.lifetime_seconds = Math.round(options.lifetime);
  }
  const issued = await guest(options.transport).call<{ token: string }>('POST', '/identity', {
    body,
  });
  return issued.token;
}

// An X.509 certificate of this attempt's SPIFFE ID, with its key and the CA
// certificates that verify it, in PEM.
export function certificate(options: Options = {}): Promise<Record<string, unknown>> {
  return guest(options.transport).call('POST', '/identity/certificate', { body: {} });
}

// Posts this attempt's result, at most 1 MiB; a later post replaces it.
export async function result(data: Uint8Array | string, options: Options = {}): Promise<void> {
  const raw = typeof data === 'string' ? Buffer.from(data) : data;
  await guest(options.transport).call('POST', '/result', { raw });
}

// The broker routes of this sandbox: `name`, `url`, `methods`, `paths`, and
// `remaining`.
export function brokers(options: Options = {}): Promise<Record<string, unknown>[]> {
  return guest(options.transport).call('GET', '/brokers');
}

// The URL of the broker route `name`.
export async function broker(name: string, options: Options = {}): Promise<string> {
  const found = (await brokers(options)).find((route) => route.name === name);
  if (found === undefined) {
    throw new NotFound('not_found', `no broker route ${name}`);
  }
  return String(found.url);
}

export interface EventsOptions extends Options {
  kinds?: string[];
  after?: number;
  name?: string;
  // Seconds each read waits for new events.
  wait?: number;
}

// The events of this sandbox's project, oldest kept first, forever; only the
// kinds the launch declares in `events` arrive.
export async function* events(
  options: EventsOptions = {},
): AsyncGenerator<Record<string, unknown>> {
  let after = options.after;
  while (true) {
    const page = await guest(options.transport).call<{
      events: Record<string, unknown>[];
      next: number;
    }>('GET', '/events', {
      query: {
        kinds: options.kinds?.join(','),
        name: options.name,
        after,
        wait_ms: milliseconds(options.wait ?? 30),
      },
    });
    yield* page.events;
    after = page.next;
  }
}

// This sandbox's own lifecycle events, such as `sleeping`, `woke`, and
// `forked`, forever.
export async function* lifecycle(
  options: Options & { after?: number; wait?: number } = {},
): AsyncGenerator<Record<string, unknown>> {
  let after = options.after ?? 0;
  while (true) {
    const page = await guest(options.transport).call<{
      events: Record<string, unknown>[];
      next: number;
    }>('GET', '/self/events', { query: { after, wait_ms: milliseconds(options.wait ?? 30) } });
    yield* page.events;
    after = page.next;
  }
}

// Keeps this sandbox awake for `seconds`, at most an hour; `hold(0)` lets it
// go.
export async function hold(seconds: number, options: Options = {}): Promise<void> {
  await guest(options.transport).call('POST', '/self/hold', {
    body: { seconds: Math.ceil(seconds) },
  });
}

// Answers a `stopping` event: the sandbox has handed its work over, so the
// stop goes on without waiting for its deadline.
export function handedOver(
  options: Options = {},
): Promise<{ reason: string; deadline: number; answered: boolean }> {
  return guest(options.transport).call('POST', '/self/stop');
}

// A private service this sandbox may call, and how many backends are ready.
export interface Service {
  name: string;
  address: string;
  ports: number[];
  ready: number;
  wakes?: boolean;
  ordinals?: { ordinal: number; address: string; ready: boolean }[];
  // The holder name's address, and whether a ready backend holds the
  // ledger's claim, with its ordinal if it is a replica.
  holder?: { address: string; ready: boolean; ordinal?: number };
  version: string;
}

function readService(
  name: string,
  after: string | undefined,
  wait: number,
  options: Options,
): Promise<Service> {
  return guest(options.transport).call('GET', `/services/${encodeURIComponent(name)}`, {
    query: { after, wait_ms: milliseconds(wait) },
  });
}

export function service(name: string, options: Options = {}): Promise<Service> {
  return readService(name, undefined, 0, options);
}

// The service each time its ready backends change, forever.
export async function* follow(
  current: Service,
  options: Options & { wait?: number } = {},
): AsyncGenerator<Service> {
  let version = current.version;
  while (true) {
    const next = await readService(current.name, version, options.wait ?? 30, options);
    if (next.version !== version) {
      version = next.version;
      yield next;
    }
  }
}

export interface ChildDefinition {
  name: string;
  image: string;
  argv?: string[];
  kind?: 'job' | 'service';
  replicas?: number;
  environment?: Record<string, string>;
  resources?: Record<string, number>;
  egress?: string;
  // This sandbox's ledgers by binding name, with `read` or `append`.
  ledgers?: Record<string, 'read' | 'append'>;
  restart?: string;
  children?: Record<string, unknown>;
  bundles?: { bundle: string; target: string }[];
  working_directory?: string;
  job?: Record<string, unknown>;
}

// Starts a child within this sandbox's children budget; the same `requestId`
// returns the child the first request started.
export async function spawn(
  definition: ChildDefinition,
  options: Options & { requestId?: string } = {},
): Promise<Child> {
  const { ledgers, kind = 'job', replicas, ...rest } = definition;
  const body: Record<string, unknown> = {
    ...rest,
    kind,
    egress: definition.egress ?? 'none',
    environment: definition.environment ?? {},
    ledgers: Object.entries(ledgers ?? {}).map(([name, access]) => ({ name, access })),
  };
  if (kind === 'service') {
    body.replicas = replicas ?? 1;
  }
  const transport = guest(options.transport);
  await transport.call('POST', '/children', {
    body,
    headers: { 'x-capsid-request-id': options.requestId ?? randomUUID() },
  });
  return new Child(definition.name, transport);
}

// Inspections of this sandbox's current children.
export function children(options: Options = {}): Promise<Record<string, unknown>[]> {
  return guest(options.transport).call('GET', '/children');
}

// A workload this sandbox started.
export class Child {
  readonly name: string;

  private readonly transport: Transport;

  constructor(name: string, transport?: Transport) {
    this.name = name;
    this.transport = guest(transport);
  }

  private route(suffix = ''): string {
    return `/children/${encodeURIComponent(this.name)}${suffix}`;
  }

  private call<T>(method: string, suffix: string, request: Request = {}): Promise<T> {
    return this.transport.call(method, this.route(suffix), request);
  }

  // The child's inspection; for a job, waits up to `wait` seconds for its
  // result.
  inspect(wait = 0): Promise<Record<string, unknown>> {
    return this.call('GET', '', { query: { wait_ms: wait ? milliseconds(wait) : undefined } });
  }

  // Output of a replica's attempt from `offset`: `text` and `next_offset`.
  logs(
    options: { replica?: number; attempt?: string; offset?: number; wait?: number } = {},
  ): Promise<{ text: string; next_offset: number }> {
    return this.call('GET', '/logs', {
      query: {
        replica: options.replica ?? 0,
        offset: options.offset ?? 0,
        attempt: options.attempt,
        wait_ms: options.wait ? milliseconds(options.wait) : undefined,
      },
    });
  }

  // A running replica's output as it arrives, forever.
  async *follow(replica = 0, offset = 0): AsyncGenerator<string> {
    let next = offset;
    while (true) {
      const page = await this.logs({ replica, offset: next, wait: 10 });
      if (page.text) {
        yield page.text;
      }
      next = page.next_offset;
    }
  }

  // Runs `argv` in a running replica and waits up to `wait` seconds for it;
  // the same `requestId` never runs it twice.
  exec(
    argv: string[],
    options: { replica?: number; wait?: number; requestId?: string } = {},
  ): Promise<Record<string, unknown>> {
    return this.call('POST', '/exec', {
      query: { wait_ms: milliseconds(options.wait ?? 30) },
      body: { argv, replica: options.replica ?? 0 },
      headers: { 'x-capsid-request-id': options.requestId ?? randomUUID() },
    });
  }

  // Waits for a job child's final result and returns its inspection.
  async wait(poll = 30): Promise<Record<string, unknown>> {
    while (true) {
      const child = await this.inspect(poll);
      const job = child.job as { state?: { kind?: string } } | undefined;
      if (job?.state?.kind === 'finished') {
        return child;
      }
    }
  }

  // The bytes a job child posted with `result()`.
  async result(options: { replica?: number; attempt?: string } = {}): Promise<Buffer> {
    const parts: Buffer[] = [];
    let offset = 0;
    while (true) {
      const chunk = await this.call<{ kind: string; bytes: string; size: number }>(
        'GET',
        '/result',
        { query: { replica: options.replica ?? 0, offset, attempt: options.attempt } },
      );
      if (chunk.kind !== 'result') {
        throw new NotFound('not_found', 'the child has posted no result');
      }
      const part = Buffer.from(chunk.bytes, 'base64');
      parts.push(part);
      offset += part.byteLength;
      if (offset >= chunk.size) {
        return Buffer.concat(parts);
      }
      if (part.byteLength === 0) {
        throw new Internal('internal', "the child's result ended early");
      }
    }
  }

  // Removes the child and its instances.
  async remove(requestId?: string): Promise<void> {
    await this.call('DELETE', '', {
      headers: { 'x-capsid-request-id': requestId ?? randomUUID() },
    });
  }
}

export type { CustomObject };
