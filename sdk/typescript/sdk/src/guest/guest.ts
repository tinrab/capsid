import { existsSync } from 'node:fs';

import { NotFound } from '../errors.ts';
import type { Event, EventKind, Handover } from '../generated/api.ts';
import { GUEST_SOCKET } from '../generated/constants.ts';
import { segment } from '../route.ts';
import { milliseconds } from '../time.ts';
import { type Query, Transport } from '../transport.ts';
import { Bucket } from './bucket.ts';
import { Child, type ChildDefinition } from './child.ts';
import { Ledger } from './ledger.ts';
import { type OperatorOptions, type Reconcile, operator } from './operator.ts';
import { Replica, type ReplicaOptions, type State } from './replica.ts';
import { type Retried, requestHeaders } from './request.ts';

// The longest one request waits for news.
const MAX_WAIT = 30;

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

export interface GuestEventsOptions {
  // The kinds to give, of those the launch declares in `events`.
  kinds?: EventKind[];
  name?: string;
  // The `next` of an earlier page; the oldest kept event by default.
  after?: number;
  // Seconds each read waits for new events, at most 30.
  wait?: number;
}

// The guest API of a sandbox, which knows which sandbox asks, so it takes no
// credentials. `guest()` gives the one of this sandbox.
export class Guest {
  private readonly transport: Transport;

  constructor(transport: Transport) {
    this.transport = transport;
  }

  // This sandbox's identity: instance, attempt, workload, replica, and grants.
  identity(): Promise<Record<string, unknown>> {
    return this.transport.call('GET', '/self');
  }

  // A signed JWT naming this attempt, for `audience`; `lifetime` is in seconds.
  async token(audience: string, options: { lifetime?: number } = {}): Promise<string> {
    const lifetime = options.lifetime === undefined ? undefined : Math.round(options.lifetime);
    const issued = await this.transport.call<{ token: string }>('POST', '/identity', {
      body: { audience, lifetime_seconds: lifetime },
    });
    return issued.token;
  }

  // An X.509 certificate of this attempt's SPIFFE ID, with its key and the CA
  // certificates that verify it, in PEM.
  certificate(): Promise<Record<string, unknown>> {
    return this.transport.call('POST', '/identity/certificate', { body: {} });
  }

  // Posts this attempt's result, at most 1 MiB; a later post replaces it.
  async result(data: Uint8Array | string): Promise<void> {
    await this.transport.call('POST', '/result', { raw: Buffer.from(data) });
  }

  // The broker routes of this sandbox: `name`, `url`, `methods`, `paths`, and
  // `remaining`.
  brokers(): Promise<Record<string, unknown>[]> {
    return this.transport.call('GET', '/brokers');
  }

  // The URL of the broker route `name`.
  async broker(name: string): Promise<string> {
    const found = (await this.brokers()).find((route) => route.name === name);
    if (found === undefined) {
      throw new NotFound(`no broker route ${name}`);
    }
    return String(found.url);
  }

  private async *pages<T>(route: string, query: Query, after?: number): AsyncGenerator<T> {
    let next = after;
    while (true) {
      const page = await this.transport.call<{ events: T[]; next: number }>('GET', route, {
        query: { ...query, after: next },
      });
      yield* page.events;
      next = page.next;
    }
  }

  // The events of this sandbox's project, oldest kept first, forever; only the
  // kinds the launch declares in `events` arrive.
  events(options: GuestEventsOptions = {}): AsyncGenerator<Event> {
    return this.pages(
      '/events',
      {
        kinds: options.kinds?.join(','),
        name: options.name,
        wait_ms: milliseconds(options.wait ?? MAX_WAIT),
      },
      options.after,
    );
  }

  // This sandbox's own lifecycle events, such as `sleeping`, `woke`, and
  // `forked`, forever.
  lifecycle(
    options: { after?: number; wait?: number } = {},
  ): AsyncGenerator<Record<string, unknown>> {
    return this.pages(
      '/self/events',
      { wait_ms: milliseconds(options.wait ?? MAX_WAIT) },
      options.after ?? 0,
    );
  }

  // Keeps this sandbox awake for `seconds`, at most an hour; `hold(0)` lets it
  // go.
  async hold(seconds: number): Promise<void> {
    await this.transport.call('POST', '/self/hold', { body: { seconds: Math.ceil(seconds) } });
  }

  // Answers a `stopping` event: the sandbox has handed its work over, so the
  // stop goes on without waiting for its deadline.
  handedOver(): Promise<Handover> {
    return this.transport.call('POST', '/self/stop');
  }

  private readService(name: string, after?: string, wait?: number): Promise<Service> {
    return this.transport.call('GET', `/services/${segment(name)}`, {
      query: { after, wait_ms: milliseconds(wait) },
    });
  }

  service(name: string): Promise<Service> {
    return this.readService(name);
  }

  // The service each time its ready backends change, forever.
  async *followService(current: Service): AsyncGenerator<Service> {
    let version = current.version;
    while (true) {
      const next = await this.readService(current.name, version, MAX_WAIT);
      if (next.version !== version) {
        version = next.version;
        yield next;
      }
    }
  }

  // Starts a child within this sandbox's children budget; the same `requestId`
  // returns the child the first request started.
  async spawn(definition: ChildDefinition, options: Retried = {}): Promise<Child> {
    const { ledgers, kind = 'job', replicas, ...rest } = definition;
    await this.transport.call('POST', '/children', {
      body: {
        ...rest,
        kind,
        replicas: kind === 'service' ? (replicas ?? 1) : undefined,
        egress: definition.egress ?? 'none',
        environment: definition.environment ?? {},
        ledgers: Object.entries(ledgers ?? {}).map(([name, access]) => ({ name, access })),
      },
      headers: requestHeaders(options),
    });
    return this.child(definition.name);
  }

  // Inspections of this sandbox's current children.
  children(): Promise<Record<string, unknown>[]> {
    return this.transport.call('GET', '/children');
  }

  child(name: string): Child {
    return new Child(this.transport, name);
  }

  // A ledger bound to this sandbox, by its binding name.
  ledger(name: string): Ledger {
    return new Ledger(this.transport, name);
  }

  // A state that follows the ledger `name`, and claims it when no one holds
  // it, once `start` runs.
  replica(name: string, state: State, options?: ReplicaOptions): Replica {
    return new Replica(this, this.ledger(name), state, options);
  }

  // A bucket that the sandbox's launch binds.
  bucket(name: string): Bucket {
    return new Bucket(this.transport, name);
  }

  // The names of the buckets the sandbox's launch binds.
  async buckets(): Promise<string[]> {
    const bound = await this.transport.call<{ name: string }[]>('GET', '/buckets');
    return bound.map((bucket) => bucket.name);
  }

  // Reconciles the objects of a kind that names this sandbox's workload, until
  // `signal` aborts.
  operator(kind: string, reconcile: Reconcile, options?: OperatorOptions): Promise<void> {
    return operator(this.transport, kind, reconcile, options);
  }
}

let shared: Guest | undefined;

// The guest API of the sandbox this program runs in, on its socket, or on the
// loopback address of a sandbox without one.
export function guest(): Guest {
  if (shared === undefined) {
    const socket = process.env.CAPSID_SOCKET ?? GUEST_SOCKET;
    const reached =
      process.env.CAPSID_SOCKET !== undefined || existsSync(socket)
        ? { socket }
        : { url: 'http://127.0.0.1:7377' };
    shared = new Guest(new Transport({ ...reached, prefix: '/v1' }));
  }
  return shared;
}
