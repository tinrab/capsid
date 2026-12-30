import { randomUUID } from 'node:crypto';

import { Browser, type BrowserOptions } from './browser.ts';
import { type ConnectOptions, type Connection, connect } from './connect.ts';
import { Call, RemoteFunction } from './functions.ts';
import type {
  Checkpoint as CheckpointRecord,
  Created,
  CustomObject,
  Event,
  EventKind,
  Instance,
  ObjectTarget,
  Page,
  Project,
  Relationship,
  SubjectTarget,
  Token,
  Total,
  Whoami,
} from './generated/api.ts';
import { NEXT_HEADER } from './generated/constants.ts';
import { Images } from './images.ts';
import { segment } from './route.ts';
import { Checkpoint, type CreateOptions, Sandbox } from './sandbox.ts';
import { milliseconds } from './time.ts';
import type { Query, Transport } from './transport.ts';

// The objects of one custom kind.
export class Objects {
  private readonly transport: Transport;

  readonly kind: string;

  constructor(transport: Transport, kind: string) {
    this.transport = transport;
    this.kind = kind;
  }

  private route(suffix = ''): string {
    return `/kinds/${segment(this.kind)}/objects${suffix}`;
  }

  // Creates or updates an object; with `ifRevision`, only while its spec is
  // at that revision.
  apply(name: string, spec: unknown, options: { ifRevision?: number } = {}): Promise<CustomObject> {
    return this.transport.call('POST', this.route(`/${segment(name)}`), {
      body: { request_id: randomUUID(), spec, if_revision: options.ifRevision },
    });
  }

  get(name: string): Promise<CustomObject> {
    return this.transport.call('GET', this.route(`/${segment(name)}`));
  }

  list(): Promise<CustomObject[]> {
    return this.transport.call('GET', this.route());
  }

  // Removes an object once its finalizers let go, or at once with `force`.
  remove(name: string, options: { force?: boolean } = {}): Promise<CustomObject> {
    return this.transport.call('POST', this.route(`/${segment(name)}/remove`), {
      body: { force: options.force ?? false },
    });
  }
}

export interface EventsOptions {
  kinds?: EventKind[];
  name?: string;
  // The `next` of an earlier page; the oldest kept event by default.
  after?: number;
  // Seconds each read waits for new events, at most 30.
  wait?: number;
}

// A client of Capsid's API. Make one with `Client.connect`, and close it
// when done if it started `capsid api`.
export class Client {
  private readonly transport: Transport;

  private readonly connection: Connection;

  readonly images: Images;

  constructor(connection: Connection) {
    this.connection = connection;
    this.transport = connection.transport;
    this.images = new Images(this.transport);
  }

  static async connect(options: ConnectOptions = {}): Promise<Client> {
    return new Client(await connect(options));
  }

  close() {
    this.connection.close();
  }

  // Any route of the API, such as `('GET', '/volumes')`, with a JSON body.
  request<T = unknown>(method: string, route: string, body?: unknown, query?: Query): Promise<T> {
    return this.transport.call<T>(method, route, { body, query });
  }

  whoami(): Promise<Whoami> {
    return this.transport.call('GET', '/whoami');
  }

  // Starts a sandbox of an image, such as `tools`, `tools@3`, or a registry
  // reference, and returns it once it runs.
  createSandbox(image: string, options: CreateOptions = {}): Promise<Sandbox> {
    return Sandbox.create(this.transport, image, options);
  }

  // A sandbox by name or ID, without asking for it.
  sandbox(name: string): Sandbox {
    return new Sandbox(this.transport, name);
  }

  // Starts a browser at `url` and returns it once it takes commands.
  startBrowser(url?: string, options: BrowserOptions = {}): Promise<Browser> {
    return Browser.start(this.transport, url, options);
  }

  // A browser by name or ID, without asking for it.
  browser(name: string): Browser {
    return new Browser(this.transport, name);
  }

  // The project's sandboxes, and its other instances, with `tags` only those
  // that have all of them.
  sandboxes(options: { tags?: Record<string, string> } = {}): AsyncGenerator<Instance> {
    const tag = Object.entries(options.tags ?? {}).map(([key, value]) => `${key}=${value}`);
    return this.pages('/instances', { tag });
  }

  // Every record of a list that the API answers in pages.
  private async *pages<T>(route: string, query: Query = {}): AsyncGenerator<T> {
    let after: string | undefined;
    do {
      const { body, headers } = await this.transport.read('GET', route, {
        query: { ...query, after },
      });
      yield* JSON.parse(body.toString()) as T[];
      const next = headers[NEXT_HEADER];
      after = typeof next === 'string' ? next : undefined;
    } while (after !== undefined);
  }

  checkpoint(id: string): Checkpoint {
    return new Checkpoint(this.transport, id);
  }

  checkpoints(): AsyncGenerator<CheckpointRecord> {
    return this.pages('/checkpoints');
  }

  function(name: string): RemoteFunction {
    return new RemoteFunction(this.transport, name);
  }

  // A call by its ID, such as one that another process spawned.
  call(id: string): Call {
    return new Call(this.transport, id);
  }

  objects(kind: string): Objects {
    return new Objects(this.transport, kind);
  }

  // The project's events, oldest kept first, forever.
  async *events(options: EventsOptions = {}): AsyncGenerator<Event> {
    let after = options.after;
    while (true) {
      const page = await this.transport.call<Page>('GET', '/events', {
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

  createProject(
    path: string,
    options: { kind?: string; profile?: string; labels?: Record<string, string> } = {},
  ): Promise<Project> {
    return this.transport.call('POST', '/projects', {
      body: {
        request_id: randomUUID(),
        path,
        kind: options.kind,
        profile: options.profile,
        labels: options.labels ?? {},
      },
    });
  }

  projects(selector?: Record<string, string>): Promise<Project[]> {
    const text =
      selector === undefined
        ? undefined
        : Object.entries(selector)
            .map(([key, value]) => `${key}=${value}`)
            .join(',');
    return this.transport.call('GET', '/projects', { query: { selector: text } });
  }

  // A token of the project; its `bearer` is shown only here.
  createToken(
    name: string,
    options: { role?: string; on?: ObjectTarget; ttl?: number } = {},
  ): Promise<Created> {
    return this.transport.call('POST', '/tokens', {
      body: {
        request_id: randomUUID(),
        name,
        role: options.role ?? 'member',
        on: options.on,
        ttl_ms: milliseconds(options.ttl),
      },
    });
  }

  tokens(): Promise<Token[]> {
    return this.transport.call('GET', '/tokens');
  }

  async revokeToken(name: string): Promise<void> {
    await this.transport.call('POST', `/tokens/${segment(name)}/revoke`);
  }

  // Grants `role` on `object` to `subject`, for `ttl` seconds or until
  // revoked.
  grant(
    role: string,
    object: ObjectTarget,
    subject: SubjectTarget,
    options: { ttl?: number } = {},
  ): Promise<Relationship> {
    return this.transport.call('POST', '/access', {
      body: {
        request_id: randomUUID(),
        role,
        object,
        subject,
        ttl_ms: milliseconds(options.ttl),
      },
    });
  }

  async revoke(role: string, object: ObjectTarget, subject: SubjectTarget): Promise<void> {
    await this.transport.call('POST', '/access/revoke', { body: { role, object, subject } });
  }

  access(): Promise<Relationship[]> {
    return this.transport.call('GET', '/access');
  }

  // Usage totals grouped `by` meter, owner, function, gpu, tag, hour, or
  // child, between `from` and `to` in seconds since the Unix epoch.
  usage(options: { by?: string; from?: number; to?: number; tag?: string } = {}): Promise<Total[]> {
    return this.transport.call('GET', '/usage', {
      query: { ...options, from: milliseconds(options.from), to: milliseconds(options.to) },
    });
  }
}
