import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Duplex } from 'node:stream';

type Json = Record<string, unknown>;

// What a command run in a fake sandbox gives back.
export interface Ran {
  stdout?: string | Uint8Array;
  stderr?: string | Uint8Array;
  code?: number;
}

// Runs a command in a fake sandbox, given its argv, its standard input, and
// the sandbox's files by absolute path.
export type Command = (
  argv: string[],
  stdin: Buffer,
  files: Map<string, Buffer>,
) => Ran | Promise<Ran>;

// A deployed function: its JSON arguments in, its JSON result out; what it
// throws comes back as raised.
export type Handler = (
  args: unknown[],
  kwargs: Record<string, unknown>,
  method: string | null,
) => unknown;

export interface FakeOptions {
  // The socket to listen on, in a new temporary directory by default.
  socket?: string;
  exec?: Command;
  functions?: Record<string, Handler>;
  project?: string;
}

class Failure extends Error {
  readonly category: string;

  readonly status: number;

  constructor(category: string, status: number, reason: string) {
    super(reason);
    this.category = category;
    this.status = status;
  }
}

function notFound(what: string): Failure {
  return new Failure('not_found', 404, `${what} not found`);
}

function invalid(reason: string): Failure {
  return new Failure('invalid_input', 400, reason);
}

// `echo` prints its arguments, `cat` its input, and `sh -c` runs those two;
// anything else isn't found.
export const defaultCommand: Command = (argv, stdin) => {
  const [program, ...rest] = argv;
  if (program === 'sh' || program === '/bin/sh') {
    if (rest[0] === '-c' && rest[1] !== undefined) {
      return defaultCommand(rest[1].split(/\s+/).filter(Boolean), stdin, new Map());
    }
  }
  if (program === 'echo') {
    return { stdout: `${rest.join(' ')}\n` };
  }
  if (program === 'cat') {
    return { stdout: stdin };
  }
  if (program === 'exit') {
    return { code: Number(rest[0] ?? 0) };
  }
  return { stderr: `${program}: command not found\n`, code: 127 };
};

interface Sandbox {
  id: string;
  name: string;
  attempt: string;
  state: 'running' | 'stopped' | 'removed';
  spec: Json;
  files: Map<string, Buffer>;
  logs: string;
  sessions: Map<string, { argv: string[]; env: Json; stdin: boolean }>;
}

interface Call {
  id: string;
  function: string;
  outcome: Json;
}

function base64(data: string | Uint8Array | undefined): string {
  return Buffer.from(data ?? '').toString('base64');
}

function payload(value: unknown): Json {
  return { format: 'json', data: base64(JSON.stringify(value)) };
}

function frame(value: unknown): Buffer {
  const body = Buffer.from(JSON.stringify(value));
  const length = Buffer.alloc(4);
  length.writeUInt32BE(body.byteLength);
  return Buffer.concat([length, body]);
}

function normalize(path: string): string {
  const parts: string[] = [];
  for (const part of path.split('/')) {
    if (part === '..') {
      parts.pop();
    } else if (part && part !== '.') {
      parts.push(part);
    }
  }
  return `/${parts.join('/')}`;
}

// A daemon on a Unix socket that answers the routes `@capsidjs/sdk` calls from
// memory: sandboxes whose commands `exec` runs and whose files live in a map,
// checkpoints and forks, functions with handlers, objects of custom kinds,
// events, projects, tokens, and grants.
export class FakeDaemon {
  readonly socket: string;

  private readonly server: http.Server;

  private readonly directory: string | undefined;

  private readonly options: FakeOptions;

  readonly sandboxes = new Map<string, Sandbox>();

  private readonly checkpoints = new Map<
    string,
    { id: string; instance: string; files: Map<string, Buffer> }
  >();

  private readonly calls = new Map<string, Call>();

  private readonly objects = new Map<string, Json>();

  private readonly projects: Json[] = [];

  private readonly tokens: Json[] = [];

  private readonly grants: Json[] = [];

  private readonly events: Json[] = [];

  private constructor(options: FakeOptions, socket: string, directory: string | undefined) {
    this.options = options;
    this.socket = socket;
    this.directory = directory;
    this.server = http.createServer((request, response) => {
      void this.answer(request, response);
    });
    this.server.on('upgrade', (request, connection: Duplex, head: Buffer) => {
      void this.attach(request, connection, head);
    });
  }

  static async start(options: FakeOptions = {}): Promise<FakeDaemon> {
    const directory =
      options.socket === undefined ? mkdtempSync(join(tmpdir(), 'capsid-fake-')) : undefined;
    const socket = options.socket ?? join(directory ?? '', 'api.sock');
    const daemon = new FakeDaemon(options, socket, directory);
    await new Promise<void>((resolve, reject) => {
      daemon.server.once('error', reject);
      daemon.server.listen(socket, resolve);
    });
    return daemon;
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
    if (this.directory !== undefined) {
      rmSync(this.directory, { recursive: true, force: true });
    }
  }

  private event(kind: string, object: string, name: string, change: string, state: string) {
    this.events.push({
      sequence: this.events.length + 1,
      at: Date.now(),
      project: this.project,
      kind,
      object,
      name,
      change,
      state,
    });
  }

  private get project(): string {
    return this.options.project ?? 'default';
  }

  private instance(sandbox: Sandbox): Json {
    const observed =
      sandbox.state === 'running'
        ? { kind: 'running', application_ready: true }
        : { kind: sandbox.state };
    return {
      id: sandbox.id,
      project: this.project,
      attempt: sandbox.attempt,
      spec: { ...sandbox.spec, name: sandbox.name },
      desired: sandbox.state === 'running' ? 'running' : 'stopped',
      observed,
    };
  }

  private find(target: string): Sandbox {
    const sandbox =
      this.sandboxes.get(target) ??
      [...this.sandboxes.values()].find((found) => found.id === target);
    if (sandbox === undefined || sandbox.state === 'removed') {
      throw notFound(`instance ${target}`);
    }
    return sandbox;
  }

  private create(name: string, spec: Json, files = new Map<string, Buffer>()): Sandbox {
    if (this.sandboxes.get(name)?.state === 'running') {
      throw new Failure('conflict', 409, `instance ${name} already exists`);
    }
    const sandbox: Sandbox = {
      id: randomUUID(),
      name,
      attempt: randomUUID(),
      state: 'running',
      spec,
      files: new Map(files),
      logs: '',
      sessions: new Map(),
    };
    this.sandboxes.set(name, sandbox);
    this.event('instance', sandbox.id, name, 'created', 'running');
    return sandbox;
  }

  private operation(sandbox: Sandbox, action: string): Json {
    return {
      id: randomUUID(),
      request: randomUUID(),
      instance: sandbox.id,
      attempt: sandbox.attempt,
      action,
      state: { kind: 'complete' },
    };
  }

  private async answer(request: http.IncomingMessage, response: http.ServerResponse) {
    const chunks: Buffer[] = [];
    for await (const chunk of request) {
      chunks.push(chunk as Buffer);
    }
    const text = Buffer.concat(chunks).toString();
    const url = new URL(request.url ?? '/', 'http://capsid');
    try {
      const body = text ? (JSON.parse(text) as Json) : {};
      const path = url.pathname.replace(/^\/v1(\/api)?/, '');
      const reply = await this.route(
        request.method ?? 'GET',
        path.split('/').slice(1).map(decodeURIComponent),
        body,
        url.searchParams,
        response,
      );
      if (!response.headersSent) {
        response.writeHead(200, { 'content-type': 'application/json' });
        response.end(JSON.stringify(reply ?? null));
      }
    } catch (error) {
      const failure =
        error instanceof Failure ? error : new Failure('internal', 500, String(error));
      response.writeHead(failure.status, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ failure: failure.category, reason: failure.message }));
    }
  }

  private async route(
    method: string,
    parts: string[],
    body: Json,
    query: URLSearchParams,
    response: http.ServerResponse,
  ): Promise<unknown> {
    const [first, second, third, fourth] = parts;
    const key = `${method} ${parts.length > 0 ? first : ''}`;
    switch (key) {
      case 'GET whoami':
        return {
          principal: { kind: 'token', name: 'fake' },
          project: this.project,
          roles: ['owner'],
          groups: [],
          api_endpoints: [],
        };
      case 'POST runs':
        return this.run(body);
      case 'GET runs':
        throw notFound(`run ${second}`);
      case 'GET operations':
        return {
          id: second,
          request: second,
          instance: '',
          action: 'create',
          state: { kind: 'complete' },
        };
      case 'GET instances':
        if (second === undefined) {
          return [...this.sandboxes.values()]
            .filter((found) => found.state !== 'removed')
            .map((found) => this.instance(found));
        }
        if (third === 'logs') {
          const sandbox = this.find(second);
          const offset = Number(query.get('offset') ?? 0);
          const bytes = Buffer.from(sandbox.logs).subarray(offset);
          return {
            kind: 'logs',
            offset,
            next_offset: offset + bytes.byteLength,
            truncated: false,
            bytes: bytes.toString('base64'),
          };
        }
        return this.instance(this.find(second));
      case 'POST instances':
        return this.instanceAction(this.find(second ?? ''), third ?? '', fourth, body);
      case 'POST checkpoints':
        return this.checkpointAction(second, third, body);
      case 'GET checkpoints':
        if (second === undefined) {
          return [...this.checkpoints.values()].map((found) => this.checkpoint(found));
        }
        return this.checkpoint(this.findCheckpoint(second));
      case 'POST functions':
        return this.functionAction(second ?? '', third ?? '', body);
      case 'GET functions':
        if (this.options.functions?.[second ?? ''] === undefined) {
          throw notFound(`function ${second}`);
        }
        return { id: second, name: second, project: this.project };
      case 'GET calls': {
        const call = this.calls.get(second ?? '');
        if (call === undefined) {
          throw notFound(`call ${second}`);
        }
        return {
          id: call.id,
          function: call.function,
          function_name: call.function,
          state: { kind: 'finished' },
        };
      }
      case 'GET events': {
        const after = Number(query.get('after') ?? 0);
        const kinds = query.get('kinds')?.split(',');
        const events = this.events.filter(
          (event) =>
            Number(event.sequence) > after &&
            (kinds === undefined || kinds.includes(String(event.kind))),
        );
        return { events, next: this.events.length, truncated: false };
      }
      case 'POST kinds':
      case 'GET kinds':
        return this.objectAction(method, second ?? '', fourth, parts[4], body);
      case 'POST projects': {
        const project = {
          id: randomUUID(),
          name: String(body.path).split('/').pop(),
          path: body.path,
          labels: body.labels ?? {},
        };
        this.projects.push(project);
        return project;
      }
      case 'GET projects':
        return this.projects;
      case 'POST tokens': {
        if (second !== undefined && third === 'revoke') {
          const index = this.tokens.findIndex((token) => token.name === second);
          if (index < 0) {
            throw notFound(`token ${second}`);
          }
          this.tokens.splice(index, 1);
          return null;
        }
        const token = { id: randomUUID(), name: body.name, role: body.role, project: this.project };
        this.tokens.push(token);
        return { token, bearer: `capsid_${token.id}_fake` };
      }
      case 'GET tokens':
        return this.tokens;
      case 'POST access':
        if (second === 'revoke') {
          const index = this.grants.findIndex(
            (grant) =>
              JSON.stringify([grant.role, grant.object, grant.subject]) ===
              JSON.stringify([body.role, body.object, body.subject]),
          );
          if (index >= 0) {
            this.grants.splice(index, 1);
          }
          return null;
        }
        this.grants.push({ role: body.role, object: body.object, subject: body.subject });
        return this.grants.at(-1);
      case 'GET access':
        return this.grants;
      case 'GET usage':
        return [];
      default:
        response.writeHead(404, { 'content-type': 'application/json' });
        response.end(
          JSON.stringify({
            failure: 'not_found',
            reason: `the fake daemon has no route ${method} /${parts.join('/')}`,
          }),
        );
        return undefined;
    }
  }

  private run(body: Json): Json {
    const run = body.run as Json;
    if (typeof run?.name !== 'string' || typeof run.image !== 'string') {
      throw invalid('a run needs a name and an image');
    }
    const sandbox = this.create(run.name, run);
    return { instance: this.instance(sandbox), operation: this.operation(sandbox, 'create') };
  }

  private instanceAction(
    sandbox: Sandbox,
    action: string,
    request: string | undefined,
    body: Json,
  ): unknown {
    switch (action) {
      case 'wake':
        return this.instance(sandbox);
      case 'stop':
        sandbox.state = 'stopped';
        this.event('instance', sandbox.id, sandbox.name, 'updated', 'stopped');
        return this.operation(sandbox, 'stop');
      case 'remove':
        if (sandbox.state === 'running') {
          throw new Failure(
            'conflict',
            409,
            'stop the instance and confirm termination before removal',
          );
        }
        sandbox.state = 'removed';
        this.event('instance', sandbox.id, sandbox.name, 'removed', 'removed');
        return this.operation(sandbox, 'remove');
      case 'exec-sessions': {
        if (request !== undefined) {
          throw invalid('attach needs an upgrade');
        }
        const options = body.options as Json;
        const overrides = (body.overrides ?? {}) as Json;
        sandbox.sessions.set(String(body.request_id), {
          argv: body.argv as string[],
          env: (overrides.environment ?? {}) as Json,
          stdin: options?.stdin === true,
        });
        return { kind: 'exec_session', version: 11 };
      }
      case 'fs':
        return this.fs(sandbox, (body.operation ?? {}) as Json);
      default:
        throw notFound(`instance action ${action}`);
    }
  }

  private fs(sandbox: Sandbox, operation: Json): Json {
    const path = normalize(String(operation.path ?? '/'));
    const files = sandbox.files;
    const directory = (name: string) =>
      [...files.keys()].some((file) => file.startsWith(`${name === '/' ? '' : name}/`));
    const entry = (name: string) => {
      const data = files.get(name);
      if (data === undefined && !directory(name)) {
        throw notFound(name);
      }
      return {
        name: name.split('/').pop() || '/',
        kind: data === undefined ? 'directory' : 'file',
        size: data?.byteLength ?? 0,
        mode: data === undefined ? 0o755 : 0o644,
        uid: 0,
        gid: 0,
        modified_ms: Date.now(),
      };
    };
    switch (operation.op) {
      case 'stat':
        return { kind: 'stat', entry: entry(path) };
      case 'list': {
        const prefix = path === '/' ? '/' : `${path}/`;
        const names = new Set<string>();
        for (const file of files.keys()) {
          if (file.startsWith(prefix)) {
            names.add(prefix + file.slice(prefix.length).split('/')[0]);
          }
        }
        return { kind: 'listed', entries: [...names].toSorted().map(entry) };
      }
      case 'read': {
        const data = files.get(path);
        if (data === undefined) {
          throw notFound(path);
        }
        const offset = Number(operation.offset ?? 0);
        const piece = data.subarray(offset, offset + Number(operation.length ?? data.byteLength));
        return {
          kind: 'read',
          data: piece.toString('base64'),
          end: offset + piece.byteLength >= data.byteLength,
        };
      }
      case 'write': {
        const existing = operation.truncate
          ? Buffer.alloc(0)
          : (files.get(path) ?? Buffer.alloc(0));
        if (!files.has(path) && !operation.create) {
          throw notFound(path);
        }
        const data = Buffer.from(String(operation.data ?? ''), 'base64');
        const offset = Number(operation.offset ?? 0);
        const next = Buffer.alloc(Math.max(existing.byteLength, offset + data.byteLength));
        existing.copy(next);
        data.copy(next, offset);
        files.set(path, next);
        return { kind: 'done' };
      }
      case 'mkdir':
      case 'set':
        return { kind: 'done' };
      case 'remove':
        if (!files.delete(path) && !operation.missing_ok) {
          throw notFound(path);
        }
        return { kind: 'done' };
      case 'rename': {
        const from = normalize(String(operation.from));
        const data = files.get(from);
        if (data === undefined) {
          throw notFound(from);
        }
        files.delete(from);
        files.set(normalize(String(operation.to)), data);
        return { kind: 'done' };
      }
      default:
        throw invalid(`no file operation ${String(operation.op)}`);
    }
  }

  private findCheckpoint(id: string) {
    const checkpoint = this.checkpoints.get(id);
    if (checkpoint === undefined) {
      throw notFound(`checkpoint ${id}`);
    }
    return checkpoint;
  }

  private checkpoint(checkpoint: { id: string; instance: string }): Json {
    return {
      id: checkpoint.id,
      project: this.project,
      instance: checkpoint.instance,
      state: { kind: 'ready' },
      export: 'ready',
    };
  }

  private checkpointAction(
    id: string | undefined,
    action: string | undefined,
    body: Json,
  ): unknown {
    if (id === undefined) {
      const sandbox = this.find(String(body.instance));
      const checkpoint = { id: randomUUID(), instance: sandbox.id, files: new Map(sandbox.files) };
      this.checkpoints.set(checkpoint.id, checkpoint);
      if (body.keep_running === false) {
        sandbox.state = 'stopped';
      }
      return this.checkpoint(checkpoint);
    }
    const checkpoint = this.findCheckpoint(id);
    switch (action) {
      case 'fork':
        return (body.names as string[]).map((name) => {
          const sandbox = this.create(name, {}, checkpoint.files);
          return { instance: this.instance(sandbox), operation: this.operation(sandbox, 'create') };
        });
      case 'restore': {
        const sandbox = this.find(checkpoint.instance);
        sandbox.files = new Map(checkpoint.files);
        sandbox.state = 'running';
        return {
          checkpoint: this.checkpoint(checkpoint),
          operation: this.operation(sandbox, 'start'),
        };
      }
      case 'export':
        return this.checkpoint(checkpoint);
      case 'remove':
        this.checkpoints.delete(id);
        return { ...this.checkpoint(checkpoint), state: { kind: 'deleted' } };
      default:
        throw notFound(`checkpoint action ${action}`);
    }
  }

  private async functionAction(name: string, action: string, body: Json): Promise<unknown> {
    switch (action) {
      case 'calls': {
        const handler = this.options.functions?.[name];
        if (handler === undefined) {
          throw notFound(`function ${name}`);
        }
        for (const call of body.calls as Json[]) {
          const input = call.input as Json;
          const described = JSON.parse(
            Buffer.from(String(input.data ?? ''), 'base64').toString(),
          ) as Json;
          let outcome: Json;
          try {
            const value = await handler(
              (described.args ?? []) as unknown[],
              (described.kwargs ?? {}) as Record<string, unknown>,
              (described.method ?? null) as string | null,
            );
            outcome = { kind: 'returned', value: payload(value ?? null) };
          } catch (error) {
            const message = error instanceof Error ? error.message : String(error);
            outcome = { kind: 'raised', error: payload({ type: 'Error', message, traceback: '' }) };
          }
          this.calls.set(String(call.id), { id: String(call.id), function: name, outcome });
        }
        return { function: name, revision: 1, window: 0 };
      }
      case 'answers':
        return (body.calls as string[])
          .map((id) => this.calls.get(id))
          .filter((call) => call !== undefined)
          .map((call) => ({ call: call.id, outcome: call.outcome }));
      case 'cancel':
        return null;
      default:
        throw notFound(`function action ${action}`);
    }
  }

  private objectAction(
    method: string,
    kind: string,
    name: string | undefined,
    action: string | undefined,
    body: Json,
  ): unknown {
    const key = (object: string) => `${kind}/${object}`;
    if (name === undefined) {
      return [...this.objects.entries()]
        .filter(([found]) => found.startsWith(`${kind}/`))
        .map(([, object]) => object);
    }
    const existing = this.objects.get(key(name));
    if (method === 'GET') {
      if (existing === undefined) {
        throw notFound(`object ${key(name)}`);
      }
      return existing;
    }
    if (action === 'remove') {
      if (existing === undefined) {
        throw notFound(`object ${key(name)}`);
      }
      this.objects.delete(key(name));
      this.event('object', String(existing.id), key(name), 'removed', 'removed');
      return { ...existing, removing_since: Date.now() };
    }
    const revision = Number(existing?.revision ?? 0);
    if (
      body.if_revision !== undefined &&
      body.if_revision !== null &&
      body.if_revision !== revision
    ) {
      throw new Failure(
        'precondition_failed',
        412,
        `object ${key(name)} is at revision ${revision}`,
      );
    }
    const object = {
      id: existing?.id ?? randomUUID(),
      project: this.project,
      kind,
      kind_name: kind,
      name,
      spec: body.spec,
      revision: revision + 1,
      generation: revision + 1,
      status: existing?.status ?? null,
      finalizers: [],
      created_at: existing?.created_at ?? Date.now(),
      updated_at: Date.now(),
    };
    this.objects.set(key(name), object);
    this.event(
      'object',
      String(object.id),
      key(name),
      existing === undefined ? 'created' : 'updated',
      'active',
    );
    return object;
  }

  // Answers an attach with the command's output, as the guest would, after
  // the client ends its input or at once without one.
  private async attach(request: http.IncomingMessage, socket: Duplex, head: Buffer) {
    const url = new URL(request.url ?? '/', 'http://capsid');
    const parts = url.pathname
      .replace(/^\/v1(\/api)?/, '')
      .split('/')
      .slice(1)
      .map(decodeURIComponent);
    let sandbox: Sandbox;
    try {
      sandbox = this.find(parts[1] ?? '');
    } catch {
      socket.end(
        'HTTP/1.1 404 Not Found\r\ncontent-type: application/json\r\ncontent-length: 50\r\n\r\n{"failure":"not_found","reason":"no such sandbox"}',
      );
      return;
    }
    const session = sandbox.sessions.get(parts[3] ?? '');
    if (session === undefined || request.headers.upgrade !== 'capsid-exec-v1') {
      socket.end('HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n');
      return;
    }
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: capsid-exec-v1\r\n\r\n',
    );
    const stdin = session.stdin ? await readInput(socket, head) : Buffer.alloc(0);
    const ran = await (this.options.exec ?? defaultCommand)(session.argv, stdin, sandbox.files);
    let offset = 0;
    for (const [stderr, data] of [
      [false, ran.stdout],
      [true, ran.stderr],
    ] as const) {
      const bytes = Buffer.from(data ?? '');
      if (bytes.byteLength > 0) {
        socket.write(frame({ kind: 'data', offset, stderr, bytes: bytes.toString('base64') }));
        offset += bytes.byteLength;
      }
    }
    socket.end(frame({ kind: 'exit', outcome: { kind: 'code', value: ran.code ?? 0 } }));
    sandbox.logs += Buffer.from(ran.stdout ?? '').toString();
  }
}

// The data frames a client sends until its `eof`.
async function readInput(socket: Duplex, head: Buffer): Promise<Buffer> {
  let buffer = head;
  const input: Buffer[] = [];
  const chunks = socket[Symbol.asyncIterator]() as AsyncIterator<Buffer>;
  while (true) {
    while (buffer.byteLength >= 4 && buffer.byteLength >= 4 + buffer.readUInt32BE(0)) {
      const length = buffer.readUInt32BE(0);
      const event = JSON.parse(buffer.subarray(4, 4 + length).toString()) as Json;
      buffer = buffer.subarray(4 + length);
      if (event.kind === 'eof') {
        return Buffer.concat(input);
      }
      if (event.kind === 'data') {
        input.push(Buffer.from(String(event.bytes), 'base64'));
      }
    }
    const next = await chunks.next();
    if (next.done) {
      return Buffer.concat(input);
    }
    buffer = Buffer.concat([buffer, next.value]);
  }
}
