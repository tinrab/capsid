import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Duplex } from 'node:stream';
import { setTimeout as sleep } from 'node:timers/promises';

import { EXEC_PROTOCOL, MAX_FRAME_BYTES, encodeFrame, readFrames } from '@capsidjs/sdk/protocol';

import { type Json, Failure, conflict, invalid, notFound } from './failure.ts';
import { FakeImages } from './images.ts';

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
  executions: Map<string, Execution>;
}

interface Call {
  id: string;
  function: string;
  outcome: Json;
}

interface Ended {
  stdout: Buffer;
  stderr: Buffer;
  outcome: Json;
  timedOut: boolean;
}

// A command of a fake sandbox, which ends when its function returns, when it
// is signalled, or when its time is up, whichever comes first.
class Execution {
  readonly ended: Promise<Ended>;

  settled: Ended | undefined;

  // Runs a command that waits for its standard input.
  feed: ((stdin: Buffer) => void) | undefined;

  private settle: (ended: Ended) => void = () => {};

  constructor(timeout: number | undefined) {
    this.ended = new Promise((resolve) => {
      this.settle = resolve;
    });
    if (timeout !== undefined) {
      setTimeout(() => this.signal(15, true), timeout).unref();
    }
  }

  private end(ran: Ran, outcome: Json, timedOut = false) {
    this.settled ??= {
      stdout: Buffer.from(ran.stdout ?? ''),
      stderr: Buffer.from(ran.stderr ?? ''),
      outcome,
      timedOut,
    };
    this.settle(this.settled);
  }

  async run(command: () => Ran | Promise<Ran>) {
    try {
      const ran = await command();
      this.end(ran, { kind: 'code', value: ran.code ?? 0 });
    } catch (error) {
      this.end({ stderr: `${String(error)}\n` }, { kind: 'code', value: 1 });
    }
  }

  signal(signal: number, timedOut = false) {
    this.end({}, { kind: 'signal', value: signal }, timedOut);
  }

  // What it wrote from `offset`, with its standard output first.
  output(offset: number): Json {
    if (this.settled === undefined) {
      return { offset, next: offset };
    }
    const { stdout, stderr, outcome, timedOut } = this.settled;
    return {
      offset,
      next: stdout.byteLength + stderr.byteLength,
      stdout: base64(stdout.subarray(offset)),
      stderr: base64(stderr.subarray(Math.max(0, offset - stdout.byteLength))),
      timed_out: timedOut,
      exit: outcome,
    };
  }
}

function base64(data: string | Uint8Array | undefined): string {
  return Buffer.from(data ?? '').toString('base64');
}

function payload(value: unknown): Json {
  return { format: 'json', data: base64(JSON.stringify(value)) };
}

function frame(value: unknown): Buffer {
  return encodeFrame(Buffer.from(JSON.stringify(value)));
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
// checkpoints and forks, images, functions with handlers, objects of custom
// kinds, events, projects, tokens, and grants.
export class FakeDaemon {
  readonly socket: string;

  private readonly server: http.Server;

  private readonly directory: string | undefined;

  private readonly options: FakeOptions;

  readonly sandboxes = new Map<string, Sandbox>();

  private readonly checkpoints = new Map<
    string,
    { id: string; instance: string; files: Map<string, Buffer>; removed: boolean }
  >();

  private readonly forks = new Map<string, Json>();

  private readonly images: FakeImages;

  private readonly commits = new Map<string, Json>();

  private readonly calls = new Map<string, Call>();

  private readonly objects = new Map<string, Json>();

  private readonly projects: Json[] = [];

  private readonly tokens: Json[] = [];

  private readonly grants: Json[] = [];

  private readonly events: Json[] = [];

  private constructor(options: FakeOptions, socket: string, directory: string | undefined) {
    this.options = options;
    this.images = new FakeImages(this.project);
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
      throw conflict(`instance ${name} already exists`);
    }
    const sandbox: Sandbox = {
      id: randomUUID(),
      name,
      attempt: randomUUID(),
      state: 'running',
      spec,
      files: new Map(files),
      logs: '',
      executions: new Map(),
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
      case 'GET runtimes':
        return ['firecracker'];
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
            next: offset + bytes.byteLength,
            truncated: false,
            bytes: bytes.toString('base64'),
          };
        }
        if (third === 'exec') {
          const execution = this.execution(this.find(second), fourth ?? '');
          await Promise.race([execution.ended, sleep(Number(query.get('wait_ms') ?? 0))]);
          return { kind: 'exec', output: execution.output(Number(query.get('offset') ?? 0)) };
        }
        return this.instance(this.find(second));
      case 'POST instances':
        return this.instanceAction(this.find(second ?? ''), third ?? '', fourth, body);
      case 'POST checkpoints':
        return this.checkpointAction(second, third, body);
      case 'GET checkpoints':
        if (second === undefined) {
          return [...this.checkpoints.values()]
            .filter((found) => !found.removed)
            .map((found) => this.checkpoint(found));
        }
        return this.checkpoint(this.findCheckpoint(second));
      case 'GET forks': {
        const fork = this.forks.get(second ?? '');
        if (fork === undefined) {
          throw notFound(`fork ${second}`);
        }
        return fork;
      }
      case 'GET images':
        return second === undefined ? this.images.list() : this.images.inspect(second);
      case 'GET image-history':
        return this.images.history(second ?? '');
      case 'GET image-requests': {
        const commit = this.commits.get(second ?? '');
        if (commit === undefined) {
          throw notFound(`image request ${second}`);
        }
        return commit;
      }
      case 'POST image-tags':
        return this.images.tag(String(body.image), String(body.name));
      case 'POST image-rollbacks':
        return this.images.rollback(String(body.image));
      case 'POST image-removals':
        return this.images.remove(String(body.image));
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
    const sandbox = this.create(run.name, run, this.images.files(run.image));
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
        if (sandbox.state === 'running' && body.force !== true) {
          throw conflict('stop the instance and confirm termination before removal');
        }
        sandbox.state = 'removed';
        this.event('instance', sandbox.id, sandbox.name, 'removed', 'removed');
        return this.operation(sandbox, 'remove');
      case 'fork':
        return this.fork(sandbox.files, body);
      case 'commit':
        return this.commit(sandbox, body);
      case 'exec':
        if (request !== undefined) {
          this.execution(sandbox, request).signal(Number(body.signal));
          return { kind: 'accepted' };
        }
        return this.exec(sandbox, body);
      case 'fs':
        return this.fs(sandbox, (body.operation ?? {}) as Json);
      default:
        throw notFound(`instance action ${action}`);
    }
  }

  private commit(sandbox: Sandbox, body: Json): Json {
    const name = String(body.name);
    const origin = { kind: 'commit', instance: sandbox.id, name: sandbox.name };
    const commit = {
      request_id: body.request_id,
      project: this.project,
      name,
      state: { kind: 'ready', image: this.images.add(name, origin, sandbox.files) },
    };
    this.commits.set(String(body.request_id), commit);
    return commit;
  }

  private execution(sandbox: Sandbox, request: string): Execution {
    const execution = sandbox.executions.get(request);
    if (execution === undefined) {
      throw notFound(`command ${request}`);
    }
    return execution;
  }

  // Starts a command, or finds the one that this request started. One that
  // reads its standard input runs once a session has sent all of it.
  private exec(sandbox: Sandbox, body: Json): Json {
    const request = String(body.request_id);
    if (!sandbox.executions.has(request)) {
      const options = (body.options ?? {}) as { stdin?: boolean; timeout_ms?: number };
      const argv = body.argv as string[];
      const execution = new Execution(options.timeout_ms);
      sandbox.executions.set(request, execution);
      const run = (stdin: Buffer) =>
        execution.run(() => (this.options.exec ?? defaultCommand)(argv, stdin, sandbox.files));
      if (options.stdin === true) {
        execution.feed = run;
      } else {
        void run(Buffer.alloc(0));
      }
      void execution.ended.then(({ stdout }) => {
        sandbox.logs += stdout.toString();
      });
    }
    return { kind: 'exec', output: { offset: 0, next: 0 } };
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
        modified_at: Date.now(),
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

  private fork(files: Map<string, Buffer>, body: Json): Json {
    const instances = (body.names as string[]).map((name) => this.create(name, {}, files).id);
    const fork = { request: body, project: this.project, instances, state: { kind: 'started' } };
    this.forks.set(String(body.request_id), fork);
    return fork;
  }

  private findCheckpoint(id: string) {
    const checkpoint = this.checkpoints.get(id);
    if (checkpoint === undefined) {
      throw notFound(`checkpoint ${id}`);
    }
    return checkpoint;
  }

  private checkpoint(checkpoint: { id: string; instance: string; removed: boolean }): Json {
    return {
      id: checkpoint.id,
      project: this.project,
      instance: checkpoint.instance,
      state: { kind: checkpoint.removed ? 'deleted' : 'ready' },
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
      const checkpoint = {
        id: randomUUID(),
        instance: sandbox.id,
        files: new Map(sandbox.files),
        removed: false,
      };
      this.checkpoints.set(checkpoint.id, checkpoint);
      if (body.keep_running === false) {
        sandbox.state = 'stopped';
      }
      return this.checkpoint(checkpoint);
    }
    const checkpoint = this.findCheckpoint(id);
    switch (action) {
      case 'fork':
        return this.fork(checkpoint.files, body);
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
        checkpoint.removed = true;
        checkpoint.files.clear();
        return this.checkpoint(checkpoint);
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
      throw conflict(`${key(name)} is at revision ${revision}, not ${body.if_revision}`);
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
    const execution = sandbox.executions.get(parts[3] ?? '');
    if (execution === undefined || request.headers.upgrade !== EXEC_PROTOCOL) {
      socket.end('HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n');
      return;
    }
    socket.write(
      `HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: ${EXEC_PROTOCOL}\r\n\r\n`,
    );
    if (execution.feed !== undefined) {
      const run = execution.feed;
      execution.feed = undefined;
      void readInput(socket, head).then(run);
    }
    const ended = await execution.ended;
    let offset = 0;
    for (const [stderr, bytes] of [
      [false, ended.stdout],
      [true, ended.stderr],
    ] as const) {
      if (bytes.byteLength > 0) {
        socket.write(frame({ kind: 'data', offset, stderr, bytes: bytes.toString('base64') }));
        offset += bytes.byteLength;
      }
    }
    socket.end(frame({ kind: 'exit', outcome: ended.outcome, timed_out: ended.timedOut }));
  }
}

// The data frames a client sends until its `eof`.
async function readInput(socket: Duplex, head: Buffer): Promise<Buffer> {
  const input: Buffer[] = [];
  for await (const body of readFrames(head, socket, MAX_FRAME_BYTES)) {
    const event = JSON.parse(body.toString()) as Json;
    if (event.kind === 'eof') {
      break;
    }
    if (event.kind === 'data') {
      input.push(Buffer.from(String(event.bytes), 'base64'));
    }
  }
  return Buffer.concat(input);
}
