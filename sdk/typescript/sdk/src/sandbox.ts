import { randomUUID } from 'node:crypto';

import { CapsidError, failure, Internal, NotFound, TimedOut } from './errors.ts';
import type {
  Checkpoint as CheckpointRecord,
  Creation,
  Entry,
  ExitOutcome,
  FsOperation,
  FsReply,
  GuestResult,
  Instance,
  Operation,
  RestoreReply,
  RunResponse,
  RunSpec,
  Size,
} from './generated/api.ts';
import { EXEC_PROTOCOL, Session } from './session.ts';
import type { Transport } from './transport.ts';

// The main process waits until it is stopped, with any image's /bin/sh.
const IDLE = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done";

const START_TIMEOUT = 300;

const STOP_TIMEOUT = 60;

const CHECKPOINT_TIMEOUT = 300;

const POLL_MS = 200;

// What a command gets when it runs past its timeout; the guest forwards no
// SIGKILL.
const SIGTERM = 15;

// A read or a write moves at most this much, as `capsid_protocol::fs::MAX_DATA_BYTES`.
const MAX_DATA_BYTES = 1024 * 1024;

// How long an attach waits for the command's earlier attachment to let go.
const ATTACH_TIMEOUT_MS = 5000;

const ATTACH_PAUSE_MS = 50;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function milliseconds(seconds: number): number {
  return Math.round(seconds * 1000);
}

// Polls `probe` until it returns a value, for at most `timeout` seconds.
async function until<T>(
  timeout: number,
  what: string,
  probe: () => Promise<T | undefined>,
): Promise<T> {
  const deadline = Date.now() + milliseconds(timeout);
  while (true) {
    const found = await probe();
    if (found !== undefined) {
      return found;
    }
    if (Date.now() > deadline) {
      throw new TimedOut('timed_out', `${what} took longer than ${timeout} s`);
    }
    await sleep(POLL_MS);
  }
}

function segment(value: string): string {
  return encodeURIComponent(value);
}

// Waits for an operation to complete, and throws the error of its failure.
export async function waitOperation(
  transport: Transport,
  id: string,
  timeout: number,
): Promise<Operation> {
  return until(timeout, `operation ${id}`, async () => {
    const operation = await transport.call<Operation>('GET', `/operations/${id}`);
    if (operation.state.kind === 'failed') {
      throw failure(operation.state.category ?? 'internal', operation.state.reason);
    }
    return operation.state.kind === 'complete' ? operation : undefined;
  });
}

export interface CreateOptions {
  name?: string;
  cpus?: number;
  memoryMib?: number;
  writableMib?: number;
  runtime?: RunSpec['runtime'];
  egress?: RunSpec['egress'];
  env?: Record<string, string>;
  workdir?: string;
  // Seconds after which the sandbox stops, even if this process is gone.
  lifetime?: number;
  // Seconds idle after which it sleeps until its next use.
  sleepAfter?: number;
  labels?: Record<string, string>;
  // Any other field of the run, which wins over the options above.
  spec?: Partial<RunSpec>;
}

export interface ExecOptions {
  // Written to the command's standard input, which then ends.
  input?: Uint8Array | string;
  env?: Record<string, string>;
  workdir?: string;
  user?: string;
  // A terminal of this size; its output then comes as standard output only.
  tty?: Size;
  // Seconds after which the command gets SIGTERM and the call throws
  // `TimedOut`, without limit by default.
  timeout?: number;
}

export interface ExecResult {
  // The exit status, or 128 and the signal's number for a signal.
  exitCode: number;
  outcome: ExitOutcome;
  stdout: Buffer;
  stderr: Buffer;
}

function exitCode(outcome: ExitOutcome): number {
  switch (outcome.kind) {
    case 'code':
      return outcome.value;
    case 'signal':
      return 128 + outcome.value;
    default:
      return -1;
  }
}

// A command started with `spawn`, which runs whether or not anything is
// attached to it.
export class Process {
  readonly sandbox: Sandbox;

  readonly request: string;

  readonly attempt: string;

  constructor(sandbox: Sandbox, request: string, attempt: string) {
    this.sandbox = sandbox;
    this.request = request;
    this.attempt = attempt;
  }

  // Attaches to the command, with its output from `offset`.
  async attach(offset = 0): Promise<Session> {
    const route = `/instances/${segment(this.sandbox.name)}/exec-sessions/${this.request}/attach`;
    const deadline = Date.now() + ATTACH_TIMEOUT_MS;
    while (true) {
      try {
        const { socket, head } = await this.sandbox.transport.upgrade(route, EXEC_PROTOCOL, {
          query: { offset, attempt: this.attempt },
        });
        return new Session(socket, head, offset);
      } catch (error) {
        // The command's last attachment may not have let go yet.
        if (
          !(error instanceof CapsidError) ||
          error.category !== 'conflict' ||
          Date.now() > deadline
        ) {
          throw error;
        }
        await sleep(ATTACH_PAUSE_MS);
      }
    }
  }

  // Waits for the command and returns what it wrote from `offset`.
  async wait(offset = 0): Promise<ExecResult> {
    return collect(await this.attach(offset));
  }
}

async function collect(session: Session, timeout?: number): Promise<ExecResult> {
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  let expired = false;
  const timer =
    timeout === undefined
      ? undefined
      : setTimeout(() => {
          expired = true;
          session.signal(SIGTERM);
          session.close();
        }, milliseconds(timeout));
  try {
    const events = session.events();
    while (true) {
      const next = await events.next().catch((error: unknown) => {
        if (expired) {
          throw new TimedOut('timed_out', `the command ran longer than ${timeout} s`);
        }
        throw error;
      });
      if (next.done) {
        return {
          exitCode: exitCode(next.value),
          outcome: next.value,
          stdout: Buffer.concat(stdout),
          stderr: Buffer.concat(stderr),
        };
      }
      (next.value.stderr ? stderr : stdout).push(Buffer.from(next.value.bytes));
    }
  } finally {
    clearTimeout(timer);
  }
}

// The files of a running sandbox; paths are absolute or relative to the
// working directory of its main process.
export class Files {
  private readonly sandbox: Sandbox;

  constructor(sandbox: Sandbox) {
    this.sandbox = sandbox;
  }

  private operation(operation: FsOperation): Promise<FsReply> {
    return this.sandbox.transport.call('POST', `/instances/${segment(this.sandbox.name)}/fs`, {
      body: { operation },
    });
  }

  async stat(path: string, follow = false): Promise<Entry> {
    const reply = await this.operation({ op: 'stat', path, follow });
    if (reply.kind !== 'stat') {
      throw new Internal('internal', `stat answered ${reply.kind}`);
    }
    return reply.entry;
  }

  async list(path = '.'): Promise<Entry[]> {
    const entries: Entry[] = [];
    let after: string | undefined;
    while (true) {
      const reply = await this.operation({ op: 'list', path, after });
      if (reply.kind !== 'listed') {
        throw new Internal('internal', `list answered ${reply.kind}`);
      }
      entries.push(...reply.entries);
      if (reply.next === undefined || reply.next === null) {
        return entries;
      }
      after = reply.next;
    }
  }

  // The file's bytes from `offset`, `length` of them or to its end.
  async read(path: string, offset = 0, length?: number): Promise<Buffer> {
    const parts: Buffer[] = [];
    let at = offset;
    let left = length ?? Number.POSITIVE_INFINITY;
    while (left > 0) {
      const want = Math.min(left, MAX_DATA_BYTES);
      const reply = await this.operation({ op: 'read', path, offset: at, length: want });
      if (reply.kind !== 'read') {
        throw new Internal('internal', `read answered ${reply.kind}`);
      }
      const part = Buffer.from(reply.data, 'base64');
      parts.push(part);
      at += part.byteLength;
      left -= part.byteLength;
      if (reply.end || part.byteLength === 0) {
        break;
      }
    }
    return Buffer.concat(parts);
  }

  // How long the file is, or 0 if there is none.
  private async size(path: string): Promise<number> {
    try {
      return (await this.stat(path, true)).size;
    } catch (error) {
      if (error instanceof NotFound) {
        return 0;
      }
      throw error;
    }
  }

  // Writes the file whole, or after its end with `append`.
  async write(
    path: string,
    data: Uint8Array | string,
    options: { append?: boolean; mode?: number } = {},
  ): Promise<void> {
    const bytes = typeof data === 'string' ? Buffer.from(data) : Buffer.from(data);
    let offset = options.append ? await this.size(path) : 0;
    let start = 0;
    do {
      const piece = bytes.subarray(start, start + MAX_DATA_BYTES);
      await this.operation({
        op: 'write',
        path,
        offset,
        data: piece.toString('base64'),
        create: true,
        truncate: !options.append && start === 0,
        mode: options.mode,
      });
      offset += piece.byteLength;
      start += piece.byteLength;
    } while (start < bytes.byteLength);
  }

  async chmod(path: string, mode: number): Promise<void> {
    await this.operation({ op: 'set', path, mode });
  }

  async mkdir(path: string, parents = false): Promise<void> {
    await this.operation({ op: 'mkdir', path, parents });
  }

  async remove(
    path: string,
    options: { recursive?: boolean; missingOk?: boolean } = {},
  ): Promise<void> {
    await this.operation({
      op: 'remove',
      path,
      recursive: options.recursive ?? false,
      missing_ok: options.missingOk ?? false,
    });
  }

  async rename(from: string, to: string): Promise<void> {
    await this.operation({ op: 'rename', from, to });
  }
}

// A checkpoint of a sandbox, to fork new sandboxes from or restore it to.
export class Checkpoint {
  private readonly transport: Transport;

  readonly id: string;

  constructor(transport: Transport, id: string) {
    this.transport = transport;
    this.id = id;
  }

  inspect(): Promise<CheckpointRecord> {
    return this.transport.call('GET', `/checkpoints/${this.id}`);
  }

  // New sandboxes from the checkpoint, running once this returns.
  async fork(names: string[]): Promise<Sandbox[]> {
    const created = await this.transport.call<Creation[]>('POST', `/checkpoints/${this.id}/fork`, {
      body: { request_id: randomUUID(), names },
    });
    const sandboxes = created.map((creation) => new Sandbox(this.transport, creation.instance.id));
    try {
      for (const creation of created) {
        await waitOperation(this.transport, creation.operation.id, START_TIMEOUT);
      }
      for (const sandbox of sandboxes) {
        await sandbox.waitRunning();
      }
    } catch (error) {
      await Promise.allSettled(sandboxes.map((sandbox) => sandbox.remove()));
      throw error;
    }
    return sandboxes;
  }

  // Restores the sandbox it came from to this checkpoint.
  async restore(): Promise<void> {
    const reply = await this.transport.call<RestoreReply>(
      'POST',
      `/checkpoints/${this.id}/restore`,
      {
        body: { request_id: randomUUID() },
      },
    );
    await waitOperation(this.transport, reply.operation.id, CHECKPOINT_TIMEOUT);
    await new Sandbox(this.transport, reply.operation.instance).waitRunning();
  }

  // Makes the checkpoint movable to other hosts.
  async export(): Promise<void> {
    await this.transport.call('POST', `/checkpoints/${this.id}/export`);
    await until(CHECKPOINT_TIMEOUT * 2, `export of ${this.id}`, async () =>
      (await this.inspect()).export === 'ready' ? true : undefined,
    );
  }

  async remove(): Promise<void> {
    await this.transport.call('POST', `/checkpoints/${this.id}/remove`, {
      body: { request_id: randomUUID() },
    });
  }
}

// A long-lived sandbox, by name or ID.
export class Sandbox {
  readonly transport: Transport;

  readonly name: string;

  readonly fs: Files;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
    this.fs = new Files(this);
  }

  // Starts a sandbox from an image whose main process waits until it is
  // stopped, and returns it once it runs.
  static async create(
    transport: Transport,
    image: string,
    options: CreateOptions = {},
  ): Promise<Sandbox> {
    const name = options.name ?? `sandbox-${randomUUID().replaceAll('-', '').slice(0, 12)}`;
    const run: RunSpec = {
      name,
      image,
      entrypoint: '/bin/sh',
      argv: ['-c', IDLE],
      pull_policy: 'missing',
      resources: {
        vcpus: options.cpus ?? 1,
        memory_mib: options.memoryMib ?? 512,
        writable_mib: options.writableMib ?? 1024,
      },
      runtime: options.runtime ?? 'firecracker',
      egress: options.egress ?? 'none',
      environment: options.env ?? {},
      working_directory: options.workdir,
      lifetime_ms: options.lifetime === undefined ? undefined : milliseconds(options.lifetime),
      sleep_after_ms:
        options.sleepAfter === undefined ? undefined : milliseconds(options.sleepAfter),
      placement: options.labels === undefined ? undefined : { labels: options.labels },
      ...options.spec,
    };
    const requestId = randomUUID();
    let reply = await transport.call<RunResponse>('POST', '/runs', {
      body: { request_id: requestId, run },
    });
    const creation = await until(START_TIMEOUT, `the run of ${name}`, async () => {
      if ('instance' in reply) {
        return reply;
      }
      if (reply.state.kind === 'failed') {
        throw new Internal('internal', reply.state.reason);
      }
      if (reply.state.kind === 'cancelled') {
        throw new Internal('internal', `the run of ${name} was cancelled`);
      }
      reply = await transport.call<RunResponse>('GET', `/runs/${requestId}`);
      return undefined;
    });
    await waitOperation(transport, creation.operation.id, START_TIMEOUT);
    const sandbox = new Sandbox(transport, name);
    await sandbox.waitRunning();
    return sandbox;
  }

  private route(suffix = ''): string {
    return `/instances/${segment(this.name)}${suffix}`;
  }

  inspect(): Promise<Instance> {
    return this.transport.call('GET', this.route());
  }

  // Returns once the sandbox runs, and throws if it stopped or failed.
  async waitRunning(timeout = START_TIMEOUT): Promise<Instance> {
    return until(timeout, `the start of ${this.name}`, async () => {
      const instance = await this.inspect();
      const observed = instance.observed;
      switch (observed.kind) {
        case 'running':
          return instance;
        case 'failed':
          throw failure(observed.category ?? 'internal', observed.reason);
        case 'stopped':
        case 'unknown':
        case 'removed':
          throw new Internal('internal', `${this.name} is ${observed.kind}`);
        default:
          return undefined;
      }
    });
  }

  // Starts `argv` and returns it without waiting; with `stdin`, its input
  // stays open for a session to write to.
  async spawn(argv: string[], options: ExecOptions & { stdin?: boolean } = {}): Promise<Process> {
    const woken = await this.transport.call<Instance>('POST', this.route('/wake'));
    if (woken.attempt === undefined || woken.attempt === null) {
      throw new Internal('internal', `${this.name} has no attempt`);
    }
    const request = randomUUID();
    const result = await this.transport.call<GuestResult>('POST', this.route('/exec-sessions'), {
      body: {
        expected_attempt: woken.attempt,
        request_id: request,
        argv,
        overrides: {
          user: options.user,
          working_directory: options.workdir,
          environment: options.env ?? {},
        },
        options: {
          tty: options.tty !== undefined,
          stdin: options.stdin ?? options.input !== undefined,
        },
        initial_size: options.tty,
      },
    });
    if (result.kind === 'error') {
      throw failure(result.category, result.message);
    }
    return new Process(this, request, woken.attempt);
  }

  // Runs `argv` and waits for it to exit.
  async exec(argv: string[], options: ExecOptions = {}): Promise<ExecResult> {
    const started = await this.spawn(argv, options);
    const session = await started.attach();
    if (options.input !== undefined) {
      session.write(options.input);
      session.end();
    }
    return collect(session, options.timeout);
  }

  // Starts `argv` with its input open and attaches to it, for a program to
  // drive, such as a shell with a terminal.
  async shell(argv: string[], options: ExecOptions = {}): Promise<Session> {
    const started = await this.spawn(argv, { ...options, stdin: true });
    return started.attach();
  }

  private async output(offset: number, wait: number): Promise<{ bytes: Buffer; next: number }> {
    const result = await this.transport.call<GuestResult>('GET', this.route('/logs'), {
      query: { offset, wait_ms: milliseconds(wait) },
    });
    if (result.kind === 'error') {
      throw failure(result.category, result.message);
    }
    if (result.kind !== 'logs') {
      throw new Internal('internal', `logs answered ${result.kind}`);
    }
    return { bytes: Buffer.from(result.bytes, 'base64'), next: result.next_offset };
  }

  // The output of the main process from `offset`, and where the next read
  // starts.
  async logs(offset = 0, wait = 0): Promise<{ text: string; next: number }> {
    const { bytes, next } = await this.output(offset, wait);
    return { text: bytes.toString(), next };
  }

  // The output of the main process as it comes, until it stops.
  async *follow(offset = 0): AsyncGenerator<string> {
    // A character may be split over two pages.
    const decoder = new TextDecoder();
    let next = offset;
    while (true) {
      const page = await this.output(next, 2);
      const text = decoder.decode(page.bytes, { stream: true });
      if (text) {
        yield text;
      }
      next = page.next;
      if (page.bytes.byteLength === 0 && (await this.inspect()).observed.kind !== 'running') {
        return;
      }
    }
  }

  // Captures the sandbox's memory and disks; it keeps running unless
  // `keepRunning` is false.
  async checkpoint(options: { name?: string; keepRunning?: boolean } = {}): Promise<Checkpoint> {
    const created = await this.transport.call<CheckpointRecord>('POST', '/checkpoints', {
      body: {
        request_id: randomUUID(),
        instance: this.name,
        name: options.name,
        keep_running: options.keepRunning ?? true,
      },
    });
    await until(CHECKPOINT_TIMEOUT, `checkpoint ${created.id}`, async () => {
      const checkpoint = await this.transport.call<CheckpointRecord>(
        'GET',
        `/checkpoints/${created.id}`,
      );
      if (checkpoint.state.kind === 'failed') {
        throw new Internal('internal', checkpoint.state.error);
      }
      return checkpoint.state.kind === 'creating' || checkpoint.state.kind === 'captured'
        ? undefined
        : checkpoint;
    });
    return new Checkpoint(this.transport, created.id);
  }

  // New sandboxes from a checkpoint of this one, which goes on running; the
  // checkpoint goes once they run.
  async fork(names: string[]): Promise<Sandbox[]> {
    const checkpoint = await this.checkpoint();
    try {
      return await checkpoint.fork(names);
    } finally {
      await checkpoint.remove();
    }
  }

  private async operation(action: 'stop' | 'remove'): Promise<void> {
    const operation = await this.transport.call<Operation>('POST', this.route(`/${action}`), {
      body: { request_id: randomUUID() },
    });
    await waitOperation(this.transport, operation.id, STOP_TIMEOUT);
  }

  // What the sandbox is now, or undefined once it is gone.
  private async observed(): Promise<string | undefined> {
    try {
      return (await this.inspect()).observed.kind;
    } catch (error) {
      if (error instanceof CapsidError && error.category === 'not_found') {
        return undefined;
      }
      throw error;
    }
  }

  // Stops the sandbox; its files stay until `remove`. One that has stopped
  // already is no error.
  async stop(): Promise<void> {
    try {
      await this.operation('stop');
    } catch (error) {
      if (!['stopped', 'failed', 'removed', undefined].includes(await this.observed())) {
        throw error;
      }
    }
  }

  // Stops the sandbox and removes it with its disk; one that is gone already
  // is no error.
  async remove(): Promise<void> {
    await this.stop();
    try {
      await this.operation('remove');
    } catch (error) {
      if ((await this.observed()) !== undefined) {
        throw error;
      }
    }
  }
}
