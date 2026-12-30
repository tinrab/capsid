import { randomUUID } from 'node:crypto';

import {
  Busy,
  Conflict,
  failure,
  Internal,
  InvalidInput,
  NotFound,
  QuotaExceeded,
  TimedOut,
} from './errors.ts';
import { Forward } from './forward.ts';
import type {
  Checkpoint as CheckpointRecord,
  Delay,
  Egress,
  Entry,
  ExecOutput,
  ExitOutcome,
  Fork,
  FsOperation,
  FsReply,
  GuestResult,
  ImageOperation,
  Instance,
  LinkKind,
  Link as LinkRecord,
  Operation,
  RemoveRequest,
  RestoreReply,
  RunIntent,
  RunResponse,
  RunSpec,
  SandboxChange,
  Size,
} from './generated/api.ts';
import { EXEC_PROTOCOL, MAX_FILE_PIECE_BYTES } from './generated/constants.ts';
import { tagged } from './images.ts';
import { segment } from './route.ts';
import { usualRuntime } from './runtime.ts';
import { Session } from './session.ts';
import { deadline, milliseconds, sleep } from './time.ts';
import type { Transport } from './transport.ts';

// The main process waits until it is stopped, with any image's /bin/sh.
const IDLE = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done";

const START_TIMEOUT = 300;

const STOP_TIMEOUT = 60;

const CHECKPOINT_TIMEOUT = 300;

// A fork on another worker waits while the checkpoint travels there.
const FORK_TIMEOUT = 600;

// The daemon has 30 minutes to read a sandbox's changes.
const COMMIT_TIMEOUT = 2400;

// How many forks that found no room ask for it, and how often: the daemon
// forgets a fork's place in line once it isn't asked for anymore.
const FORKS_IN_LINE = 4;

const FORK_INTERVAL = 1;

const POLL_INTERVAL = 0.2;

// How long an attach waits for the command's earlier attachment to let go.
const DETACH_TIMEOUT = 5;

// How long an attach waits for a session to be free. The command runs and
// keeps its output meanwhile, so a caller that gave up at once and tried again
// would run it twice.
const SESSION_TIMEOUT = 60;

const ATTACH_INTERVAL = 0.05;

const MAX_ATTACH_INTERVAL = 1;

// How long one read of a followed log waits for output.
const LOG_WAIT = 2;

// How long an attach that failed with `error` is tried again.
function attachPatience(error: unknown): number {
  if (error instanceof Conflict) {
    return DETACH_TIMEOUT;
  }
  return error instanceof Busy || error instanceof QuotaExceeded ? SESSION_TIMEOUT : 0;
}

// Polls `probe` until it returns a value, for at most `timeout` seconds, or as
// many since `probe` last started over.
export async function until<T>(
  timeout: number,
  what: string,
  probe: (startOver: () => void) => Promise<T | undefined>,
): Promise<T> {
  let end = deadline(timeout);
  const startOver = () => {
    end = deadline(timeout);
  };
  while (true) {
    const found = await probe(startOver);
    if (found !== undefined) {
      return found;
    }
    if (Date.now() > end) {
      throw new TimedOut(`${what} took longer than ${timeout} s`);
    }
    await sleep(POLL_INTERVAL);
  }
}

// An operation once it's complete; throws the error of one that failed.
async function completed(transport: Transport, id: string): Promise<Operation | undefined> {
  const operation = await transport.call<Operation>('GET', `/operations/${segment(id)}`);
  if (operation.state.kind === 'failed') {
    throw failure(operation.state.category ?? 'internal', operation.state.reason);
  }
  return operation.state.kind === 'complete' ? operation : undefined;
}

async function waitOperation(
  transport: Transport,
  id: string,
  timeout: number,
): Promise<Operation> {
  return until(timeout, `operation ${id}`, () => completed(transport, id));
}

// Whether the leader still gets the image of the run.
function awaitsImage({ state }: RunIntent): boolean {
  if (state.kind !== 'pending') {
    return false;
  }
  switch (state.stage) {
    case 'capacity':
    case 'quota':
      return false;
    default:
      return true;
  }
}

// Whether the instance's worker still gets the files that it starts from.
function awaitsFiles({ observed }: Instance): boolean {
  if (observed.kind !== 'pending') {
    return false;
  }
  switch (observed.reason) {
    case 'fetching_image':
    case 'preparing_image':
    case 'fetching_bundle':
    case 'fetching_dataset':
      return true;
    default:
      return false;
  }
}

// Waits until every sandbox of a fork started; none is left when one didn't.
async function settledFork(transport: Transport, { request }: Fork): Promise<void> {
  const id = request.request_id;
  await until(FORK_TIMEOUT, `fork ${id}`, async () => {
    const { state } = await transport.call<Fork>('GET', `/forks/${segment(id)}`);
    if (state.kind === 'failed') {
      throw failure(state.category, state.reason);
    }
    return state.kind === 'started' ? true : undefined;
  });
}

function forked(transport: Transport, { request }: Fork): Sandbox[] {
  return request.names.map((name) => new Sandbox(transport, name));
}

async function waitFork(transport: Transport, fork: Fork): Promise<Sandbox[]> {
  await settledFork(transport, fork);
  const sandboxes = forked(transport, fork);
  for (const sandbox of sandboxes) {
    await sandbox.waitRunning();
  }
  return sandboxes;
}

// Starts a run and returns once its instance was launched.
export async function launch(transport: Transport, run: RunSpec): Promise<void> {
  const requestId = randomUUID();
  let reply = await transport.call<RunResponse>('POST', '/runs', {
    body: { request_id: requestId, run },
  });
  const creation = await until(START_TIMEOUT, `the run of ${run.name}`, async (startOver) => {
    if ('instance' in reply) {
      return reply;
    }
    if (reply.state.kind === 'failed') {
      throw new Internal(reply.state.reason);
    }
    if (reply.state.kind === 'cancelled') {
      throw new Internal(`the run of ${run.name} was cancelled`);
    }
    if (awaitsImage(reply)) {
      startOver();
    }
    reply = await transport.call<RunResponse>('GET', `/runs/${requestId}`);
    return undefined;
  });
  const { instance, operation } = creation;
  await until(START_TIMEOUT, `the start of ${run.name}`, async (startOver) => {
    const done = await completed(transport, operation.id);
    if (
      done === undefined &&
      awaitsFiles(await transport.call<Instance>('GET', `/instances/${segment(instance.id)}`))
    ) {
      startOver();
    }
    return done;
  });
}

// What a checkpoint can do with the files that the guest has cached.
export type PageCache = NonNullable<NonNullable<RunSpec['checkpoint']>['page_cache']>;

export interface CreateOptions {
  name?: string;
  cpus?: number;
  memoryMib?: number;
  // What it has for sure on a worker that promises its memory more than once,
  // all of it by default. With less, it may sleep to make room for others.
  memoryReserveMib?: number;
  writableMib?: number;
  // `firecracker` by default, or `gvisor` with a GPU or if no worker has KVM.
  runtime?: RunSpec['runtime'];
  // `none` by default, `public`, or `{ allow: { hosts, secrets } }`. A host is
  // `HOST[:PORT]`, and a secret `[ENV=]SECRET@HOST[:PORT][:FORM]`: Capsid adds
  // it to the requests for that host, and programs in the sandbox can't read
  // it. `public: true` in place of `hosts` allows all of them.
  egress?: Egress;
  // The private network it joins, by name or ID.
  network?: string;
  // The services of the network that it calls, each as `SERVICE:PORT`.
  allow?: string[];
  env?: Record<string, string>;
  workdir?: string;
  // Seconds after which the sandbox stops, even if this process is gone.
  lifetime?: number;
  // Seconds idle after which it sleeps until its next use.
  sleepAfter?: number;
  // What its checkpoints do with the files that the guest has cached, `auto` by
  // default, which drops them unless the sandbox runs on.
  pageCache?: PageCache;
  // Notes which memory changes, so a checkpoint that the sandbox runs on from
  // pauses it for less time.
  trackChanges?: boolean;
  // The image has a VNC server on port 5900, which a route with screens shows.
  screen?: boolean;
  // It can run containers of its own, as BuildKit and Podman do.
  containers?: boolean;
  // Labels of the workers that it may run on.
  labels?: Record<string, string>;
  // Tags of your own, by which `Client.sandboxes` finds it.
  tags?: Record<string, string>;
  // Any other field of the run, which wins over the options above.
  spec?: Partial<RunSpec>;
}

export interface UpdateOptions {
  // Seconds from now after which the sandbox stops, or `never`.
  lifetime?: number | 'never';
  // Seconds idle after which it sleeps, or `never`.
  sleepAfter?: number | 'never';
  // Tags to set, and with `null` to remove.
  tags?: Record<string, string | null>;
  // What it may reach from now on, in place of what it could. A sandbox that
  // started with `none` has no network card, so this can't change it.
  egress?: Egress;
  // Hosts to add to those it reaches, each as `HOST[:PORT]`.
  allowHosts?: string[];
  // Hosts at which Capsid adds a secret, each as `[ENV=]SECRET@HOST[:PORT][:FORM]`.
  secretHosts?: string[];
  // Hosts that it may no longer reach, with the secrets there.
  denyHosts?: string[];
}

function delay(value: number | 'never' | undefined): Delay | undefined {
  return typeof value === 'number' ? { after_ms: milliseconds(value) } : value;
}

function egressChange(options: UpdateOptions): SandboxChange['egress'] {
  const { egress, allowHosts, secretHosts, denyHosts } = options;
  const edits = allowHosts !== undefined || secretHosts !== undefined || denyHosts !== undefined;
  if (egress === undefined) {
    return edits
      ? { edit: { allow: allowHosts, secrets: secretHosts, deny: denyHosts } }
      : undefined;
  }
  if (edits) {
    throw new InvalidInput('`egress` replaces every host, so it goes without lists of hosts');
  }
  return { set: egress };
}

// How a run joins the private network that its options name.
export function attachment(options: {
  network?: string;
  allow?: string[];
}): RunSpec['private_network'] {
  const { network, allow } = options;
  if (network !== undefined) {
    return { network, allow };
  }
  if (allow !== undefined) {
    throw new InvalidInput('`allow` names services of a private network, so it needs `network`');
  }
  return undefined;
}

export interface CaptureOptions {
  name?: string;
  keepRunning?: boolean;
  pageCache?: PageCache;
}

export interface CommitOptions {
  // Keeps the base image's command, working directory, and user instead of the
  // sandbox's.
  baseProcess?: boolean;
}

export interface ExecOptions {
  // Written to the command's standard input, which then ends.
  input?: Uint8Array | string;
  env?: Record<string, string>;
  workdir?: string;
  user?: string;
  // A terminal of this size; its output then comes as standard output only.
  tty?: Size;
  // Seconds after which the command gets SIGTERM, and SIGKILL 10 seconds later,
  // even if this process is gone. Waiting for it then throws `TimedOut`.
  timeout?: number;
}

export interface CommandOutput {
  stdout: Buffer;
  stderr: Buffer;
  // Where this output starts, which is past the offset asked for when the
  // sandbox no longer keeps what lies between, and where the next read starts.
  offset: number;
  next: number;
  timedOut: boolean;
  // Set once the command exited and `next` is the end of its output.
  outcome?: ExitOutcome;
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
  private readonly transport: Transport;

  readonly sandbox: string;

  readonly request: string;

  readonly attempt: string;

  constructor(transport: Transport, sandbox: string, request: string, attempt: string) {
    this.transport = transport;
    this.sandbox = sandbox;
    this.request = request;
    this.attempt = attempt;
  }

  private route(suffix: string): string {
    return `/instances/${segment(this.sandbox)}/exec/${this.request}${suffix}`;
  }

  // Attaches to the command, with its output from `offset`.
  async attach(options: { offset?: number } = {}): Promise<Session> {
    const offset = options.offset ?? 0;
    const started = Date.now();
    let interval = ATTACH_INTERVAL;
    while (true) {
      try {
        const { socket, head } = await this.transport.upgrade(
          this.route('/attach'),
          EXEC_PROTOCOL,
          { query: { offset, attempt: this.attempt } },
        );
        return new Session(socket, head, offset);
      } catch (error) {
        if (Date.now() >= started + attachPatience(error) * 1000) {
          throw error;
        }
        await sleep(interval);
        interval = Math.min(interval * 2, MAX_ATTACH_INTERVAL);
      }
    }
  }

  // What the command wrote from `offset`, waiting up to `wait` seconds, at most
  // 10, for something new. Any number of readers may do this at once, also
  // while a session is attached.
  async read(options: { offset?: number; wait?: number } = {}): Promise<CommandOutput> {
    const { stdout, stderr, offset, next, timed_out, exit } = execOutput(
      await this.transport.call<GuestResult>('GET', this.route(''), {
        query: {
          attempt: this.attempt,
          offset: options.offset ?? 0,
          wait_ms: milliseconds(options.wait),
        },
      }),
    );
    return {
      stdout: Buffer.from(stdout ?? '', 'base64'),
      stderr: Buffer.from(stderr ?? '', 'base64'),
      offset,
      next,
      timedOut: timed_out ?? false,
      outcome: exit ?? undefined,
    };
  }

  // Sends the command a signal by number, such as 15 for SIGTERM.
  async signal(signal: number): Promise<void> {
    await this.transport.call('POST', this.route('/signal'), {
      body: { expected_attempt: this.attempt, signal },
    });
  }

  // Waits for the command and returns what it wrote from `offset`.
  async wait(options: { offset?: number } = {}): Promise<ExecResult> {
    return collect(await this.attach(options));
  }
}

function execOutput(result: GuestResult): ExecOutput {
  if (result.kind === 'error') {
    throw failure(result.category, result.message);
  }
  if (result.kind !== 'exec') {
    throw new Internal(`exec answered ${result.kind}`);
  }
  return result.output;
}

async function collect(session: Session): Promise<ExecResult> {
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  const events = session.events();
  while (true) {
    const next = await events.next();
    if (next.done) {
      const { outcome, timedOut } = next.value;
      if (timedOut) {
        throw new TimedOut('the command ran longer than its time limit and was ended');
      }
      return {
        exitCode: exitCode(outcome),
        outcome,
        stdout: Buffer.concat(stdout),
        stderr: Buffer.concat(stderr),
      };
    }
    (next.value.stderr ? stderr : stdout).push(Buffer.from(next.value.bytes));
  }
}

// The files of a running sandbox, by absolute path.
export class Files {
  private readonly transport: Transport;

  readonly sandbox: string;

  constructor(transport: Transport, sandbox: string) {
    this.transport = transport;
    this.sandbox = sandbox;
  }

  private operation(operation: FsOperation): Promise<FsReply> {
    return this.transport.call('POST', `/instances/${segment(this.sandbox)}/fs`, {
      body: { operation },
    });
  }

  // What the path is; with `follow`, what a link leads to.
  async stat(path: string, options: { follow?: boolean } = {}): Promise<Entry> {
    const reply = await this.operation({ op: 'stat', path, follow: options.follow ?? false });
    if (reply.kind !== 'stat') {
      throw new Internal(`stat answered ${reply.kind}`);
    }
    return reply.entry;
  }

  // The entries of a directory.
  async *list(path: string): AsyncGenerator<Entry> {
    let after: string | undefined;
    do {
      const reply = await this.operation({ op: 'list', path, after });
      if (reply.kind !== 'listed') {
        throw new Internal(`list answered ${reply.kind}`);
      }
      yield* reply.entries;
      after = reply.next ?? undefined;
    } while (after !== undefined);
  }

  // The file's bytes from `offset`, `length` of them or to its end.
  async read(path: string, options: { offset?: number; length?: number } = {}): Promise<Buffer> {
    const parts: Buffer[] = [];
    let at = options.offset ?? 0;
    let left = options.length ?? Number.POSITIVE_INFINITY;
    while (left > 0) {
      const want = Math.min(left, MAX_FILE_PIECE_BYTES);
      const reply = await this.operation({ op: 'read', path, offset: at, length: want });
      if (reply.kind !== 'read') {
        throw new Internal(`read answered ${reply.kind}`);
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
      return (await this.stat(path, { follow: true })).size;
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
      const piece = bytes.subarray(start, start + MAX_FILE_PIECE_BYTES);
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

  async mkdir(path: string, options: { parents?: boolean } = {}): Promise<void> {
    await this.operation({ op: 'mkdir', path, parents: options.parents ?? false });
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

// A link to a sandbox's screen or DevTools, which lets whoever has its URL in.
export class Link {
  private readonly transport: Transport;

  private readonly sandbox: string;

  readonly id: string;

  readonly url: string;

  readonly expiresAt: Date;

  constructor(transport: Transport, sandbox: string, made: LinkRecord) {
    this.transport = transport;
    this.sandbox = sandbox;
    this.id = made.id;
    this.url = made.url;
    this.expiresAt = new Date(made.expires_at);
  }

  // Ends the link and the connections it opened, if its time isn't up yet.
  async remove(): Promise<void> {
    const route = `/instances/${segment(this.sandbox)}/links/${segment(this.id)}/remove`;
    try {
      await this.transport.call('POST', route);
    } catch (error) {
      if (!(error instanceof NotFound)) {
        throw error;
      }
    }
  }
}

export interface ForkOptions {
  // Starts the forks that have room, and the others as sandboxes stop or sleep;
  // when one fails, the others stay.
  gradually?: boolean;
}

// A checkpoint of a sandbox, to fork new sandboxes from or restore it to.
export class Checkpoint {
  private readonly transport: Transport;

  readonly id: string;

  constructor(transport: Transport, id: string) {
    this.transport = transport;
    this.id = id;
  }

  private route(suffix = ''): string {
    return `/checkpoints/${segment(this.id)}${suffix}`;
  }

  inspect(): Promise<CheckpointRecord> {
    return this.transport.call('GET', this.route());
  }

  // New sandboxes from the checkpoint. All of them run once this returns, or
  // none is left, unless they start `gradually`.
  async fork(names: string[], options: ForkOptions = {}): Promise<Sandbox[]> {
    if (options.gradually) {
      return this.forkGradually(names);
    }
    return waitFork(this.transport, await this.request(names, randomUUID()));
  }

  private request(names: string[], requestId: string, queued = false): Promise<Fork> {
    return this.transport.call('POST', this.route('/fork'), {
      body: { request_id: requestId, names, queued },
    });
  }

  private async forkGradually(names: string[]): Promise<Sandbox[]> {
    const started: Fork[] = [];
    const waiting = names.map((name) => ({ name, requestId: randomUUID() }));
    while (waiting.length > 0) {
      const refused: typeof waiting = [];
      while (refused.length < FORKS_IN_LINE) {
        const next = waiting.shift();
        if (next === undefined) {
          break;
        }
        try {
          started.push(await this.request([next.name], next.requestId, true));
        } catch (error) {
          if (!(error instanceof Busy)) {
            throw error;
          }
          refused.push(next);
        }
      }
      waiting.unshift(...refused);
      if (waiting.length > 0) {
        await sleep(FORK_INTERVAL);
      }
    }
    // Every one of them settles before the first failure is thrown.
    const settled = await Promise.allSettled(
      started.map((fork) => settledFork(this.transport, fork)),
    );
    for (const outcome of settled) {
      if (outcome.status === 'rejected') {
        throw outcome.reason;
      }
    }
    return started.flatMap((fork) => forked(this.transport, fork));
  }

  // Restores the sandbox it came from to this checkpoint.
  async restore(): Promise<void> {
    const reply = await this.transport.call<RestoreReply>('POST', this.route('/restore'), {
      body: { request_id: randomUUID() },
    });
    await waitOperation(this.transport, reply.operation.id, CHECKPOINT_TIMEOUT);
    await new Sandbox(this.transport, reply.operation.instance).waitRunning();
  }

  // Makes the checkpoint movable to other hosts.
  async export(): Promise<void> {
    await this.transport.call('POST', this.route('/export'));
    await until(CHECKPOINT_TIMEOUT * 2, `export of ${this.id}`, async () =>
      (await this.inspect()).export === 'ready' ? true : undefined,
    );
  }

  // Removes the checkpoint, and returns once it is gone.
  async remove(): Promise<void> {
    await this.transport.call('POST', this.route('/remove'), {
      body: { request_id: randomUUID() },
    });
    await until(CHECKPOINT_TIMEOUT, `removal of ${this.id}`, async () =>
      (await this.inspect()).state.kind === 'deleted' ? true : undefined,
    );
  }
}

// A long-lived sandbox, by name or ID.
export class Sandbox {
  protected readonly transport: Transport;

  readonly name: string;

  readonly fs: Files;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
    this.fs = new Files(transport, name);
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
        memory_reserve_mib: options.memoryReserveMib,
        writable_mib: options.writableMib ?? 1024,
      },
      runtime:
        options.spec?.runtime ??
        options.runtime ??
        (await usualRuntime(transport, options.spec?.resources?.gpu != null)),
      egress: options.egress ?? 'none',
      private_network: attachment(options),
      environment: options.env ?? {},
      working_directory: options.workdir,
      lifetime_ms: milliseconds(options.lifetime),
      sleep_after_ms: milliseconds(options.sleepAfter),
      checkpoint: { page_cache: options.pageCache, track_changes: options.trackChanges },
      screen: options.screen,
      containers: options.containers,
      placement: options.labels === undefined ? undefined : { labels: options.labels },
      tags: options.tags,
      ...options.spec,
    };
    await launch(transport, run);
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

  // Changes the sandbox while it runs, sleeps, or is stopped, and returns once
  // it runs with the change.
  update(options: UpdateOptions): Promise<Instance> {
    return this.transport.call('POST', this.route('/set'), {
      body: {
        request_id: randomUUID(),
        change: {
          lifetime: delay(options.lifetime),
          sleep_after: delay(options.sleepAfter),
          tags: options.tags,
          egress: egressChange(options),
        } satisfies SandboxChange,
      },
    });
  }

  // Returns once the sandbox runs, and throws if it stopped or failed.
  async waitRunning(options: { timeout?: number } = {}): Promise<Instance> {
    return until(options.timeout ?? START_TIMEOUT, `the start of ${this.name}`, async () => {
      const instance = await this.inspect();
      const observed = instance.observed;
      switch (observed.kind) {
        case 'running':
          return instance;
        case 'failed':
          throw failure(observed.category ?? 'internal', observed.reason);
        case 'stopped':
        case 'interrupted':
        case 'unknown':
        case 'removed':
          throw new Internal(`${this.name} is ${observed.kind}`);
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
      throw new Internal(`${this.name} has no attempt`);
    }
    const request = randomUUID();
    const result = await this.transport.call<GuestResult>('POST', this.route('/exec'), {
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
          timeout_ms: milliseconds(options.timeout),
        },
        initial_size: options.tty,
      },
    });
    execOutput(result);
    return new Process(this.transport, this.name, request, woken.attempt);
  }

  // Runs `argv` and waits for it to exit.
  async exec(argv: string[], options: ExecOptions = {}): Promise<ExecResult> {
    const started = await this.spawn(argv, options);
    const session = await started.attach();
    if (options.input !== undefined) {
      session.write(options.input);
      session.end();
    }
    return collect(session);
  }

  // Starts `argv` with its input open and attaches to it, for a program to
  // drive, such as a shell with a terminal.
  async shell(argv: string[], options: ExecOptions = {}): Promise<Session> {
    const started = await this.spawn(argv, { ...options, stdin: true });
    return started.attach();
  }

  // An address of this machine that leads to a port in the sandbox, where a
  // program has to listen on the loopback address. Close it when done.
  forward(port: number): Promise<Forward> {
    return Forward.listen(this.transport, this.route(`/tcp/${port}`));
  }

  // A link whose URL opens the sandbox's screen to whoever has it for `ttl`
  // seconds, an hour by default and up to 12, or until it is removed. The holder
  // of a `view` link only watches, that of a `control` link uses the mouse and
  // the keyboard too, and a `devtools` link is the address of a browser for
  // Playwright's `connectOverCDP`. Pages of the origins in `embed` may show the
  // screen in a frame. The project needs a route to its screens.
  async link(kind: LinkKind, options: { ttl?: number; embed?: string[] } = {}): Promise<Link> {
    const made = await this.transport.call<LinkRecord>('POST', this.route('/links'), {
      body: { kind, ttl_ms: milliseconds(options.ttl), embed: options.embed },
    });
    return new Link(this.transport, this.name, made);
  }

  private async output(offset: number, wait: number): Promise<{ bytes: Buffer; next: number }> {
    const result = await this.transport.call<GuestResult>('GET', this.route('/logs'), {
      query: { offset, wait_ms: milliseconds(wait) },
    });
    if (result.kind === 'error') {
      throw failure(result.category, result.message);
    }
    if (result.kind !== 'logs') {
      throw new Internal(`logs answered ${result.kind}`);
    }
    return { bytes: Buffer.from(result.bytes, 'base64'), next: result.next };
  }

  // The output of the main process from `offset`, and where the next read
  // starts.
  async logs(
    options: { offset?: number; wait?: number } = {},
  ): Promise<{ text: string; next: number }> {
    const { bytes, next } = await this.output(options.offset ?? 0, options.wait ?? 0);
    return { text: bytes.toString(), next };
  }

  // The output of the main process as it comes, until it stops.
  async *follow(options: { offset?: number } = {}): AsyncGenerator<string> {
    // A character may be split over two pages.
    const decoder = new TextDecoder();
    let next = options.offset ?? 0;
    while (true) {
      const page = await this.output(next, LOG_WAIT);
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
  // `keepRunning` is false. `pageCache` holds for this one alone.
  checkpoint(options: CaptureOptions = {}): Promise<Checkpoint> {
    return this.capture(options, ['creating', 'sealing', 'captured']);
  }

  // Waits until the checkpoint has left the states in `pending`.
  private async capture(
    options: CaptureOptions,
    pending: CheckpointRecord['state']['kind'][],
  ): Promise<Checkpoint> {
    const created = await this.transport.call<CheckpointRecord>('POST', '/checkpoints', {
      body: {
        request_id: randomUUID(),
        instance: this.name,
        name: options.name,
        keep_running: options.keepRunning ?? true,
        page_cache: options.pageCache,
      },
    });
    const checkpoint = new Checkpoint(this.transport, created.id);
    await until(CHECKPOINT_TIMEOUT, `checkpoint ${created.id}`, async () => {
      const { state } = await checkpoint.inspect();
      if (state.kind === 'failed') {
        throw new Internal(state.error);
      }
      return pending.includes(state.kind) ? undefined : true;
    });
    return checkpoint;
  }

  // Saves the sandbox's files as the next version of the image `name`, and
  // returns that version, such as `tools@3`. The sandbox runs on.
  async commit(name: string, options: CommitOptions = {}): Promise<string> {
    const body = { request_id: randomUUID(), name, base_process: options.baseProcess ?? false };
    const ask = () => this.transport.call<ImageOperation>('POST', this.route('/commit'), { body });
    let operation = await ask();
    return until(COMMIT_TIMEOUT, `the commit of ${this.name}`, async () => {
      const { state } = operation;
      if (state.kind === 'ready') {
        return tagged(state.image);
      }
      if (state.kind === 'failed') {
        throw failure(state.category, state.reason);
      }
      try {
        operation = await this.transport.call('GET', `/image-requests/${body.request_id}`);
      } catch (error) {
        // Another controller leads, which doesn't know the request.
        if (!(error instanceof NotFound)) {
          throw error;
        }
        operation = await ask();
      }
      return undefined;
    });
  }

  // New sandboxes with what this one has now, which goes on running. All of
  // them run once this returns, or none is left, unless they start `gradually`.
  async fork(names: string[], options: ForkOptions = {}): Promise<Sandbox[]> {
    if (!options.gradually) {
      const body = { request_id: randomUUID(), names };
      return waitFork(
        this.transport,
        await this.transport.call('POST', this.route('/fork'), { body }),
      );
    }
    // The forks start beside the sandbox, which they can before the files are sealed.
    const checkpoint = await this.capture({}, ['creating', 'captured']);
    try {
      return await checkpoint.fork(names, options);
    } finally {
      await checkpoint.remove();
    }
  }

  private async operation(
    action: 'stop' | 'remove',
    body: Partial<RemoveRequest> = {},
  ): Promise<void> {
    const operation = await this.transport.call<Operation>('POST', this.route(`/${action}`), {
      body: { ...body, request_id: randomUUID() },
    });
    await waitOperation(this.transport, operation.id, STOP_TIMEOUT);
  }

  // What the sandbox is now, or undefined once it is gone.
  private async observed(): Promise<string | undefined> {
    try {
      return (await this.inspect()).observed.kind;
    } catch (error) {
      if (error instanceof NotFound) {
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
      const ended = ['stopped', 'failed', 'interrupted', 'removed', undefined];
      if (!ended.includes(await this.observed())) {
        throw error;
      }
    }
  }

  // Stops the sandbox and removes it with its disk; one that is gone already
  // is no error.
  async remove(): Promise<void> {
    try {
      await this.operation('remove', { force: true });
    } catch (error) {
      if ((await this.observed()) !== undefined) {
        throw error;
      }
    }
  }
}
