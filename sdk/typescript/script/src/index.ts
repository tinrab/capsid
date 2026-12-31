// The types of a Capsid script: its handlers, `env`, and `ctx`, as the script
// host's runtime gives them. A script imports only types from here, so its
// bundle carries nothing of this package.

import type {
  Appended,
  Claimed,
  LedgerEnd,
  LedgerShardList,
  SnapshotObject,
  SnapshotRef,
  Tail,
  Trimmed,
  Writer,
} from './generated/api.ts';

export type {
  Appended,
  Claimed,
  LedgerEnd,
  LedgerShardList,
  SnapshotObject,
  SnapshotRef,
  Tail as LedgerTail,
  Trimmed,
  Writer,
};

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

export interface ExecutionContext {
  // Lets work continue after the response is sent, with its body.
  waitUntil(promise: Promise<unknown>): void;
  passThroughOnException(): void;
}

export interface ScheduledEvent {
  cron: string;
  // Milliseconds since the Unix epoch.
  scheduledTime: number;
  noRetry(): void;
}

// An event of the project, as `capsid events` shows it.
export interface ProjectEvent {
  sequence: number;
  at: number;
  project: string;
  project_name?: string;
  kind: string;
  object: string;
  name?: string;
  change: 'created' | 'updated' | 'removed';
  state: string;
  details?: Json[];
}

// An object of a custom kind, as the reconciler gets it.
export interface CustomObject<Spec = Json, Status = Json> {
  id: string;
  project: string;
  // The kind's ID, and its name.
  kind: string;
  kind_name: string;
  name: string;
  spec: Spec;
  revision: number;
  generation: number;
  status: Status | null;
  finalizers: string[];
  removing_since: number | null;
  created_at: number;
  updated_at: number;
}

export interface ReconcileContext<Status = Json> extends ExecutionContext {
  // Sets the object's status, any JSON up to 64 KiB.
  status(value: Status): void;
  // Holds the object's removal under `name` until `release(name)`.
  finalize(name: string): void;
  release(name: string): void;
}

// Asks for the handler to run again for the object after `after_ms`.
export interface Reconciled {
  after_ms?: number;
}

export interface Handlers<Env = Record<string, unknown>> {
  fetch?(request: Request, env: Env, ctx: ExecutionContext): Response | Promise<Response>;
  scheduled?(event: ScheduledEvent, env: Env, ctx: ExecutionContext): void | Promise<void>;
  event?(event: ProjectEvent, env: Env, ctx: ExecutionContext): void | Promise<void>;
  reconcile?(
    object: CustomObject,
    env: Env,
    ctx: ReconcileContext,
  ): void | Reconciled | Promise<void | Reconciled>;
}

// What a module exports as its default: `export default { ... } satisfies Script<Env>`.
export type Script<Env = Record<string, unknown>> = Handlers<Env>;

export interface ObjectDescription {
  key: string;
  // The hex SHA-256 of the object's bytes, as `etag` is.
  version: string;
  size: number;
  etag: string;
  httpEtag: string;
  uploaded: Date;
  httpMetadata: { contentType: string };
  customMetadata: Record<string, string>;
  checksums: { sha256: string };
  // The part of the object that `get` returned for a `range`.
  range?: { offset: number; length: number };
  // Sets the object's `content-type`.
  writeHttpMetadata(headers: Headers): void;
}

export interface ObjectBody extends ObjectDescription {
  body: ReadableStream<Uint8Array>;
  bodyUsed: boolean;
  text(): Promise<string>;
  json<T = Json>(): Promise<T>;
  arrayBuffer(): Promise<ArrayBuffer>;
  bytes(): Promise<Uint8Array>;
}

export interface Conditions {
  etagMatches?: string;
  etagDoesNotMatch?: string;
}

export type Range = { offset: number; length?: number } | { suffix: number };

export type BucketValue =
  | string
  | ArrayBuffer
  | ArrayBufferView
  | ReadableStream<Uint8Array>
  | Request
  | Response;

export interface BucketListing {
  objects: ObjectDescription[];
  delimitedPrefixes: string[];
  truncated: boolean;
  cursor?: string;
}

// A bucket that `[buckets]` binds.
export interface Bucket {
  head(key: string): Promise<ObjectDescription | null>;
  get(
    key: string,
    options?: { range?: Range | Headers; onlyIf?: Conditions | Headers },
  ): Promise<ObjectBody | ObjectDescription | null>;
  put(
    key: string,
    value: BucketValue,
    options?: {
      httpMetadata?: { contentType?: string } | Headers;
      customMetadata?: Record<string, string>;
      onlyIf?: Conditions | Headers;
    },
  ): Promise<ObjectDescription | null>;
  delete(keys: string | string[]): Promise<void>;
  list(options?: {
    prefix?: string;
    delimiter?: string;
    cursor?: string;
    startAfter?: string;
    limit?: number;
  }): Promise<BucketListing>;
}

export type Data = string | ArrayBuffer | ArrayBufferView;

// A KMS key that `[kms]` binds.
export interface KmsKey {
  encrypt(data: Data, options?: { context?: Data }): Promise<string>;
  decrypt(ciphertext: string, options?: { context?: Data }): Promise<Uint8Array>;
  rewrap(ciphertext: string, options?: { context?: Data }): Promise<string>;
  dataKey(options?: { context?: Data }): Promise<{ plaintext: Uint8Array; ciphertext: string }>;
  sign(data: Data): Promise<string>;
  verify(data: Data, signature: string): Promise<boolean>;
  publicKey(): Promise<{ publicKey: string; version: number }>;
}

export interface LedgerEntry {
  index: number;
  generation: number;
  epoch: number;
  kind: 'data' | 'claim' | 'release' | 'end';
  writer: Writer;
  request_id: string;
  committed_at: number;
  size_bytes: number;
  data: Uint8Array;
}

export interface LedgerPage {
  next: number;
  tail: number;
  generation: number;
  // Set when the first entry asked for is gone: the snapshot that has what it
  // did. The page then has no entries.
  trimmed: SnapshotRef | null;
  // Set once the shard ended: nothing comes after that index.
  ended: LedgerEnd | null;
  entries: LedgerEntry[];
}

// The first shard of a ledger that `[ledgers]` binds, the only one of most
// ledgers. The binding keeps no epoch, since every invocation shares it: a
// write under a claim names the epoch the claim answered.
export interface Ledger {
  // Another shard of the ledger.
  shard(number: number): Ledger;
  // The shards that changed after a version, or all of them.
  shards(options?: { after?: number; waitMs?: number }): Promise<LedgerShardList>;
  append(
    entry: Data,
    options?: { epoch?: number; expectNext?: number; requestId?: string },
  ): Promise<Appended>;
  read(options?: { from?: number; limit?: number; waitMs?: number }): Promise<LedgerPage>;
  follow(options?: { from?: number }): AsyncIterable<LedgerEntry | { trimmed: SnapshotRef }>;
  tail(): Promise<Tail>;
  claim(options?: { expectNext?: number; requestId?: string; data?: string }): Promise<Claimed>;
  release(options: { epoch: number; requestId?: string }): Promise<Claimed>;
  trim(through: number, options?: { epoch?: number }): Promise<Trimmed>;
  putSnapshot(
    index: number,
    data: Data,
    options?: { epoch?: number; requestId?: string },
  ): Promise<SnapshotRef>;
  putSnapshotObjects(
    index: number,
    objects: SnapshotObject[],
    options?: { epoch?: number; requestId?: string },
  ): Promise<SnapshotRef>;
  snapshot(
    index?: number | 'latest',
  ): Promise<{ index: number; digest: string; objects: boolean; data: Uint8Array }>;
  snapshots(): Promise<SnapshotRef[]>;
}

// A certificate authority that `[ca]` binds.
export interface CertificateAuthority {
  issue(options: { names?: string[]; csr?: string; lifetimeMs?: number }): Promise<{
    certificate: string;
    key: string | null;
    bundle: string;
    expiresAt: number;
  }>;
  bundle(): Promise<string>;
}

export interface FunctionCalls {
  call<T = Json>(...args: Json[]): Promise<T>;
  stream<T = Json>(...args: Json[]): ReadableStream<T>;
  spawn(...args: Json[]): Promise<string>;
}

// A function that `[functions]` binds, called with JSON.
export interface RemoteFunction extends FunctionCalls {
  method(name: string): FunctionCalls;
  result<T = Json>(handle: string, options?: { waitMs?: number }): Promise<T | undefined>;
  done(handle: string): Promise<boolean>;
}

// A handle on one durable object: `fetch` reaches its `fetch` handler, and
// any other name calls its method with JSON.
export type DurableHandle = {
  fetch(input: Request | string | URL, init?: RequestInit): Promise<Response>;
} & Record<string, (...args: Json[]) => Promise<Json>>;

// A durable class that `[durables]` binds.
export interface DurableNamespace {
  get(key: string): DurableHandle;
}

// The project API, as the script.
export interface ProjectApi {
  fetch(path: string, init?: RequestInit): Promise<Response>;
}

// A manifest of a sandbox, as JSON; see the manifest reference.
export type Manifest = Record<string, Json>;

// The script's sandboxes, which `[sandboxes]` budgets.
export interface Sandboxes {
  create(name: string, manifest: Manifest, options?: { owner?: string }): Promise<Json>;
  get(name: string, options?: { waitMs?: number }): Promise<Record<string, Json>>;
  list(): Promise<Record<string, Json>[]>;
  logs(
    name: string,
    options?: { offset?: number; waitMs?: number },
  ): Promise<{ text: string; next: number }>;
  exec(name: string, argv: string[], options?: { waitMs?: number }): Promise<Record<string, Json>>;
  command(
    name: string,
    request: string,
    attempt: string,
    options?: { waitMs?: number },
  ): Promise<Record<string, Json>>;
  remove(name: string): Promise<void>;
}

// What every script's `env` has besides its own bindings.
export interface CapsidEnv {
  CAPSID: ProjectApi;
  // Set when the script has a `[sandboxes]` budget.
  SANDBOXES?: Sandboxes;
}

export interface AlarmInfo {
  scheduledTime: number;
  retryCount: number;
  isRetry: boolean;
}

// An object's storage, which a turn reads and writes without waiting; its
// writes commit when the turn ends.
export interface Storage {
  sql<Row = Record<string, Json>>(query: string, ...params: Json[]): Row[];
  get<T = Json>(key: string): T | undefined;
  put(key: string, value: Json): void;
  delete(key: string): boolean;
  list<T = Json>(options?: { prefix?: string; limit?: number }): Map<string, T>;
}

export interface DurableSocket {
  readonly id: string;
  readonly tags: string[];
  readonly attachment: Json | undefined;
  setAttachment(value: Json): void;
  send(data: Data): void;
  close(code?: number, reason?: string): void;
}

export interface Step {
  <T = Json>(name: string, fn: () => T | Promise<T>): Promise<T>;
  delete(name: string): boolean;
}

// The `ctx` a durable object's class gets in its constructor.
export interface DurableContext {
  readonly key: string;
  storage: Storage;
  alarm: {
    set(time: Date | number): void;
    get(): number | null;
    delete(): void;
  };
  sockets: {
    accept(
      request: Request,
      options?: { tags?: string[]; attachment?: Json },
    ): { socket: DurableSocket; response: Response };
    list(tag?: string): DurableSocket[];
  };
  exclusive<T>(callback: () => Promise<T>): Promise<T>;
  waitUntil(promise: Promise<unknown>): void;
  step: Step;
}

// The handlers a durable object's class may have, besides its own methods.
export interface DurableObject {
  fetch?(request: Request): Response | Promise<Response>;
  alarm?(info: AlarmInfo): void | Promise<void>;
  socketMessage?(socket: DurableSocket, data: string | ArrayBuffer): void | Promise<void>;
  socketClose?(
    socket: DurableSocket,
    code: number,
    reason: string,
    wasClean: boolean,
  ): void | Promise<void>;
  socketError?(socket: DurableSocket, error: Error): void | Promise<void>;
}
