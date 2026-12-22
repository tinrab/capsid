// Reconciles the objects of a kind that names this sandbox's workload, as a
// script host does for a script: one replica holds the kind at a time, gets
// every object when it takes it over and every `resync_every_ms`, and runs
// `reconcile` once at a time for each object, again after a failure.

import { NotFound } from '../errors.ts';
import type { CustomObject, PutFinalizer, PutStatus, Work } from '../generated/api.ts';
import type { Transport } from '../transport.ts';
import { guest } from './index.ts';

// What `reconcile` asks for, written once it returns.
export interface ReconcileContext {
  status(status: unknown): void;
  finalize(name: string): void;
  release(name: string): void;
}

// The object, with `status`, `removing_since`, and `finalizers` filled in;
// returns nothing, or the seconds after which to run it again.
export type Reconcile = (
  object: CustomObject & { status: unknown; removing_since: number | null; finalizers: string[] },
  ctx: ReconcileContext,
) => Promise<number | undefined | void> | number | undefined | void;

// The first wait after a failure and the longest, in milliseconds.
const RETRY_MS = 1_000;

const MOST_RETRY_MS = 300_000;

// The longest one ask for work waits, as the gateway allows.
const MAX_WAIT_MS = 10_000;

// How long a sandbox that doesn't hold the kind waits before it asks again.
const STANDBY_WAIT_MS = 5_000;

interface Due {
  object: CustomObject;
  at: number;
  failures: number;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const finish = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, signal?.aborted ? 0 : ms);
    signal?.addEventListener('abort', finish, { once: true });
  });
}

async function run(
  transport: Transport,
  kind: string,
  reconcile: Reconcile,
  found: CustomObject,
): Promise<number | undefined> {
  const object = {
    status: null,
    removing_since: null,
    finalizers: [],
    ...found,
  } as Parameters<Reconcile>[0];
  let status: { value: unknown } | undefined;
  const finalize: string[] = [];
  const release: string[] = [];
  const route = `/kinds/${encodeURIComponent(kind)}/objects/${found.id}`;
  const again = await reconcile(object, {
    status: (value) => {
      status = { value };
    },
    finalize: (name) => finalize.push(name),
    release: (name) => release.push(name),
  });
  try {
    if (status !== undefined && JSON.stringify(status.value) !== JSON.stringify(object.status)) {
      const body: PutStatus = { status: status.value, if_revision: found.revision };
      await transport.call('POST', `${route}/status`, { body });
    }
    const held = new Set(object.finalizers);
    const changes: PutFinalizer[] = [
      ...finalize.filter((name) => !held.has(name)).map((name) => ({ name, held: true })),
      ...release.filter((name) => held.has(name)).map((name) => ({ name, held: false })),
    ];
    for (const body of changes) {
      await transport.call('POST', `${route}/finalizer`, { body });
    }
  } catch (error) {
    if (error instanceof NotFound) {
      // The object went while `reconcile` ran.
      return undefined;
    }
    throw error;
  }
  return typeof again === 'number' ? again * 1000 : undefined;
}

// The objects to reconcile, and those that run now: one run at a time for
// each object, and at most `workers` in all.
class Runs {
  private readonly due = new Map<string, Due>();

  private readonly busy = new Map<string, Promise<void>>();

  private readonly workers: number;

  private readonly reconcile: (object: CustomObject) => Promise<number | undefined>;

  constructor(workers: number, reconcile: (object: CustomObject) => Promise<number | undefined>) {
    this.workers = workers;
    this.reconcile = reconcile;
  }

  add(object: CustomObject) {
    const failures = this.due.get(object.id)?.failures ?? 0;
    this.due.set(object.id, { object, at: Date.now(), failures });
  }

  clear() {
    this.due.clear();
  }

  // Starts what is due, as far as there are workers for it.
  start() {
    const now = Date.now();
    for (const [id, entry] of this.due) {
      if (this.busy.size >= this.workers) {
        return;
      }
      if (entry.at <= now && !this.busy.has(id)) {
        this.due.delete(id);
        this.busy.set(
          id,
          this.run(entry).finally(() => this.busy.delete(id)),
        );
      }
    }
  }

  private async run({ object, failures }: Due): Promise<void> {
    let again: number | undefined;
    let failed = 0;
    try {
      again = await this.reconcile(object);
    } catch (error) {
      console.error(`capsid: reconciling ${object.kind_name}/${object.name} failed: ${error}`);
      again = Math.min(RETRY_MS * 2 ** failures, MOST_RETRY_MS);
      failed = failures + 1;
    }
    // A change that arrived meanwhile runs at once.
    if (again !== undefined && !this.due.has(object.id)) {
      this.due.set(object.id, { object, at: Date.now() + again, failures: failed });
    }
  }

  // Resolves when `start` may have something to do: a run ended, or the
  // next object that a worker is free for is due.
  async changed(signal: AbortSignal): Promise<void> {
    const waits: Promise<void>[] = [...this.busy.values()];
    if (this.busy.size < this.workers) {
      const times = [...this.due].filter(([id]) => !this.busy.has(id)).map(([, { at }]) => at);
      if (times.length > 0) {
        waits.push(sleep(Math.max(0, Math.min(...times) - Date.now()), signal));
      }
    }
    await (waits.length > 0 ? Promise.race(waits) : new Promise(() => {}));
  }

  async finish(): Promise<void> {
    await Promise.all(this.busy.values());
  }
}

export interface OperatorOptions {
  // How many objects run at once.
  workers?: number;
  transport?: Transport;
  // Ends the loop once aborted.
  signal?: AbortSignal;
}

export async function operator(
  kind: string,
  reconcile: Reconcile,
  options: OperatorOptions = {},
): Promise<void> {
  const transport = guest(options.transport);
  const signal = options.signal;
  const route = `/kinds/${encodeURIComponent(kind)}/work`;
  const runs = new Runs(options.workers ?? 8, (object) => run(transport, kind, reconcile, object));
  let after: number | undefined;
  let more = false;
  let resyncAt = 0;

  const stopped = () => signal?.aborted === true;
  while (!stopped()) {
    const everything = resyncAt <= Date.now();
    const asked = transport.call<Work>('POST', route, {
      body: { after, all: everything, wait_ms: more ? 0 : MAX_WAIT_MS },
      timeoutMs: MAX_WAIT_MS + 30_000,
      signal,
    });
    let work: Work;
    try {
      work = await whileRunning(runs, asked);
    } catch (error) {
      if (!stopped()) {
        console.error(`capsid: asking for the objects of kind ${kind} failed: ${error}`);
        await sleep(STANDBY_WAIT_MS, signal);
      }
      continue;
    }
    if (!work.held) {
      after = undefined;
      resyncAt = 0;
      runs.clear();
      await sleep(STANDBY_WAIT_MS, signal);
      continue;
    }
    if (everything) {
      resyncAt = Date.now() + work.resync_every_ms;
    }
    after = work.next;
    more = work.more ?? false;
    for (const object of work.objects) {
      runs.add(object);
    }
    runs.start();
  }
  await runs.finish();
}

// Waits for `asked`, and starts what comes due until it answers.
async function whileRunning(runs: Runs, asked: Promise<Work>): Promise<Work> {
  while (true) {
    const waited = new AbortController();
    const work = await Promise.race([asked, runs.changed(waited.signal)]).finally(() =>
      waited.abort(),
    );
    if (work !== undefined) {
      return work;
    }
    runs.start();
  }
}
