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
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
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
  const again = await reconcile(object, {
    status: (value) => {
      status = { value };
    },
    finalize: (name) => finalize.push(name),
    release: (name) => release.push(name),
  });
  const route = `/kinds/${encodeURIComponent(kind)}/objects/${found.id}`;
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
  return typeof again === 'number' ? again * 1000 : undefined;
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
  const workers = options.workers ?? 8;
  const signal = options.signal;
  const route = `/kinds/${encodeURIComponent(kind)}/work`;
  let after: number | undefined;
  let more = false;
  let resyncAt: number | undefined;
  const due = new Map<string, Due>();
  const busy = new Map<string, Promise<void>>();

  const start = (entry: Due) => {
    const id = entry.object.id;
    const running = run(transport, kind, reconcile, entry.object).then(
      (again) => {
        if (again !== undefined && !due.has(id)) {
          due.set(id, { object: entry.object, at: Date.now() + again, failures: 0 });
        }
      },
      (error: unknown) => {
        if (error instanceof NotFound) {
          return;
        }
        console.error(`capsid: reconciling ${kind}/${entry.object.name} failed: ${error}`);
        const wait = Math.min(RETRY_MS * 2 ** entry.failures, MOST_RETRY_MS);
        if (!due.has(id)) {
          due.set(id, {
            object: entry.object,
            at: Date.now() + wait,
            failures: entry.failures + 1,
          });
        }
      },
    );
    busy.set(
      id,
      running.finally(() => busy.delete(id)),
    );
  };

  const stopped = () => signal?.aborted === true;
  while (!stopped()) {
    const now = Date.now();
    const everything = resyncAt === undefined || resyncAt <= now;
    // A run that ends may have changed an object or asked to run again soon,
    // so the ask waits no more than a retry while one runs.
    const longest = busy.size > 0 ? RETRY_MS : MAX_WAIT_MS;
    const waits = [...due.entries()]
      .filter(([id]) => !busy.has(id))
      .map(([, entry]) => entry.at - now);
    const wait = more ? 0 : Math.max(0, Math.min(longest, ...waits));
    let work: Work;
    try {
      work = await transport.call<Work>('POST', route, {
        body: { after, all: everything, wait_ms: Math.round(wait) },
        timeoutMs: MAX_WAIT_MS + 30_000,
      });
    } catch (error) {
      if (!signal?.aborted) {
        console.error(`capsid: asking for the objects of kind ${kind} failed: ${error}`);
      }
      await sleep(STANDBY_WAIT_MS, signal);
      continue;
    }
    if (!work.held) {
      after = undefined;
      resyncAt = undefined;
      due.clear();
      await sleep(STANDBY_WAIT_MS, signal);
      continue;
    }
    if (everything) {
      resyncAt = Date.now() + work.resync_every_ms;
    }
    after = work.next;
    more = work.more ?? false;
    const at = Date.now();
    for (const object of work.objects) {
      due.set(object.id, { object, at, failures: due.get(object.id)?.failures ?? 0 });
    }
    for (const [id, entry] of due) {
      if (entry.at <= at && !busy.has(id) && busy.size < workers) {
        due.delete(id);
        start(entry);
      }
    }
  }
  await Promise.all(busy.values());
}
