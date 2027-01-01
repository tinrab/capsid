// The keys of one shard of the store in `kv.ts`, which each of its replicas has in
// memory. Every entry of the shard is a change, and all replicas apply the same
// entries in the same order, so they have the same keys.

import type { Entry, ListedLedgerShard, Snapshot, State } from '@capsidjs/sdk/guest';

// How long a shard remembers the `idempotency-key` of a write.
const REQUEST_TTL_MS = 10 * 60_000;

// The keys of a shard, from `from` to before `to`. Its note has them as JSON, and
// shard 0, which has no note, starts with every key.
export interface Range {
  from: string;
  to: string | null;
}

// What an entry says.
export interface Change {
  op: 'put' | 'add' | 'delete';
  key: string;
  value: string;
  request?: string;
}

// Entries of two shards can have the same index, so a version has both.
interface Item {
  value: string;
  version: string;
}

// What a request changed, the version it made, and when.
interface Done {
  key: string;
  version: string;
  at: number;
}

export function rangeOf({ note }: ListedLedgerShard): Range {
  return note ? (JSON.parse(note) as Range) : { from: '', to: null };
}

export function inside({ from, to }: Range, key: string): boolean {
  return key >= from && (to === null || key < to);
}

export class Keys implements State {
  readonly shard: number;

  readonly range: Range;

  index = 0;

  bytes = 0;

  items = new Map<string, Item>();

  // The newest requests, oldest first.
  requests = new Map<string, Done>();

  constructor(listed: ListedLedgerShard, parent?: Keys) {
    this.shard = listed.shard;
    this.range = rangeOf(listed);
    if (parent !== undefined) {
      this.fill([...parent.items], [...parent.requests]);
    }
  }

  private fill(items: [string, Item][], requests: [string, Done][]) {
    this.items = new Map(items.filter(([key]) => inside(this.range, key)));
    this.requests = new Map(requests.filter(([, { key }]) => inside(this.range, key)));
    this.bytes = 0;
    for (const [key, { value }] of this.items) {
      this.bytes += key.length + value.length;
    }
  }

  applied(): number {
    return this.index;
  }

  apply(entries: Entry[], index: number): void {
    for (const entry of entries) {
      this.change(JSON.parse(entry.data.toString()) as Change, entry);
    }
    // By the ledger's clock, so that every copy forgets the same.
    const oldest = (entries.at(-1)?.committed_at ?? 0) - REQUEST_TTL_MS;
    for (const [request, { at }] of this.requests) {
      if (at >= oldest) {
        break;
      }
      this.requests.delete(request);
    }
    this.index = index;
  }

  version(index: number): string {
    return `${this.shard}.${index}`;
  }

  private change({ op, key, value, request }: Change, { index, committed_at: at }: Entry): void {
    const version = this.version(index);
    const before = this.items.get(key);
    if (before !== undefined) {
      this.bytes -= key.length + before.value.length;
    }
    if (op === 'delete') {
      this.items.delete(key);
    } else {
      const item = { value: (op === 'add' ? (before?.value ?? '') : '') + value, version };
      this.items.set(key, item);
      this.bytes += key.length + item.value.length;
    }
    if (request !== undefined) {
      this.requests.set(request, { key, version, at });
    }
  }

  snapshot(): Uint8Array {
    const items = [...this.items].map(([key, item]) => ({ key, ...item }));
    return Buffer.from(JSON.stringify({ items, requests: [...this.requests] }));
  }

  restore(snapshot: Snapshot): void {
    const { items, requests } = JSON.parse(snapshot.data.toString()) as {
      items: ({ key: string } & Item)[];
      requests: [string, Done][];
    };
    this.fill(
      items.map(({ key, ...item }) => [key, item]),
      requests,
    );
    this.index = snapshot.index;
  }

  // The key at which a half of the shard's bytes comes before.
  middle(): string | undefined {
    const keys = [...this.items.keys()].toSorted();
    let before = 0;
    for (const [position, key] of keys.entries()) {
      if (position > 0 && before >= this.bytes / 2) {
        return key;
      }
      before += key.length + (this.items.get(key)?.value.length ?? 0);
    }
    return keys.length > 1 ? keys[keys.length - 1] : undefined;
  }
}
