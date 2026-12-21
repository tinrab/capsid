// A key-value store whose replicas keep their data only in memory, following
// the `kv` ledger, or `KV_LEDGER`. A replica that starts, on any worker, reads the latest
// snapshot and the entries after it, so the store keeps no volume.
//
// The replica that holds the ledger's claim takes writes; another forwards a
// write to it through the private network's holder name, `holder.kv`. A
// write answers with its entry's index, and a read that passes it back waits
// until the replica has applied it, so a client reads its own writes from
// any replica. A read with `fresh` waits until the replica has applied every
// entry the ledger held when it asked, so it sees every write acknowledged
// before it began.
//
//   PUT /KEY             stores the body; answers the index
//   GET /KEY?index=N     the value, once the replica applied entry N
//   GET /KEY?fresh       the value, once the replica caught up with the ledger
//   GET /?index=N        every key and value
//   GET /role            holder or follower
//   POST /crash          ends the process at once

import http from "node:http";

import { Ledger, NotHolder, Replica } from "@capsidjs/sdk/guest";
import type { Entry, Snapshot, State } from "@capsidjs/sdk/guest";

const PORT = 8080;
const LEDGER = process.env.KV_LEDGER ?? "kv";
const HOLDER = process.env.KV_HOLDER ?? "holder.kv";
const SNAPSHOT_EVERY = Number(process.env.KV_SNAPSHOT_EVERY ?? "1000");
// Marks a write another replica forwarded, which isn't forwarded again.
const FORWARDED = "x-kv-forwarded";

class Memory implements State {
  index = 0;

  items = new Map<string, string>();

  applied(): number {
    return this.index;
  }

  apply(entries: Entry[]): void {
    for (const entry of entries) {
      if (entry.kind === "data") {
        const write = JSON.parse(entry.data.toString()) as { key: string; value: string };
        this.items.set(write.key, write.value);
      }
    }
    this.index = entries[entries.length - 1].index;
  }

  snapshot(): Uint8Array {
    return Buffer.from(JSON.stringify(Object.fromEntries(this.items)));
  }

  restore(snapshot: Snapshot): void {
    const items = JSON.parse(snapshot.data.toString()) as Record<string, string>;
    this.items = new Map(Object.entries(items));
    this.index = snapshot.index;
  }
}

const memory = new Memory();
const replica = await new Replica(new Ledger(LEDGER), memory, {
  snapshotEvery: SNAPSHOT_EVERY,
}).start();
// A replica is ready once it holds every write acknowledged before it began.
let ready = false;
void replica.barrier(300).then(() => {
  ready = true;
});

function reply(response: http.ServerResponse, status: number, body = "", index?: number) {
  const headers: Record<string, string> = {};
  if (index !== undefined) {
    headers["x-kv-index"] = String(index);
  }
  response.writeHead(status, headers);
  response.end(body);
}

async function body(request: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString();
}

// Sends the write to the holder and passes its answer back.
function forward(key: string, value: string): Promise<{ status: number; text: string }> {
  return new Promise((resolve, reject) => {
    const sent = http.request(
      {
        host: HOLDER,
        port: PORT,
        method: "PUT",
        path: `/${encodeURIComponent(key)}`,
        headers: { [FORWARDED]: "1" },
      },
      async (response) =>
        resolve({ status: response.statusCode ?? 502, text: await body(response) }),
    );
    sent.on("error", reject);
    sent.end(value);
  });
}

async function put(request: http.IncomingMessage, response: http.ServerResponse, key: string) {
  const value = await body(request);
  try {
    const index = await replica.propose([JSON.stringify({ key, value })]);
    return reply(response, 200, String(index), index);
  } catch (error) {
    if (!(error instanceof NotHolder)) {
      throw error;
    }
  }
  if (request.headers[FORWARDED] !== undefined) {
    // The holder moved after the name led here; the client tries again.
    return reply(response, 503, "this replica no longer holds the ledger");
  }
  try {
    const answer = await forward(key, value);
    return reply(response, answer.status, answer.text, Number(answer.text) || undefined);
  } catch {
    return reply(response, 503, "no replica holds the ledger now");
  }
}

async function get(response: http.ServerResponse, key: string, index: number, fresh: boolean) {
  await (fresh ? replica.barrier() : replica.waitFor(index));
  if (key === "") {
    return reply(response, 200, JSON.stringify(Object.fromEntries(memory.items)));
  }
  const value = memory.items.get(key);
  return value === undefined ? reply(response, 404) : reply(response, 200, value);
}

http
  .createServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://kv");
    const key = decodeURIComponent(url.pathname.slice(1));
    const work = async () => {
      if (request.method === "GET" && key === "health") {
        return reply(response, ready ? 200 : 503, ready ? "ok" : "catching up");
      }
      if (request.method === "GET" && key === "role") {
        return reply(response, 200, replica.holding ? "holder" : "follower");
      }
      if (request.method === "POST" && key === "crash") {
        process.exit(1);
      }
      if (request.method === "PUT") {
        return put(request, response, key);
      }
      if (request.method === "GET") {
        const index = Number(url.searchParams.get("index") ?? "0");
        return get(response, key, index, url.searchParams.has("fresh"));
      }
      return reply(response, 405);
    };
    work().catch((error: unknown) => reply(response, 500, String(error)));
  })
  .listen(PORT);
