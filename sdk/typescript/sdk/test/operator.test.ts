import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { operator } from '../src/guest/index.ts';
import { Transport } from '../src/transport.ts';

test('an operator reconciles the objects of its kind and writes what it asked for', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'capsid-operator-'));
  const socket = join(directory, 'guest.sock');
  const counter = { id: 'a', name: 'one', spec: { count: 3 }, revision: 4 };
  const asked: Record<string, unknown>[] = [];
  const written: [string, unknown][] = [];
  const stop = new AbortController();
  const server = http.createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) {
      chunks.push(chunk as Buffer);
    }
    const body = JSON.parse(Buffer.concat(chunks).toString() || 'null');
    let reply: unknown = counter;
    if (request.url === '/v1/kinds/counter/work') {
      asked.push(body);
      reply = {
        held: true,
        objects: asked.length === 1 ? [counter] : [],
        next: 7,
        more: false,
        resync_every_ms: 600_000,
      };
      if (asked.length > 1) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    } else {
      written.push([request.url ?? '', body]);
      if (written.length === 2) {
        stop.abort();
      }
    }
    response.setHeader('content-type', 'application/json');
    response.end(JSON.stringify(reply));
  });
  await new Promise<void>((resolve) => server.listen(socket, resolve));
  try {
    await operator(
      'counter',
      (found, ctx) => {
        assert.equal(found.removing_since, null);
        ctx.finalize('counter');
        ctx.status({ count: (found.spec as { count: number }).count });
      },
      { transport: new Transport({ socket, prefix: '/v1' }), signal: stop.signal },
    );
  } finally {
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
  assert.deepEqual(written, [
    ['/v1/kinds/counter/objects/a/status', { status: { count: 3 }, if_revision: 4 }],
    ['/v1/kinds/counter/objects/a/finalizer', { name: 'counter', held: true }],
  ]);
  assert.equal(asked[0].all, true);
  assert.equal(asked[1].after, 7);
});
