import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { Busy, CapsidError } from '../src/errors.ts';
import {
  Bucket,
  ENTRIES,
  Ledger,
  SNAPSHOT_OBJECTS,
  decodeFrames,
  encodeFrames,
} from '../src/guest/index.ts';
import { Transport } from '../src/transport.ts';

type Handler = (
  request: { method: string; url: URL; headers: http.IncomingHttpHeaders; body: Buffer },
  response: http.ServerResponse,
) => void;

// Serves `handler` as the guest API on a Unix socket for the length of `run`.
async function withGuest(handler: Handler, run: (transport: Transport) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), 'capsid-guest-'));
  const socket = join(directory, 'guest.sock');
  const server = http.createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) {
      chunks.push(chunk as Buffer);
    }
    handler(
      {
        method: request.method ?? 'GET',
        url: new URL(request.url ?? '/', 'http://capsid'),
        headers: request.headers,
        body: Buffer.concat(chunks),
      },
      response,
    );
  });
  await new Promise<void>((resolve) => server.listen(socket, resolve));
  try {
    await run(new Transport({ socket, prefix: '/v1' }));
  } finally {
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
}

function json(response: http.ServerResponse, status: number, value: unknown) {
  response.writeHead(status, { 'content-type': 'application/json' });
  response.end(JSON.stringify(value));
}

const WRITER = { kind: 'attempt', instance: 'i', attempt: 'a' } as const;

test('a ledger keeps its claim, retries a busy write under its request ID, and reads frames', async () => {
  const entries: Buffer[] = [];
  const requests: string[] = [];
  let epoch = 1;
  let busy = 1;
  await withGuest(
    ({ method, url, headers, body }, response) => {
      const route = `${method} ${url.pathname}`;
      if (route === 'POST /v1/ledgers/tasks/claim') {
        epoch += 1;
        return json(response, 200, { epoch, index: entries.length + 1 });
      }
      if (route === 'POST /v1/ledgers/tasks/entries') {
        requests.push(String(headers['x-capsid-request-id']));
        if (busy > 0) {
          busy -= 1;
          return json(response, 503, { failure: 'busy', reason: 'the ledger is moving' });
        }
        assert.equal(headers['content-type'], ENTRIES);
        assert.equal(url.searchParams.get('epoch'), String(epoch));
        const start = entries.length + 1;
        entries.push(...decodeFrames(body));
        return json(response, 200, { start, end: entries.length, tail: entries.length + 1, epoch });
      }
      if (route === 'GET /v1/ledgers/tasks/entries') {
        const from = Number(url.searchParams.get('from'));
        const page = entries.slice(from - 1);
        const head = {
          next: entries.length + 1,
          tail: entries.length + 1,
          entries: page.map((data, offset) => ({
            index: from + offset,
            generation: 1,
            epoch,
            kind: 'data',
            writer: WRITER,
            request: 'r',
            committed_ms: 0,
            size_bytes: data.byteLength,
          })),
        };
        response.writeHead(200, { 'content-type': ENTRIES });
        return response.end(encodeFrames([Buffer.from(JSON.stringify(head)), ...page]));
      }
      if (route === 'GET /v1/ledgers/tasks/snapshots/latest') {
        response.writeHead(200, {
          'content-type': SNAPSHOT_OBJECTS,
          'x-capsid-snapshot-index': '2',
          'x-capsid-snapshot-digest': 'sha256:00',
        });
        return response.end('[]');
      }
      if (route === 'POST /v1/ledgers/tasks/release') {
        return json(response, 409, { failure: 'conflict', reason: 'stale epoch', epoch: 9 });
      }
      json(response, 404, { failure: 'not_found', reason: route });
    },
    async (transport) => {
      const tasks = new Ledger('tasks', transport);
      assert.equal(await tasks.claim(), 2);
      const appended = await tasks.append(['first', Buffer.from('second')]);
      assert.deepEqual(appended, { start: 1, end: 2, tail: 3, epoch: 2 });
      assert.equal(requests.length, 2);
      assert.equal(requests[0], requests[1]);
      const page = await tasks.read({ from: 2 });
      assert.equal(page.snapshot, null);
      assert.deepEqual(
        page.entries.map((entry) => [entry.index, entry.data.toString()]),
        [[2, 'second']],
      );
      const snapshot = await tasks.snapshot();
      assert.equal(snapshot.index, 2);
      assert.equal(snapshot.objects, true);
      await assert.rejects(tasks.release(), (error: Error) => {
        assert.ok(error instanceof CapsidError && !(error instanceof Busy));
        assert.equal(error.details.epoch, 9);
        return true;
      });
    },
  );
});

test('a bucket puts with its conditions and lists a page at a time', async () => {
  const objects = new Map<string, Buffer>();
  await withGuest(
    ({ method, url, headers, body }, response) => {
      const key = url.searchParams.get('key') ?? '';
      const record = (name: string) => ({
        key: name,
        digest: `sha256:${name.length}`,
        bytes: objects.get(name)?.byteLength ?? 0,
        content_type: 'text/plain',
        written_at: 1,
        metadata: { owner: String(headers['x-capsid-meta-owner'] ?? '') },
      });
      const route = `${method} ${url.pathname}`;
      if (route === 'PUT /v1/buckets/reports/objects') {
        if (headers['if-none-match'] === '*' && objects.has(key)) {
          return json(response, 412, { failure: 'precondition_failed', reason: 'exists' });
        }
        objects.set(key, body);
        return json(response, 200, record(key));
      }
      if (route === 'GET /v1/buckets/reports/objects') {
        response.writeHead(200);
        return response.end(objects.get(key));
      }
      if (route === 'GET /v1/buckets/reports/list') {
        const after = url.searchParams.get('after');
        const keys = [...objects.keys()]
          .toSorted()
          .filter((name) => after === null || name > after);
        const page = keys.slice(0, 1);
        return json(response, 200, {
          objects: page.map(record),
          prefixes: [],
          next: keys.length > 1 ? page[0] : null,
        });
      }
      json(response, 404, { failure: 'not_found', reason: route });
    },
    async (transport) => {
      const reports = new Bucket('reports', transport);
      const put = await reports.put('a', 'one', { metadata: { owner: 'x' } });
      assert.equal(put.etag, '"1"');
      assert.deepEqual(put.metadata, { owner: 'x' });
      await reports.put('bb', 'two');
      await assert.rejects(reports.put('a', 'again', { ifAbsent: true }), /exists/);
      assert.equal((await reports.get('bb')).toString(), 'two');
      const keys: string[] = [];
      for await (const object of reports.list()) {
        keys.push(object.key);
      }
      assert.deepEqual(keys, ['a', 'bb']);
    },
  );
});
