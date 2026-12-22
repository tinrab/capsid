import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Busy, Conflict, InvalidInput, NotFound } from '../src/errors.ts';
import { decodeFrames, encodeFrames } from '../src/frame.ts';
import { LEDGER_ENTRIES_TYPE, SNAPSHOT_OBJECTS_TYPE } from '../src/generated/constants.ts';
import { Guest } from '../src/guest/index.ts';
import { json, served } from './server.ts';

const WRITER = { kind: 'attempt', instance: 'i', attempt: 'a' } as const;

test('test_a_ledger_keeps_its_claim_retries_a_busy_write_and_reads_frames', async () => {
  const entries: Buffer[] = [];
  const requests: string[] = [];
  let epoch = 1;
  let busy = 1;
  await served(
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
        assert.equal(headers['content-type'], LEDGER_ENTRIES_TYPE);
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
            request_id: 'r',
            committed_at: 0,
            size_bytes: data.byteLength,
          })),
        };
        response.writeHead(200, { 'content-type': LEDGER_ENTRIES_TYPE });
        return response.end(encodeFrames([Buffer.from(JSON.stringify(head)), ...page]));
      }
      if (route === 'GET /v1/ledgers/tasks/snapshots/latest') {
        response.writeHead(200, {
          'content-type': SNAPSHOT_OBJECTS_TYPE,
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
      const tasks = new Guest(transport).ledger('tasks');
      await assert.rejects(tasks.release(), InvalidInput);
      assert.deepEqual(await tasks.claim(), { epoch: 2, index: 1 });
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
        assert.ok(error instanceof Conflict && !(error instanceof Busy));
        assert.equal(error.details.epoch, 9);
        return true;
      });
    },
  );
});

test('test_a_bucket_puts_with_its_conditions_and_lists_a_page_at_a_time', async () => {
  const objects = new Map<string, Buffer>();
  await served(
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
      if (route === 'DELETE /v1/buckets/reports/objects') {
        const removed = record(key);
        return objects.delete(key)
          ? json(response, 200, removed)
          : json(response, 404, { failure: 'not_found', reason: `object ${key} not found`, key });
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
      const reports = new Guest(transport).bucket('reports');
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
      assert.equal((await reports.remove('a'))?.key, 'a');
      assert.equal(await reports.remove('a'), null);
      await assert.rejects(new Guest(transport).bucket('gone').remove('a'), NotFound);
    },
  );
});
