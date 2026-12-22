import assert from 'node:assert/strict';
import { test } from 'node:test';

import { PermissionDenied, TimedOut } from '../src/errors.ts';
import { Sandbox } from '../src/sandbox.ts';
import { json, served } from './server.ts';

test('test_an_append_starts_at_the_end_of_what_a_link_leads_to', async () => {
  const operations: Record<string, unknown>[] = [];
  await served(
    ({ body }, response) => {
      const { operation } = JSON.parse(body.toString()) as { operation: Record<string, unknown> };
      operations.push(operation);
      json(
        response,
        200,
        operation.op === 'stat' ? { kind: 'stat', entry: { size: 9 } } : { kind: 'done' },
      );
    },
    (transport) => new Sandbox(transport, 'box').fs.write('/link', 'more', { append: true }),
  );
  assert.equal(operations[0].follow, true);
  assert.equal(operations[1].offset, 9);
});

test('test_an_append_that_cannot_stat_the_file_writes_nothing', async () => {
  let asked = 0;
  await served(
    (_request, response) => {
      asked += 1;
      json(response, 504, { failure: 'timed_out', reason: 'no answer' });
    },
    (transport) =>
      assert.rejects(
        new Sandbox(transport, 'box').fs.write('/log', 'more', { append: true }),
        TimedOut,
      ),
  );
  assert.equal(asked, 1);
});

test('test_followed_logs_join_a_character_split_over_two_pages', async () => {
  const bytes = Buffer.from('né');
  await served(
    ({ url }, response) => {
      if (url.pathname.endsWith('/logs')) {
        const offset = Number(url.searchParams.get('offset'));
        const page = offset === 0 ? bytes.subarray(0, 2) : bytes.subarray(offset);
        return json(response, 200, {
          kind: 'logs',
          offset,
          next_offset: offset + page.byteLength,
          truncated: false,
          bytes: page.toString('base64'),
        });
      }
      json(response, 200, { observed: { kind: 'stopped' } });
    },
    async (transport) => {
      let text = '';
      for await (const piece of new Sandbox(transport, 'box').follow()) {
        text += piece;
      }
      assert.equal(text, 'né');
    },
  );
});

test('test_logs_keep_the_category_of_a_guest_error', async () => {
  await served(
    (_request, response) =>
      json(response, 200, { kind: 'error', category: 'permission_denied', message: 'no' }),
    (transport) => assert.rejects(new Sandbox(transport, 'box').logs(), PermissionDenied),
  );
});
