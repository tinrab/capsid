import assert from 'node:assert/strict';
import { test } from 'node:test';

import { NotFound } from '../src/errors.ts';
import { Guest } from '../src/guest/index.ts';
import { type Handler, json, served } from './server.ts';

function counter(id: string) {
  return { id, name: id, kind_name: 'counter', spec: { count: 3 }, revision: 4 };
}

// Answers the first ask for work with `objects`, and every later one once
// `wait_ms` has passed, as the gateway does without news.
function work(objects: unknown[], asked: Record<string, unknown>[]): Handler {
  return async ({ body }, response) => {
    const claim = JSON.parse(body.toString()) as { wait_ms: number };
    asked.push(claim);
    const first = asked.length === 1;
    if (!first) {
      await new Promise((resolve) => setTimeout(resolve, claim.wait_ms).unref());
    }
    json(response, 200, {
      held: true,
      objects: first ? objects : [],
      next: 7,
      more: false,
      resync_every_ms: 600_000,
    });
  };
}

test('test_an_operator_reconciles_the_objects_of_its_kind_and_writes_what_it_asked_for', async () => {
  const asked: Record<string, unknown>[] = [];
  const written: [string, unknown][] = [];
  const stop = new AbortController();
  const answer = work([counter('a')], asked);
  await served(
    async (request, response) => {
      if (request.url.pathname === '/v1/kinds/counter/work') {
        return answer(request, response);
      }
      written.push([request.url.pathname, JSON.parse(request.body.toString())]);
      json(response, 200, counter('a'));
      if (written.length === 2) {
        stop.abort();
      }
    },
    (transport) =>
      new Guest(transport).operator(
        'counter',
        (found, ctx) => {
          assert.equal(found.removing_since, null);
          ctx.finalize('counter');
          ctx.status({ count: (found.spec as { count: number }).count });
        },
        { signal: stop.signal },
      ),
  );
  assert.deepEqual(written, [
    ['/v1/kinds/counter/objects/a/status', { status: { count: 3 }, if_revision: 4 }],
    ['/v1/kinds/counter/objects/a/finalizer', { name: 'counter', held: true }],
  ]);
  assert.equal(asked[0].all, true);
  assert.equal(asked[1].after, 7);
});

test('test_an_operator_with_more_objects_than_workers_asks_once_while_they_run', async () => {
  const asked: Record<string, unknown>[] = [];
  const ran: string[] = [];
  const stop = new AbortController();
  await served(work([counter('a'), counter('b'), counter('c')], asked), (transport) =>
    new Guest(transport).operator(
      'counter',
      async (found) => {
        await new Promise((resolve) => setTimeout(resolve, 30));
        ran.push(found.id);
        if (ran.length === 3) {
          stop.abort();
        }
      },
      { workers: 1, signal: stop.signal },
    ),
  );
  assert.deepEqual(ran, ['a', 'b', 'c']);
  assert.equal(asked.length, 2);
});

test('test_an_operator_runs_again_after_its_reconcile_finds_something_missing', async (context) => {
  const failures = context.mock.method(console, 'error', () => {});
  let runs = 0;
  const stop = new AbortController();
  await served(work([counter('a')], []), (transport) =>
    new Guest(transport).operator(
      'counter',
      () => {
        runs += 1;
        if (runs === 2) {
          stop.abort();
          return;
        }
        throw new NotFound('no such child');
      },
      { signal: stop.signal },
    ),
  );
  assert.equal(runs, 2);
  assert.equal(failures.mock.callCount(), 1);
});
