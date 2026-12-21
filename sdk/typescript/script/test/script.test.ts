import assert from 'node:assert/strict';
import { test } from 'node:test';

import type { CapsidEnv, CustomObject, ReconcileContext, Script } from '../src/index.ts';

interface Env extends CapsidEnv {
  GREETING: string;
}

const script = {
  async fetch(request, env) {
    return new Response(`${env.GREETING} ${new URL(request.url).pathname}`);
  },

  reconcile(object, _env, ctx) {
    if (object.removing_since !== null) {
      ctx.release('counter');
      return;
    }
    ctx.finalize('counter');
    ctx.status({ seen: object.generation });
    return { after_ms: 1000 };
  },
} satisfies Script<Env>;

test('test_a_typed_script_reconciles_with_its_context', async () => {
  const asked: string[] = [];
  const ctx: ReconcileContext = {
    waitUntil: () => {},
    passThroughOnException: () => {},
    status: (value) => asked.push(`status ${JSON.stringify(value)}`),
    finalize: (name) => asked.push(`finalize ${name}`),
    release: (name) => asked.push(`release ${name}`),
  };
  const object: CustomObject = {
    id: 'object',
    project: 'project',
    kind: 'kind',
    kind_name: 'counter',
    name: 'one',
    spec: { count: 1 },
    revision: 1,
    generation: 1,
    status: null,
    finalizers: [],
    removing_since: null,
    created_at: 0,
    updated_at: 0,
  };
  const env = { GREETING: 'Hello' } as Env;
  assert.deepEqual(script.reconcile(object, env, ctx), { after_ms: 1000 });
  assert.deepEqual(asked, ['finalize counter', 'status {"seen":1}']);
  const response = await script.fetch(new Request('http://script/path'), env);
  assert.equal(await response.text(), 'Hello /path');
});
