import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import type { IncomingHttpHeaders } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { connect } from '../src/connect.ts';
import { InvalidInput } from '../src/errors.ts';
import { json, listening } from './server.ts';

test('test_credentials_that_name_the_route_to_the_api_reach_it_with_their_token', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'capsid-connect-'));
  const path = join(directory, 'credentials.json');
  const seen: IncomingHttpHeaders[] = [];
  const paths: string[] = [];
  try {
    await assert.rejects(connect({ credentials: path }), InvalidInput);
    await listening(
      ({ url, headers }, response) => {
        seen.push(headers);
        paths.push(url.pathname);
        json(response, 200, { principal: 'token/agent' });
      },
      undefined,
      async (url) => {
        const credentials = { version: 1, url, token: 'capsid_secret', project: 'shop' };
        await writeFile(path, JSON.stringify(credentials), { mode: 0o600 });
        const { transport } = await connect({ credentials: path });
        const whoami = await transport.call<{ principal: string }>('GET', '/whoami');
        assert.equal(whoami.principal, 'token/agent');
      },
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
  assert.deepEqual(paths, ['/v1/whoami']);
  assert.equal(seen[0].authorization, 'Bearer capsid_secret');
  assert.equal(seen[0]['x-capsid-project'], 'shop');
});
