import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { connect } from '../src/connect.ts';

test('test_credentials_that_name_the_route_to_the_api_reach_it_with_their_token', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'capsid-connect-'));
  const seen: http.IncomingHttpHeaders[] = [];
  const paths: string[] = [];
  const server = http.createServer((request, response) => {
    seen.push(request.headers);
    paths.push(request.url ?? '');
    response.setHeader('content-type', 'application/json');
    response.end('{"principal":"token/agent"}');
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const { port } = server.address() as AddressInfo;
    const path = join(directory, 'credentials.json');
    const credentials = {
      version: 1,
      url: `http://127.0.0.1:${port}`,
      token: 'capsid_secret',
      project: 'shop',
    };
    await writeFile(path, JSON.stringify(credentials), { mode: 0o600 });
    const { transport } = await connect({ credentials: path });
    const whoami = await transport.call<{ principal: string }>('GET', '/whoami');
    assert.equal(whoami.principal, 'token/agent');
  } finally {
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
  assert.deepEqual(paths, ['/v1/whoami']);
  assert.equal(seen[0].authorization, 'Bearer capsid_secret');
  assert.equal(seen[0]['x-capsid-project'], 'shop');
});
