import { mkdtemp, rm } from 'node:fs/promises';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { Transport } from '../src/transport.ts';

export type Handler = (
  request: { method: string; url: URL; headers: http.IncomingHttpHeaders; body: Buffer },
  response: http.ServerResponse,
) => unknown;

// Serves `handler` on a Unix socket in a new directory for the length of
// `run`, which gets a transport to it.
export async function served(handler: Handler, run: (transport: Transport) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), 'capsid-sdk-'));
  const socket = join(directory, 'api.sock');
  const server = http.createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) {
      chunks.push(chunk as Buffer);
    }
    await handler(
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
    server.closeAllConnections();
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
}

export function json(response: http.ServerResponse, status: number, value: unknown) {
  response.writeHead(status, { 'content-type': 'application/json' });
  response.end(JSON.stringify(value));
}
