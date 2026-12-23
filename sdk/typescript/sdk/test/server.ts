import { mkdtemp, rm } from 'node:fs/promises';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { Transport } from '../src/transport.ts';

export type Handler = (
  request: { method: string; url: URL; headers: http.IncomingHttpHeaders; body: Buffer },
  response: http.ServerResponse,
) => unknown;

// Answers with `handler` for the length of `run`, on the Unix socket given or
// else on a loopback port, whose URL `run` gets.
export async function listening(
  handler: Handler,
  socket: string | undefined,
  run: (url: string) => Promise<void>,
) {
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
  const address = socket === undefined ? { host: '127.0.0.1', port: 0 } : { path: socket };
  await new Promise<void>((resolve) => server.listen(address, resolve));
  try {
    const bound = server.address();
    await run(typeof bound === 'object' ? `http://127.0.0.1:${bound?.port}` : '');
  } finally {
    server.closeAllConnections();
    server.close();
  }
}

// Serves `handler` on a Unix socket in a new directory for the length of
// `run`, which gets a transport to it.
export async function served(handler: Handler, run: (transport: Transport) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), 'capsid-sdk-'));
  const socket = join(directory, 'api.sock');
  try {
    await listening(handler, socket, () => run(new Transport({ socket, prefix: '/v1' })));
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

export function json(response: http.ServerResponse, status: number, value: unknown) {
  response.writeHead(status, { 'content-type': 'application/json' });
  response.end(JSON.stringify(value));
}
