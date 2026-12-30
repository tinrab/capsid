import { existsSync } from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import type { Duplex } from 'node:stream';

import { Busy, fromBody, TimedOut } from './errors.ts';
import { FOLLOWER_HEADER, GUEST_SOCKET, LEADER_NODE_HEADER } from './generated/constants.ts';
import { milliseconds } from './time.ts';

export type Query = Record<string, string | number | boolean | string[] | undefined>;

export interface Request {
  query?: Query;
  // Sent as JSON, with its content type.
  body?: unknown;
  // Sent as they are, in place of `body`.
  raw?: Uint8Array;
  headers?: Record<string, string>;
  // Seconds without a byte after which the request fails.
  timeout?: number;
  // Gives the request up once aborted.
  signal?: AbortSignal;
}

export interface Reply {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
}

// A controller of a cluster, as a credentials file names it.
export interface Server {
  node: string;
  address: string;
}

// Where requests go: a Unix socket, a URL, or the controllers of a cluster,
// with a bearer and the CA that signs their certificates. `prefix` comes
// before each route, such as `/v1`.
export interface Target {
  socket?: string;
  url?: string;
  servers?: Server[];
  token?: string;
  ca?: string;
  prefix: string;
  headers?: Record<string, string>;
}

// The name a controller's certificate holds.
function controllerName(node: string): string {
  return `controller-${node}.capsid.invalid`;
}

const DEFAULT_TIMEOUT = 45;

// The failure of a request that got no answer. An aborted one keeps its error.
function unanswered(method: string, route: string, request: Request, error: unknown): unknown {
  return request.signal?.aborted
    ? error
    : new Busy(`no answer to ${method} ${route}: ${String(error)}`, { cause: error });
}

async function collect(response: http.IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of response) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks);
}

function succeeded(reply: Reply): boolean {
  return reply.status >= 200 && reply.status < 300;
}

export class Transport {
  private readonly target: Target;

  // The controller that answered last, of `target.servers`.
  private current = 0;

  constructor(target: Target) {
    this.target = target;
  }

  private path(route: string, query?: Query): string {
    const search = new URLSearchParams();
    for (const [name, value] of Object.entries(query ?? {})) {
      for (const each of Array.isArray(value) ? value : [value]) {
        if (each !== undefined) {
          search.append(name, String(each));
        }
      }
    }
    const text = search.toString();
    return `${this.target.prefix}${route}${text ? `?${text}` : ''}`;
  }

  private options(method: string, path: string, headers: Record<string, string>) {
    const target = this.target;
    const all: Record<string, string> = { ...target.headers, ...headers };
    if (target.token !== undefined) {
      all.authorization = `Bearer ${target.token}`;
    }
    if (target.socket !== undefined) {
      return {
        module: http,
        options: { socketPath: target.socket, method, path, headers: { host: 'capsid', ...all } },
      };
    }
    const server = target.servers?.[this.current];
    const url = new URL(
      server === undefined ? (target.url ?? 'http://127.0.0.1') : `https://${server.address}`,
    );
    const secure = url.protocol === 'https:';
    return {
      module: secure ? https : http,
      options: {
        host: url.hostname.replace(/^\[(.*)\]$/, '$1'),
        port: url.port || (secure ? 443 : 80),
        method,
        path,
        headers: all,
        ...(target.ca === undefined ? {} : { ca: target.ca }),
        ...(server === undefined ? {} : { servername: controllerName(server.node) }),
      },
    };
  }

  // Moves to the leader a follower named, or else to the next controller.
  private move(leader: string | undefined) {
    const servers = this.target.servers ?? [];
    const found = servers.findIndex((server) => server.node === leader);
    this.current = found >= 0 ? found : (this.current + 1) % Math.max(servers.length, 1);
  }

  // Sends one request and gives its response to read from.
  private open(
    method: string,
    route: string,
    request: Request = {},
  ): Promise<http.IncomingMessage> {
    const headers: Record<string, string> = { ...request.headers };
    let payload: Uint8Array | undefined = request.raw;
    if (request.body !== undefined) {
      payload = Buffer.from(JSON.stringify(request.body));
      headers['content-type'] = 'application/json';
    } else if (payload !== undefined) {
      headers['content-type'] ??= 'application/octet-stream';
    }
    if (payload !== undefined) {
      headers['content-length'] = String(payload.byteLength);
    }
    const { module, options } = this.options(method, this.path(route, request.query), headers);
    return new Promise((resolve, reject) => {
      const sent = module.request({ ...options, signal: request.signal }, resolve);
      const timeout = request.timeout ?? DEFAULT_TIMEOUT;
      sent.setTimeout(milliseconds(timeout), () =>
        sent.destroy(new TimedOut(`no answer to ${method} ${route} in ${timeout} s`)),
      );
      sent.on('error', reject);
      sent.end(payload);
    });
  }

  private async answer(method: string, route: string, request: Request): Promise<Reply> {
    try {
      const response = await this.open(method, route, request);
      const body = await collect(response);
      return { status: response.statusCode ?? 0, headers: response.headers, body };
    } catch (error) {
      throw error instanceof TimedOut ? error : unanswered(method, route, request, error);
    }
  }

  // Sends one request and reads its whole reply, whatever its status. With
  // several controllers, a failure to connect, or a follower's refusal, sends
  // it to the next one.
  async send(method: string, route: string, request: Request = {}): Promise<Reply> {
    for (let left = (this.target.servers?.length ?? 1) - 1; ; left -= 1) {
      let reply: Reply;
      try {
        reply = await this.answer(method, route, request);
      } catch (error) {
        if (left <= 0 || request.signal?.aborted) {
          throw error;
        }
        this.move(undefined);
        continue;
      }
      if (left <= 0 || succeeded(reply) || reply.headers[FOLLOWER_HEADER] === undefined) {
        return reply;
      }
      const leader = reply.headers[LEADER_NODE_HEADER];
      this.move(typeof leader === 'string' ? leader : undefined);
    }
  }

  // Sends one request and returns its reply, or throws the error of its
  // failure.
  async read(method: string, route: string, request: Request = {}): Promise<Reply> {
    const reply = await this.send(method, route, request);
    if (!succeeded(reply)) {
      throw fromBody(reply.body, reply.status);
    }
    return reply;
  }

  // The JSON of a request's reply.
  async call<T>(method: string, route: string, request: Request = {}): Promise<T> {
    const { body } = await this.read(method, route, request);
    return (body.byteLength === 0 ? null : JSON.parse(body.toString())) as T;
  }

  // Asks to switch the connection to `protocol`, and returns it once the
  // daemon has, with what came after the switch.
  upgrade(
    route: string,
    protocol: string,
    request: Request = {},
  ): Promise<{ socket: Duplex; head: Buffer }> {
    const headers = { ...request.headers, connection: 'upgrade', upgrade: protocol };
    const { module, options } = this.options('GET', this.path(route, request.query), headers);
    return new Promise((resolve, reject) => {
      const sent = module.request(options);
      sent.on('upgrade', (_response, socket, head) => resolve({ socket, head }));
      const failed = (error: unknown) => reject(unanswered('GET', route, request, error));
      sent.on('response', (response) => {
        collect(response).then((body) => reject(fromBody(body, response.statusCode ?? 0)), failed);
      });
      sent.on('error', failed);
      sent.end();
    });
  }
}

// The guest API on the socket, or on the loopback address of a sandbox
// without it.
export function guestTarget(prefix: string): Target {
  const socket = process.env.CAPSID_SOCKET ?? GUEST_SOCKET;
  if (process.env.CAPSID_SOCKET !== undefined || existsSync(socket)) {
    return { socket, prefix };
  }
  return { url: 'http://127.0.0.1:7377', prefix };
}
