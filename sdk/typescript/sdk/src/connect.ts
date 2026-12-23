import { spawn } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { createInterface } from 'node:readline';

import { Internal, InvalidInput } from './errors.ts';
import {
  API_VERSION,
  GUEST_SOCKET,
  PROJECT_HEADER,
  VERSION_HEADER,
} from './generated/constants.ts';
import { type Server, type Target, Transport } from './transport.ts';

// How a client reaches the daemon. With none of `socket`, `url`, and
// `credentials`, it reads `CAPSID_CREDENTIALS`, then uses the guest socket
// inside a sandbox, and otherwise starts `capsid api`, which serves the CLI's
// selected context.
export interface ConnectOptions {
  // The daemon's Unix socket, such as `/run/capsid/api.sock`.
  socket?: string;
  // An HTTP or HTTPS URL of a controller or of the cluster's route to the
  // API, with `token`, and `ca` when the host's roots don't hold its issuer.
  url?: string;
  token?: string;
  ca?: string;
  // A credentials file that `capsid token create --credentials` wrote.
  credentials?: string;
  // The project requests act in, by name, path, or ID.
  project?: string;
  // The `capsid` binary to start, `CAPSID` or `capsid` on the path by default,
  // and the CLI context it serves.
  binary?: string;
  context?: string;
}

// A transport to the daemon, and what closes it.
export interface Connection {
  transport: Transport;
  close(): void;
}

// Either the URL of the cluster's route to the API, or its controllers with
// the CA that signs their certificates.
interface Credentials {
  version: number;
  url?: string;
  ca_certificate?: string;
  servers?: Server[];
  token?: string;
  project?: string;
}

function headers(project: string | undefined): Record<string, string> {
  const all: Record<string, string> = { [VERSION_HEADER]: String(API_VERSION) };
  if (project !== undefined) {
    all[PROJECT_HEADER] = project;
  }
  return all;
}

function readCredentials(path: string): Credentials {
  let credentials: Credentials;
  try {
    credentials = JSON.parse(readFileSync(path, 'utf8')) as Credentials;
  } catch (error) {
    throw new InvalidInput(`can't read the credentials file ${path}: ${error}`, { cause: error });
  }
  const named = credentials.url !== undefined || (credentials.servers ?? []).length > 0;
  if (credentials.version !== 1 || !named) {
    throw new InvalidInput(`${path} isn't a credentials file of version 1`);
  }
  return credentials;
}

function connection(target: Target): Connection {
  return { transport: new Transport(target), close: () => {} };
}

export async function connect(options: ConnectOptions = {}): Promise<Connection> {
  const project = options.project;
  if (options.socket !== undefined) {
    return connection({ socket: options.socket, prefix: '/v1', headers: headers(project) });
  }
  if (options.url !== undefined) {
    return connection({
      url: options.url,
      token: options.token,
      ca: options.ca,
      prefix: '/v1',
      headers: headers(project),
    });
  }
  const path = options.credentials ?? process.env.CAPSID_CREDENTIALS;
  if (path !== undefined) {
    const credentials = readCredentials(path);
    // A file that signs a person in needs the CLI, which keeps the session.
    if (credentials.token !== undefined && credentials.url !== undefined) {
      return connection({
        url: credentials.url,
        token: credentials.token,
        prefix: '/v1',
        headers: headers(project ?? credentials.project),
      });
    }
    if (credentials.token !== undefined) {
      return connection({
        servers: credentials.servers,
        token: credentials.token,
        ca: credentials.ca_certificate,
        prefix: '/v1',
        headers: headers(project ?? credentials.project),
      });
    }
  }
  const socket = process.env.CAPSID_SOCKET ?? GUEST_SOCKET;
  if (options.context === undefined && existsSync(socket)) {
    return connection({ socket, prefix: '/v1/api', headers: headers(project) });
  }
  return serve(options, path);
}

// Starts `capsid api` and reads the socket it serves on. It ends when this
// process closes its standard input, or exits.
async function serve(
  options: ConnectOptions,
  credentials: string | undefined,
): Promise<Connection> {
  const binary = options.binary ?? process.env.CAPSID ?? 'capsid';
  const argv = ['api'];
  if (options.context !== undefined) {
    argv.unshift('--context', options.context);
  }
  if (options.project !== undefined) {
    argv.unshift('--project', options.project);
  }
  const env =
    credentials === undefined ? process.env : { ...process.env, CAPSID_CREDENTIALS: credentials };
  const child = spawn(binary, argv, { stdio: ['pipe', 'pipe', 'inherit'], env, detached: true });
  const lines = createInterface({ input: child.stdout });
  const socket = await new Promise<string>((resolve, reject) => {
    child.once('error', (error) =>
      reject(new Internal(`can't start ${binary}: ${error.message}`, { cause: error })),
    );
    child.once('exit', (code) =>
      reject(new Internal(`capsid api exited with ${code} before it served`)),
    );
    lines.once('line', resolve);
  });
  lines.close();
  child.removeAllListeners('exit');
  child.unref();
  child.stdout.destroy();
  // The pipe to its input is a socket, which would keep this process alive.
  (child.stdin as unknown as { unref(): void }).unref();
  return {
    transport: new Transport({ socket, prefix: '/v1', headers: headers(undefined) }),
    close: () => child.stdin.end(),
  };
}
