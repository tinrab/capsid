import { Internal, NotFound } from '../errors.ts';
import type { ChildInspection, ChildLogs, CommandStatus, Egress } from '../generated/api.ts';
import { segment } from '../route.ts';
import { milliseconds } from '../time.ts';
import type { Request, Transport } from '../transport.ts';
import { type Retried, requestHeaders } from './request.ts';

// The longest one request waits for a job or a command.
const MAX_WAIT = 30;

// How long one read of a followed log waits for output.
const LOG_WAIT = 10;

export interface ChildDefinition {
  name: string;
  image: string;
  argv?: string[];
  kind?: 'job' | 'service';
  replicas?: number;
  env?: Record<string, string>;
  resources?: Record<string, number>;
  // What of this sandbox's own egress it has, `none` by default.
  egress?: Egress;
  // This sandbox's ledgers by binding name, with `read` or `append`.
  ledgers?: Record<string, 'read' | 'append'>;
  restart?: string;
  children?: Record<string, unknown>;
  bundles?: { bundle: string; target: string }[];
  workdir?: string;
  job?: Record<string, unknown>;
}

// A workload this sandbox started.
export class Child {
  private readonly transport: Transport;

  readonly name: string;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
  }

  private route(suffix = ''): string {
    return `/children/${segment(this.name)}${suffix}`;
  }

  private call<T>(method: string, suffix: string, request: Request = {}): Promise<T> {
    return this.transport.call(method, this.route(suffix), request);
  }

  // The child's inspection; for a job, waits up to `wait` seconds for its
  // result.
  inspect(options: { wait?: number } = {}): Promise<ChildInspection> {
    return this.call('GET', '', { query: { wait_ms: milliseconds(options.wait) } });
  }

  // The output of a replica's attempt from `offset`, and where the next read
  // starts.
  async logs(
    options: { replica?: number; attempt?: string; offset?: number; wait?: number } = {},
  ): Promise<{ text: string; next: number }> {
    const page = await this.call<ChildLogs>('GET', '/logs', {
      query: {
        replica: options.replica ?? 0,
        offset: options.offset ?? 0,
        attempt: options.attempt,
        wait_ms: milliseconds(options.wait),
      },
    });
    return { text: page.text, next: page.next };
  }

  // A running replica's output as it arrives, forever.
  async *follow(options: { replica?: number; offset?: number } = {}): AsyncGenerator<string> {
    let offset = options.offset ?? 0;
    while (true) {
      const page = await this.logs({ replica: options.replica, offset, wait: LOG_WAIT });
      if (page.text) {
        yield page.text;
      }
      offset = page.next;
    }
  }

  // Runs `argv` in a running replica and waits up to `wait` seconds for it;
  // the same `requestId` never runs it twice. The replica ends it after
  // `timeout` seconds.
  exec(
    argv: string[],
    options: { replica?: number; wait?: number; timeout?: number } & Retried = {},
  ): Promise<CommandStatus> {
    return this.call('POST', '/exec', {
      query: { wait_ms: milliseconds(options.wait ?? MAX_WAIT) },
      body: {
        argv,
        replica: options.replica ?? 0,
        timeout_ms: milliseconds(options.timeout),
      },
      headers: requestHeaders(options),
    });
  }

  // What a command that `exec` started wrote from `offset`, waiting up to
  // `wait` seconds for its exit.
  command(
    request: string,
    options: { replica?: number; attempt?: string; offset?: number; wait?: number } = {},
  ): Promise<CommandStatus> {
    return this.call('GET', `/exec/${segment(request)}`, {
      query: {
        replica: options.replica ?? 0,
        attempt: options.attempt,
        offset: options.offset ?? 0,
        wait_ms: milliseconds(options.wait ?? MAX_WAIT),
      },
    });
  }

  // Waits for a job child's final result and returns its inspection.
  async wait(): Promise<ChildInspection> {
    while (true) {
      const child = await this.inspect({ wait: MAX_WAIT });
      if (child.job?.state.kind === 'finished') {
        return child;
      }
    }
  }

  // The bytes a job child posted with `result()`.
  async result(options: { replica?: number; attempt?: string } = {}): Promise<Buffer> {
    const parts: Buffer[] = [];
    let offset = 0;
    while (true) {
      const chunk = await this.call<{ kind: string; bytes: string; size: number }>(
        'GET',
        '/result',
        { query: { replica: options.replica ?? 0, offset, attempt: options.attempt } },
      );
      if (chunk.kind !== 'result') {
        throw new NotFound('the child has posted no result');
      }
      const part = Buffer.from(chunk.bytes, 'base64');
      parts.push(part);
      offset += part.byteLength;
      if (offset >= chunk.size) {
        return Buffer.concat(parts);
      }
      if (part.byteLength === 0) {
        throw new Internal("the child's result ended early");
      }
    }
  }

  // Removes the child and its instances.
  async remove(options: Retried = {}): Promise<void> {
    await this.call('DELETE', '', { headers: requestHeaders(options) });
  }
}
