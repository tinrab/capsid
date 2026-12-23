import { randomUUID } from 'node:crypto';

import { Internal, InvalidInput, TimedOut } from './errors.ts';
import type {
  Answer,
  Call as CallRecord,
  Function as FunctionRecord,
  KeptPart,
  Part,
  Payload,
  PayloadOutcome,
  Submitted,
} from './generated/api.ts';
import { MAX_PAYLOAD_BYTES, MAX_PAYLOAD_PARTS } from './generated/constants.ts';
import { retried } from './retry.ts';
import { segment } from './route.ts';
import { deadline, milliseconds } from './time.ts';
import type { Transport } from './transport.ts';

// How long one ask for answers waits, at most 30 seconds.
const ANSWER_WAIT = 20;

// Statuses that a request may meet while a controller changes; it is sent
// again, since calls carry their own IDs.
const PASSING = new Set([421, 502, 503, 504]);

const RETRY_TIMEOUT = 120;

// Why a call has no result: the function raised, ran past its timeout, or
// failed otherwise, or the call was cancelled or its result has expired.
export type CallEnd = 'raised' | 'timed_out' | 'failed' | 'cancelled' | 'expired';

// A call that ended without returning. The `details` of one that `raised` are
// the function's own description of it, such as its `type`, `message`, and
// `traceback`.
export class CallError extends Internal {
  readonly call: string;

  readonly kind: CallEnd;

  constructor(call: string, kind: CallEnd, reason: string, details?: Record<string, unknown>) {
    super(reason, { details });
    this.call = call;
    this.kind = kind;
  }
}

interface CallOptions {
  kwargs?: Record<string, unknown>;
  method?: string;
}

interface SpawnOptions extends CallOptions {
  keep?: number;
}

// Posts what may be sent twice.
function post<T>(transport: Transport, route: string, body: unknown): Promise<T> {
  return retried(() => transport.call<T>('POST', route, { body }), PASSING, RETRY_TIMEOUT);
}

// A deployed function, by name or ID, called with JSON arguments.
export class RemoteFunction {
  private readonly transport: Transport;

  readonly name: string;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
  }

  private route(suffix = ''): string {
    return `/functions/${segment(this.name)}${suffix}`;
  }

  inspect(): Promise<FunctionRecord> {
    return this.transport.call('GET', this.route());
  }

  private async payload(value: unknown): Promise<Payload> {
    const data = Buffer.from(JSON.stringify(value));
    if (data.byteLength <= MAX_PAYLOAD_BYTES) {
      return { format: 'json', data: data.toString('base64') };
    }
    if (data.byteLength > MAX_PAYLOAD_PARTS * MAX_PAYLOAD_BYTES) {
      throw new InvalidInput(`a call takes at most ${MAX_PAYLOAD_PARTS} MiB`);
    }
    const parts: string[] = [];
    for (let start = 0; start < data.byteLength; start += MAX_PAYLOAD_BYTES) {
      const piece = data.subarray(start, start + MAX_PAYLOAD_BYTES).toString('base64');
      const kept = await post<KeptPart>(this.transport, this.route('/parts'), { data: piece });
      parts.push(kept.digest);
    }
    return { format: 'json', parts };
  }

  // Calls that someone waits for go before a `batch`.
  private async submit(args: unknown[], options: SpawnOptions, batch: boolean): Promise<Call> {
    const id = randomUUID();
    const input = await this.payload({
      args,
      kwargs: options.kwargs ?? {},
      method: options.method ?? null,
    });
    const submitted = await post<Submitted>(this.transport, this.route('/calls'), {
      calls: [{ id, input }],
      batch,
      keep_ms: milliseconds(options.keep),
    });
    return new Call(this.transport, id, submitted.function);
  }

  // Starts a call and returns it without waiting; its result is kept for
  // `keep` seconds after it ends.
  spawn(args: unknown[], options: SpawnOptions = {}): Promise<Call> {
    return this.submit(args, options, true);
  }

  // Calls the function and returns what it returned.
  async call(args: unknown[], options: CallOptions = {}): Promise<unknown> {
    const call = await this.submit(args, options, false);
    return call.result();
  }
}

// One call of a function.
export class Call {
  private readonly transport: Transport;

  readonly id: string;

  private functionId: string | undefined;

  constructor(transport: Transport, id: string, functionId?: string) {
    this.transport = transport;
    this.id = id;
    this.functionId = functionId;
  }

  inspect(): Promise<CallRecord> {
    return this.transport.call('GET', `/calls/${segment(this.id)}`);
  }

  // A route of the call's function, which a call found by ID asks for first.
  private async route(suffix: string): Promise<string> {
    this.functionId ??= (await this.inspect()).function;
    return `/functions/${segment(this.functionId)}${suffix}`;
  }

  // Whether the call has ended.
  async done(): Promise<boolean> {
    const { state } = await this.inspect();
    return state.kind === 'finished' || state.kind === 'expired';
  }

  // Waits up to `timeout` seconds, or without limit, for the call's result.
  async result(options: { timeout?: number } = {}): Promise<unknown> {
    const { timeout } = options;
    const end = timeout === undefined ? Number.POSITIVE_INFINITY : deadline(timeout);
    const route = await this.route('/answers');
    while (true) {
      const left = Math.max(0, end - Date.now());
      const answers = await post<Answer[]>(this.transport, route, {
        calls: [this.id],
        wait_ms: Math.min(milliseconds(ANSWER_WAIT), left),
      });
      const answer = answers.find((found) => found.call === this.id);
      if (answer !== undefined) {
        return this.ended(answer.outcome ?? undefined);
      }
      if (Date.now() >= end) {
        throw new TimedOut(`no result of ${this.id} within ${timeout} s`);
      }
    }
  }

  private async value(payload: Payload): Promise<unknown> {
    let data: Buffer;
    if (payload.parts && payload.parts.length > 0) {
      const route = await this.route('/result');
      const pieces: Buffer[] = [];
      for (let index = 0; index < payload.parts.length; index += 1) {
        const part = await post<Part>(this.transport, route, { call: this.id, index });
        pieces.push(Buffer.from(part.data, 'base64'));
      }
      data = Buffer.concat(pieces);
    } else {
      data = Buffer.from(payload.data ?? '', 'base64');
    }
    if (payload.format !== 'json') {
      throw new Internal(`the call returned a ${payload.format} value, which only Python reads`);
    }
    return JSON.parse(data.toString());
  }

  private async ended(outcome: PayloadOutcome | undefined): Promise<unknown> {
    if (outcome === undefined) {
      throw new CallError(this.id, 'expired', `the result of ${this.id} expired`);
    }
    switch (outcome.kind) {
      case 'returned':
        return this.value(outcome.value);
      case 'raised': {
        const described = (await this.value(outcome.error)) as Record<string, unknown>;
        throw new CallError(
          this.id,
          'raised',
          `${String(described.type ?? 'Error')}: ${String(described.message ?? '')}`,
          described,
        );
      }
      case 'timed_out':
        throw new CallError(
          this.id,
          'timed_out',
          `the call ran longer than ${outcome.timeout_ms / 1000} s`,
        );
      case 'cancelled':
        throw new CallError(this.id, 'cancelled', 'the call was cancelled');
      default:
        throw new CallError(this.id, 'failed', outcome.reason);
    }
  }

  async cancel(): Promise<void> {
    await post(this.transport, await this.route('/cancel'), { calls: [this.id] });
  }
}
