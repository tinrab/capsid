import { randomUUID } from 'node:crypto';

import { CapsidError, Internal, InvalidInput } from './errors.ts';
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
import type { Transport } from './transport.ts';

// A value a call carries in one piece, as `capsid_model::function::MAX_PAYLOAD_BYTES`;
// a larger one goes ahead in parts.
const MAX_PAYLOAD_BYTES = 1024 * 1024;

const MAX_PARTS = 100;

// How long one ask for answers waits, at most 30 seconds.
const ANSWER_WAIT_MS = 20_000;

// Statuses that a request may meet while a controller changes; it is sent
// again, since calls carry their own IDs.
const PASSING = new Set([421, 502, 503, 504]);

const RETRY_MS = 500;

const RETRY_TIMEOUT_MS = 120_000;

// A call that ended without returning: what it raised, or why it has no
// result.
export class CallError extends Error {
  readonly call: string;

  readonly kind: string;

  // The function's own description of what it raised, such as its `type`,
  // `message`, and `traceback`.
  readonly details: Record<string, unknown>;

  constructor(call: string, kind: string, message: string, details: Record<string, unknown> = {}) {
    super(message);
    this.name = 'CallError';
    this.call = call;
    this.kind = kind;
    this.details = details;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function request<T>(transport: Transport, route: string, body: unknown): Promise<T> {
  const deadline = Date.now() + RETRY_TIMEOUT_MS;
  while (true) {
    try {
      return await transport.call<T>('POST', route, { body });
    } catch (error) {
      const passing = error instanceof CapsidError ? PASSING.has(error.status ?? 0) : true;
      if (!passing || Date.now() > deadline) {
        throw error;
      }
    }
    await sleep(RETRY_MS);
  }
}

// A deployed function, by name or ID, called with JSON arguments.
export class RemoteFunction {
  private readonly transport: Transport;

  readonly name: string;

  constructor(transport: Transport, name: string) {
    this.transport = transport;
    this.name = name;
  }

  inspect(): Promise<FunctionRecord> {
    return this.transport.call('GET', `/functions/${encodeURIComponent(this.name)}`);
  }

  private async payload(value: unknown): Promise<Payload> {
    const data = Buffer.from(JSON.stringify(value));
    if (data.byteLength <= MAX_PAYLOAD_BYTES) {
      return { format: 'json', data: data.toString('base64') };
    }
    if (data.byteLength > MAX_PARTS * MAX_PAYLOAD_BYTES) {
      throw new InvalidInput('invalid_input', `a call takes at most ${MAX_PARTS} MiB`);
    }
    const parts: string[] = [];
    for (let start = 0; start < data.byteLength; start += MAX_PAYLOAD_BYTES) {
      const piece = data.subarray(start, start + MAX_PAYLOAD_BYTES).toString('base64');
      const kept = await request<KeptPart>(
        this.transport,
        `/functions/${encodeURIComponent(this.name)}/parts`,
        { data: piece },
      );
      parts.push(kept.digest);
    }
    return { format: 'json', parts };
  }

  // Starts a call and returns it without waiting; its result is kept for
  // `keep` seconds after it ends.
  async spawn(
    args: unknown[] = [],
    options: { kwargs?: Record<string, unknown>; method?: string; keep?: number } = {},
  ): Promise<Call> {
    const id = randomUUID();
    const input = await this.payload({
      args,
      kwargs: options.kwargs ?? {},
      method: options.method ?? null,
    });
    const body: Record<string, unknown> = { calls: [{ id, input }], batch: true };
    if (options.keep !== undefined) {
      body.keep_ms = Math.round(options.keep * 1000);
    }
    const submitted = await request<Submitted>(
      this.transport,
      `/functions/${encodeURIComponent(this.name)}/calls`,
      body,
    );
    return new Call(this.transport, id, submitted.function);
  }

  // Calls the function and returns what it returned.
  async call(
    args: unknown[] = [],
    options: { kwargs?: Record<string, unknown>; method?: string } = {},
  ): Promise<unknown> {
    const call = await this.spawn(args, options);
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

  // The ID of the call's function, which a call found by ID asks for.
  async function(): Promise<string> {
    if (this.functionId === undefined) {
      const record = await this.transport.call<CallRecord>('GET', `/calls/${this.id}`);
      this.functionId = record.function;
    }
    return this.functionId;
  }

  private async route(suffix: string): Promise<string> {
    return `/functions/${await this.function()}/${suffix}`;
  }

  // Whether the call has ended.
  async done(): Promise<boolean> {
    const record = await this.transport.call<CallRecord>('GET', `/calls/${this.id}`);
    return record.state.kind === 'finished' || record.state.kind === 'expired';
  }

  // Waits up to `timeout` seconds, or without limit, for the call's result.
  async result(timeout?: number): Promise<unknown> {
    const deadline = timeout === undefined ? undefined : Date.now() + timeout * 1000;
    const route = await this.route('answers');
    while (true) {
      const left =
        deadline === undefined
          ? ANSWER_WAIT_MS
          : Math.max(0, Math.min(ANSWER_WAIT_MS, deadline - Date.now()));
      const answers = await request<Answer[]>(this.transport, route, {
        calls: [this.id],
        wait_ms: left,
      });
      const answer = answers.find((found) => found.call === this.id);
      if (answer !== undefined) {
        const value = await this.ended(answer.outcome ?? undefined);
        await request(this.transport, route, { calls: [], received: [this.id], wait_ms: 0 });
        return value;
      }
      if (deadline !== undefined && Date.now() >= deadline) {
        throw new CallError(this.id, 'timed_out', `no result of ${this.id} within ${timeout} s`);
      }
    }
  }

  private async value(payload: Payload): Promise<unknown> {
    let data: Buffer;
    if (payload.parts && payload.parts.length > 0) {
      const route = await this.route('result');
      const pieces: Buffer[] = [];
      for (let index = 0; index < payload.parts.length; index += 1) {
        const part = await request<Part>(this.transport, route, { call: this.id, index });
        pieces.push(Buffer.from(part.data, 'base64'));
      }
      data = Buffer.concat(pieces);
    } else {
      data = Buffer.from(payload.data ?? '', 'base64');
    }
    if (payload.format !== 'json') {
      throw new Internal(
        'internal',
        `the call returned a ${payload.format} value, which only Python reads`,
      );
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
    await request(this.transport, await this.route('cancel'), { calls: [this.id] });
  }
}
