import type { Category } from './generated/api.ts';

export interface FailureOptions {
  // The HTTP status the API answered with.
  status?: number;
  // The failure's other fields.
  details?: Record<string, unknown>;
  cause?: unknown;
}

// A failure of Capsid: its category, its reason, the HTTP status the API
// answered with, and the failure's other fields, such as a refused ledger
// write's `next` and `epoch`.
export class CapsidError extends Error {
  readonly category: Category;

  readonly reason: string;

  readonly status: number | undefined;

  readonly details: Record<string, unknown>;

  constructor(category: Category, reason: string, options: FailureOptions = {}) {
    super(`${category}: ${reason}`, { cause: options.cause });
    this.name = new.target.name;
    this.category = category;
    this.reason = reason;
    this.status = options.status;
    this.details = options.details ?? {};
  }
}

export class Internal extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('internal', reason, options);
  }
}

export class InvalidInput extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('invalid_input', reason, options);
  }
}

export class NotFound extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('not_found', reason, options);
  }
}

export class Conflict extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('conflict', reason, options);
  }
}

export class PreconditionFailed extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('precondition_failed', reason, options);
  }
}

export class Busy extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('busy', reason, options);
  }
}

export class QuotaExceeded extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('quota_exceeded', reason, options);
  }
}

export class StorageFull extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('storage_full', reason, options);
  }
}

export class PermissionDenied extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('permission_denied', reason, options);
  }
}

export class Unauthenticated extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('unauthenticated', reason, options);
  }
}

export class TimedOut extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('timed_out', reason, options);
  }
}

export class Unsupported extends CapsidError {
  constructor(reason: string, options?: FailureOptions) {
    super('unsupported', reason, options);
  }
}

const CLASSES: Record<Category, new (reason: string, options?: FailureOptions) => CapsidError> = {
  internal: Internal,
  invalid_input: InvalidInput,
  not_found: NotFound,
  conflict: Conflict,
  precondition_failed: PreconditionFailed,
  busy: Busy,
  quota_exceeded: QuotaExceeded,
  storage_full: StorageFull,
  permission_denied: PermissionDenied,
  unauthenticated: Unauthenticated,
  timed_out: TimedOut,
  unsupported: Unsupported,
};

// The category of a failure that came without a failure body, such as a
// proxy's error page, by its status.
const STATUSES: Record<number, Category> = {
  400: 'invalid_input',
  401: 'unauthenticated',
  403: 'permission_denied',
  404: 'not_found',
  408: 'timed_out',
  409: 'conflict',
  411: 'invalid_input',
  412: 'precondition_failed',
  413: 'invalid_input',
  415: 'invalid_input',
  421: 'busy',
  422: 'invalid_input',
  429: 'quota_exceeded',
  501: 'unsupported',
  503: 'busy',
  504: 'timed_out',
  507: 'storage_full',
};

export function failure(category: string, reason: string, options?: FailureOptions): CapsidError {
  return new CLASSES[category in CLASSES ? (category as Category) : 'internal'](reason, options);
}

// The error a failed response describes: its failure body, or its text and
// status when it has none.
// The failure that the fields of a failure body describe.
export function fromFields(fields: Record<string, unknown>, status?: number): CapsidError {
  const { failure: category, reason, ...details } = fields;
  return failure(String(category), String(reason ?? 'Capsid request failed'), { status, details });
}

export function fromBody(body: Uint8Array, status: number): CapsidError {
  const text = new TextDecoder().decode(body);
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    parsed = undefined;
  }
  if (typeof parsed === 'object' && parsed !== null && 'failure' in parsed) {
    if (typeof parsed.failure === 'string') {
      return fromFields({ ...parsed }, status);
    }
  }
  return failure(STATUSES[status] ?? 'internal', text.trim() || `HTTP status ${status}`, {
    status,
  });
}
