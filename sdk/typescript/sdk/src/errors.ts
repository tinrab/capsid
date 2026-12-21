import type { Category } from './generated/api.ts';

// A failure of Capsid: its category, its reason, the HTTP status the API
// answered with, and the failure's other fields, such as a refused ledger
// write's `next` and `epoch`.
export class CapsidError extends Error {
  readonly category: Category;

  readonly reason: string;

  readonly status: number | undefined;

  readonly details: Record<string, unknown>;

  constructor(
    category: Category,
    reason: string,
    status?: number,
    details: Record<string, unknown> = {},
  ) {
    super(`${category}: ${reason}`);
    this.name = new.target.name;
    this.category = category;
    this.reason = reason;
    this.status = status;
    this.details = details;
  }
}

export class Internal extends CapsidError {}

export class InvalidInput extends CapsidError {}

export class NotFound extends CapsidError {}

export class Conflict extends CapsidError {}

export class PreconditionFailed extends CapsidError {}

export class Busy extends CapsidError {}

export class QuotaExceeded extends CapsidError {}

export class StorageFull extends CapsidError {}

export class PermissionDenied extends CapsidError {}

export class Unauthenticated extends CapsidError {}

export class TimedOut extends CapsidError {}

export class Unsupported extends CapsidError {}

const CLASSES: Record<Category, typeof CapsidError> = {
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
};

export function failure(
  category: string,
  reason: string,
  status?: number,
  details: Record<string, unknown> = {},
): CapsidError {
  const known = category in CLASSES ? (category as Category) : 'internal';
  return new CLASSES[known](known, reason, status, details);
}

// The error a failed response describes: its failure body, or its text and
// status when it has none.
export function fromBody(body: Uint8Array, status?: number): CapsidError {
  const text = new TextDecoder().decode(body);
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    parsed = undefined;
  }
  if (typeof parsed === 'object' && parsed !== null && 'failure' in parsed) {
    const { failure: category, reason, ...details } = parsed as Record<string, unknown>;
    if (typeof category === 'string') {
      return failure(category, String(reason ?? 'Capsid request failed'), status, details);
    }
  }
  return failure(
    STATUSES[status ?? 0] ?? 'internal',
    text.trim() || `HTTP status ${status}`,
    status,
  );
}
