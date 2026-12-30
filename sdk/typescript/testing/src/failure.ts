export type Json = Record<string, unknown>;

// What a fake daemon answers a request with that it refuses.
export class Failure extends Error {
  readonly category: string;

  readonly status: number;

  constructor(category: string, status: number, reason: string) {
    super(reason);
    this.category = category;
    this.status = status;
  }
}

export function notFound(what: string): Failure {
  return new Failure('not_found', 404, `${what} not found`);
}

export function invalid(reason: string): Failure {
  return new Failure('invalid_input', 400, reason);
}

export function conflict(reason: string): Failure {
  return new Failure('conflict', 409, reason);
}
