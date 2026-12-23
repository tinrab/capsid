import { CapsidError } from './errors.ts';
import { deadline, sleep } from './time.ts';

const RETRY_INTERVAL = 0.5;

// Whether a request got no answer, or one of `statuses`, so that the same
// request may work later.
export function passes(error: unknown, statuses: Set<number>): error is CapsidError {
  return error instanceof CapsidError && (error.status === undefined || statuses.has(error.status));
}

// Sends a request, and again while its failure `passes`, for up to `timeout`
// seconds.
export async function retried<T>(
  send: () => Promise<T>,
  statuses: Set<number>,
  timeout: number,
): Promise<T> {
  const end = deadline(timeout);
  while (true) {
    try {
      return await send();
    } catch (error) {
      if (!passes(error, statuses) || Date.now() >= end) {
        throw error;
      }
    }
    await sleep(RETRY_INTERVAL);
  }
}
