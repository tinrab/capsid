import { randomUUID } from 'node:crypto';

import { REQUEST_HEADER } from '../generated/constants.ts';

// A request sent again under the same `requestId` takes effect once.
export interface Retried {
  requestId?: string;
}

export function requestHeaders(options: Retried): Record<string, string> {
  return { [REQUEST_HEADER]: options.requestId ?? randomUUID() };
}
