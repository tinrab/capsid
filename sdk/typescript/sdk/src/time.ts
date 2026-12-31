// Resolves after `seconds`, or once `signal` aborts.
export function sleep(seconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const finish = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, signal?.aborted ? 0 : milliseconds(seconds));
    signal?.addEventListener('abort', finish, { once: true });
  });
}

// The API counts in milliseconds what this SDK takes in seconds.
export function milliseconds(seconds: number): number;
export function milliseconds(seconds: number | undefined): number | undefined;
export function milliseconds(seconds: number | undefined): number | undefined {
  return seconds === undefined ? undefined : Math.round(seconds * 1000);
}

// Milliseconds on a clock that nobody sets. It stands still while the sandbox
// is captured.
export function now(): number {
  return performance.now();
}

// The moment `seconds` from now, on that clock.
export function deadline(seconds: number): number {
  return now() + milliseconds(seconds);
}
