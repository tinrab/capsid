import { Conflict } from './errors.ts';
import type { Runtime } from './generated/api.ts';
import type { Transport } from './transport.ts';

// The runtime of a sandbox for which nobody named one, as `capsid run` picks
// it: gVisor for a GPU, and where the project can't have microVMs.
export async function usualRuntime(transport: Transport, gpu: boolean): Promise<Runtime> {
  return gpu || (await onlyGvisor(transport)) ? 'gvisor' : 'firecracker';
}

// Refuses at once what would wait for a worker with KVM that isn't there.
export async function requireFirecracker(transport: Transport, what: string): Promise<void> {
  if (await onlyGvisor(transport)) {
    throw new Conflict(
      `${what} needs the firecracker runtime, and the project has only gvisor: no online ` +
        "worker has KVM, or the project's profile doesn't allow firecracker",
    );
  }
}

async function onlyGvisor(transport: Transport): Promise<boolean> {
  const runtimes = await transport.call<Runtime[]>('GET', '/runtimes');
  return runtimes.includes('gvisor') && !runtimes.includes('firecracker');
}
