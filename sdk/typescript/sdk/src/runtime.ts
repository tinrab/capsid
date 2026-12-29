import type { Runtime } from './generated/api.ts';
import type { Transport } from './transport.ts';

// The runtime of a sandbox for which nobody named one, as `capsid run` picks
// it: gVisor for a GPU, and where the project can't have microVMs.
export async function usualRuntime(transport: Transport, gpu: boolean): Promise<Runtime> {
  if (gpu) {
    return 'gvisor';
  }
  const runtimes = await transport.call<Runtime[]>('GET', '/runtimes');
  return runtimes.includes('gvisor') && !runtimes.includes('firecracker')
    ? 'gvisor'
    : 'firecracker';
}
