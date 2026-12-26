import { type AddressInfo, createServer, type Server, type Socket } from 'node:net';
import type { Duplex } from 'node:stream';

import { TCP_PROTOCOL } from './generated/constants.ts';
import type { Transport } from './transport.ts';

// An address of this machine whose connections lead to a port of a sandbox,
// until it is closed. A connection wakes a sandbox that sleeps, and one that
// the sandbox refuses is closed.
export class Forward {
  private readonly transport: Transport;

  private readonly route: string;

  private readonly server: Server;

  private readonly open = new Set<Duplex>();

  // Such as `127.0.0.1:40213`.
  readonly address: string;

  private constructor(transport: Transport, route: string, server: Server) {
    this.transport = transport;
    this.route = route;
    this.server = server;
    this.address = `127.0.0.1:${(server.address() as AddressInfo).port}`;
    server.on('connection', (local) => void this.relay(local));
  }

  static async listen(transport: Transport, route: string): Promise<Forward> {
    const server = createServer({ allowHalfOpen: true });
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolve);
    });
    return new Forward(transport, route, server);
  }

  private track(stream: Duplex, other: () => Duplex | undefined) {
    this.open.add(stream);
    // An end that breaks off takes the other with it.
    stream.on('error', () => other()?.destroy());
    stream.on('close', () => this.open.delete(stream));
  }

  private async relay(local: Socket): Promise<void> {
    let remote: Duplex | undefined;
    this.track(local, () => remote);
    try {
      const { socket, head } = await this.transport.upgrade(this.route, TCP_PROTOCOL);
      remote = socket;
      this.track(remote, () => local);
      if (local.destroyed) {
        remote.destroy();
        return;
      }
      local.write(head);
      local.pipe(remote);
      remote.pipe(local);
    } catch {
      // The sandbox may be gone, or its program not listening yet.
      local.destroy();
    }
  }

  // Stops listening, and ends the connections that are open.
  close() {
    this.server.close();
    for (const stream of this.open) {
      stream.destroy();
    }
  }
}
