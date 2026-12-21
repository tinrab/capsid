#!/usr/bin/env node
import { FakeDaemon } from './daemon.ts';

// Serves a fake daemon on the socket given, or a new one, and prints its path;
// it stops on SIGINT or SIGTERM.
const daemon = await FakeDaemon.start({ socket: process.argv[2] });
process.stdout.write(`${daemon.socket}\n`);
for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.once(signal, () => {
    void daemon.close().then(() => process.exit(0));
  });
}
