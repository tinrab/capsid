// A Capsid cluster in one process, for testing code that uses the guest API.
//
// `Simulator` starts `capsid sim`: the controller and the workers are Capsid's
// own, and only the sandboxes are missing. Each replica of its one service is
// a socket that answers the guest API as in a sandbox, so a test can stand in
// for several replicas at once:
//
//     await using sim = await Simulator.start({ ledgers: ['kv'], replicas: 2 });
//     const first = (await sim.guest(0)).ledger('kv');
//     const second = (await sim.guest(1)).ledger('kv');
//
// It needs the `capsid` binary, on the path or in `CAPSID`, which runs on
// Linux.

import { type ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { realpath } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { text } from 'node:stream/consumers';
import { setTimeout as sleep } from 'node:timers/promises';

import { Client, Internal, TimedOut } from '@capsidjs/sdk';
import { Guest } from '@capsidjs/sdk/guest';
import { Transport } from '@capsidjs/sdk/protocol';

// How long a killed replica's next attempt may take to answer.
const RESTART_TIMEOUT_MS = 30_000;

const RETRY_INTERVAL_MS = 20;

const KILL_MS = 60_000;

export interface SimulatorOptions {
  // The ledgers that every replica may append to.
  ledgers?: string[];
  // The buckets that every replica may read and write.
  buckets?: string[];
  replicas?: number;
  // The name of the service, `app` by default.
  name?: string;
  workers?: number;
  // The seconds that a replica which is to stop has to answer `stopping`.
  handover?: number;
  // The `capsid` binary to start, `CAPSID` or `capsid` on the path by default.
  binary?: string;
  // What each replica runs, as a process of this machine, and where it listens.
  program?: string[];
  port?: number;
  // A directory of this machine, in whose place each program finds a volume of
  // its own.
  volume?: string;
}

// What `capsid sim --json` prints once everything answers.
interface Ready {
  api: string;
  replicas: string[];
  ports?: string[];
}

// A cluster with one service. It ends with `close`, and with this process.
export class Simulator {
  private readonly process: ChildProcess;

  private readonly replicas: string[];

  private readonly name: string;

  // Where the port of each replica's program is on this machine, as `127.0.0.1:1234`.
  readonly ports: string[];

  // The operator, who reaches the cluster like any other.
  readonly client: Client;

  private constructor(process: ChildProcess, ready: Ready, name: string, client: Client) {
    this.process = process;
    this.replicas = ready.replicas;
    this.name = name;
    this.ports = ready.ports ?? [];
    this.client = client;
  }

  static async start(options: SimulatorOptions = {}): Promise<Simulator> {
    const { ledgers = [], replicas = 1, name = 'app', workers = 3, handover = 10 } = options;
    const { buckets = [], program = [], port, volume } = options;
    const binary = options.binary ?? process.env.CAPSID ?? 'capsid';
    const argv = ['--json', 'sim', '--watch-stdin'];
    argv.push('--name', name, '--replicas', String(replicas), '--workers', String(workers));
    argv.push('--handover-ms', String(Math.round(handover * 1000)));
    argv.push(...ledgers.flatMap((ledger) => ['--ledger', ledger]));
    argv.push(...buckets.flatMap((bucket) => ['--bucket', bucket]));
    argv.push(...(port === undefined ? [] : ['--port', String(port)]));
    argv.push(...(volume === undefined ? [] : ['--volume', volume]));
    argv.push(...(program.length === 0 ? [] : ['--', ...program]));
    // An interrupt is for the test, which still ends the cluster.
    const child = spawn(binary, argv, { stdio: 'pipe', detached: true });
    const errors = text(child.stderr);
    const lines = createInterface({ input: child.stdout });
    const line = await new Promise<string>((resolve, reject) => {
      child.once('error', (error) =>
        reject(new Internal(`can't start ${binary}: ${error.message}`, { cause: error })),
      );
      lines.once('line', resolve);
      lines.once('close', () => {
        errors.then((said) => reject(new Internal(`capsid sim ended: ${said.trim()}`)), reject);
      });
    });
    const ready = JSON.parse(line) as Ready;
    const client = await Client.connect({ socket: ready.api });
    return new Simulator(child, ready, name, client);
  }

  // The guest API of the replica's sandbox as it runs now. After the sandbox
  // ends, its requests fail, as those of its program do.
  async guest(replica = 0): Promise<Guest> {
    return new Guest(new Transport({ socket: await this.socket(replica), prefix: '/v1' }));
  }

  // Ends the replica's sandbox without a word, as a crash does, and returns
  // once its next attempt answers.
  async kill(replica = 0): Promise<void> {
    const before = await this.socket(replica);
    await this.client.request('POST', '/faults', {
      request_id: randomUUID(),
      spec: {
        kind: 'kill',
        instance: `workload/${this.name}/${replica}`,
        duration_ms: KILL_MS,
      },
    });
    const end = performance.now() + RESTART_TIMEOUT_MS;
    while ((await this.socket(replica)) === before) {
      if (performance.now() >= end) {
        throw new TimedOut(`replica ${replica} didn't start again`);
      }
      await sleep(RETRY_INTERVAL_MS);
    }
  }

  // The replica's socket leads to its attempt's, and to none between two.
  private async socket(replica: number): Promise<string> {
    const end = performance.now() + RESTART_TIMEOUT_MS;
    for (;;) {
      try {
        return await realpath(this.replicas[replica]);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
          throw error;
        }
      }
      if (performance.now() >= end) {
        throw new TimedOut(`replica ${replica} doesn't run`);
      }
      await sleep(RETRY_INTERVAL_MS);
    }
  }

  async close(): Promise<void> {
    this.client.close();
    if (this.process.exitCode === null && this.process.signalCode === null) {
      const ended = once(this.process, 'exit');
      this.process.stdin?.end();
      await ended;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}
