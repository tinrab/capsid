# @capsidjs/testing

A fake [Capsid](https://capsid.rabzelj.com) daemon on a Unix socket that answers the routes `@capsidjs/sdk` calls from memory, for tests that shouldn't start VMs.

```ts
import { Client } from '@capsidjs/sdk';
import { FakeDaemon } from '@capsidjs/testing';

const daemon = await FakeDaemon.start();
const client = await Client.connect({ socket: daemon.socket });
```

`capsid-fake-daemon [SOCKET]` serves one from the command line.

`Simulator` starts a whole cluster in one process, without its sandboxes, for tests of programs that use the guest API, such as its ledgers.
It needs the `capsid` binary, on Linux.

```ts
import { Simulator } from '@capsidjs/testing';

await using sim = await Simulator.start({ ledgers: ['kv'], replicas: 2 });
const first = (await sim.guest(0)).ledger('kv');
await first.append('hello');
```

The [reference](https://capsid.rabzelj.com/docs/reference/typescript-testing) says what the fake daemon keeps, how commands run, and what the simulator has.
