# @capsid/testing

A fake [Capsid](https://capsid.rabzelj.com) daemon on a Unix socket that answers the routes `@capsid/sdk` calls from memory, for tests that shouldn't start VMs.

```ts
import { Client } from '@capsid/sdk';
import { FakeDaemon } from '@capsid/testing';

const daemon = await FakeDaemon.start();
const client = await Client.connect({ socket: daemon.socket });
```

`capsid-fake-daemon [SOCKET]` serves one from the command line.
The [reference](https://capsid.rabzelj.com/docs/reference/typescript-sdk#testing) says what it keeps and how commands run.
