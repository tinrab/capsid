# @capsidjs/sdk

Drive [Capsid](https://capsid.rabzelj.com) from Node: sandboxes with commands, files, interactive sessions, checkpoints, and forks; functions; objects of custom kinds; events; projects, tokens, and grants.
`@capsidjs/sdk/guest` is the guest API for programs inside a sandbox.

```ts
import { Client } from '@capsidjs/sdk';

const client = await Client.connect();
const sandbox = await client.createSandbox('python:3.13-slim');
console.log((await sandbox.exec(['python3', '-c', 'print(6 * 7)'])).stdout.toString());
await sandbox.remove();
client.close();
```

The [reference](https://capsid.rabzelj.com/docs/reference/typescript-sdk) describes every method.
