# Capsid for TypeScript

Three packages for programs that use [Capsid](https://github.com/tinrab/capsid):

| Package                        | For                                                                       |
| ------------------------------ | ------------------------------------------------------------------------- |
| [`@capsidjs/sdk`](sdk)         | Controlling sandboxes, browsers, and functions, and using Capsid from one |
| [`@capsidjs/testing`](testing) | Testing such programs without a daemon                                    |
| [`@capsidjs/script`](script)   | Writing scripts that Capsid runs, with types                              |

They need Node 22.18 or later, have only ES modules, and bring no dependencies of their own.

## Install

```sh
npm install @capsidjs/sdk
npm install --save-dev @capsidjs/testing @capsidjs/script
```

On your own machine, the SDK connects through the `capsid` command, as your shell does.
`Client.connect` also takes a socket, a credentials file, or a URL with a token.

## Sandboxes

```ts
import { Client } from '@capsidjs/sdk';

const client = await Client.connect();
const sandbox = await client.createSandbox('docker.io/library/python:3.13-slim');
await sandbox.fs.write('/root/hello.py', "print('hello')");
console.log((await sandbox.exec(['python3', '/root/hello.py'])).stdout.toString());

// A copy of the running sandbox, with its memory, programs, and files
const [copy] = await sandbox.fork(['idea']);
console.log((await copy.fs.read('/root/hello.py')).toString());

await copy.remove();
await sandbox.remove();
client.close();
```

## Browsers

```ts
import { writeFile } from 'node:fs/promises';
import { Client } from '@capsidjs/sdk';

const client = await Client.connect();
const browser = await client.startBrowser('https://example.com');
const { value } = await browser.run<string>('return page.title()');
console.log(value);
await writeFile('page.png', await browser.screenshot());
await browser.remove();
client.close();
```

`run` takes [Playwright](https://playwright.dev/docs/api/class-page) code.
Build the image of the browser once, with `capsid browser build`.

## Inside a sandbox

A program in a sandbox needs neither the `capsid` command nor a token.
What it can use depends on the sandbox's settings:

```ts
import { guest } from '@capsidjs/sdk/guest';

const me = await guest().identity();
console.log(me.name);

// Start another sandbox
const child = await guest().spawn({
  name: 'resize',
  image: 'docker.io/library/alpine:3.22',
  argv: ['echo', 'done'],
});
await child.wait();
console.log((await child.logs()).text);
await child.remove();

// Store a file in a bucket
await guest().bucket('reports').put('2026/report.txt', 'all is well');
```

There are also ledgers, replicas, and operators.
The [reference](https://capsid.rabzelj.com/docs/reference/typescript-sdk) lists every name.
