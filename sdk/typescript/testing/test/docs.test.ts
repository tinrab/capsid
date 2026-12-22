// The examples of reference/typescript-sdk.mdx, run against the fake daemon.

import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';

import { Client } from '@capsidjs/sdk';

import { defaultCommand, FakeDaemon } from '../src/index.ts';

let daemon: FakeDaemon;
let client: Client;

before(async () => {
  daemon = await FakeDaemon.start({
    exec: (argv, stdin, files) =>
      argv[0] === 'python3' ? { stdout: '42\n' } : defaultCommand(argv, stdin, files),
    functions: { 'tools-add': (args) => (args as number[])[0] + (args as number[])[1] },
  });
  client = await Client.connect({ socket: daemon.socket });
});

after(async () => {
  client.close();
  await daemon.close();
});

test('test_the_sandbox_example', async () => {
  const sandbox = await client.createSandbox('python:3.13-slim', {
    name: 'scratch',
    workdir: '/root',
  });
  const ran = await sandbox.exec(['python3', '-c', 'print(6 * 7)']);
  assert.deepEqual([ran.exitCode, ran.stdout.toString()], [0, '42\n']);

  await sandbox.fs.write('/root/data.txt', 'hello');
  assert.equal((await sandbox.fs.read('/root/data.txt')).toString(), 'hello');

  const [copy] = await sandbox.fork(['scratch-copy']);
  await copy.remove();
  await sandbox.remove();
  assert.deepEqual(await Array.fromAsync(client.sandboxes()), []);
});

test('test_the_functions_example', async () => {
  const add = client.function('tools-add');
  assert.equal(await add.call([2, 3]), 5);

  const call = await add.spawn([4, 5], { keep: 3600 });
  assert.equal(await call.result(), 9);
});

test('test_the_objects_example', async () => {
  const counters = client.objects('counter');
  await counters.apply('one', { count: 3 });

  for await (const event of client.events({ kinds: ['object'] })) {
    assert.deepEqual([event.name, event.change], ['counter/one', 'created']);
    break;
  }
});

test('test_the_testing_example', async () => {
  const fake = await FakeDaemon.start({
    functions: { add: (args) => (args as number[])[0] + (args as number[])[1] },
  });
  const local = await Client.connect({ socket: fake.socket });
  const sandbox = await local.createSandbox('alpine', { name: 'box' });
  assert.equal((await sandbox.exec(['echo', 'hi'])).stdout.toString(), 'hi\n');
  await fake.close();
});
