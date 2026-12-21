import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';

import { CallError, Client, NotFound, PreconditionFailed } from '@capsidjs/sdk';

import { FakeDaemon } from '../src/index.ts';

describe('the SDK against the fake daemon', () => {
  let daemon: FakeDaemon;
  let client: Client;

  before(async () => {
    daemon = await FakeDaemon.start({
      functions: {
        add: (args) => (args as number[]).reduce((sum, value) => sum + value, 0),
        fail: () => {
          throw new Error('no luck');
        },
      },
    });
    client = await Client.connect({ socket: daemon.socket });
  });

  after(async () => {
    client.close();
    await daemon.close();
  });

  test('test_a_sandbox_runs_commands_and_keeps_files', async () => {
    const sandbox = await client.createSandbox('alpine:3.20', { name: 'box' });
    const echoed = await sandbox.exec(['echo', 'hello']);
    assert.equal(echoed.exitCode, 0);
    assert.equal(echoed.stdout.toString(), 'hello\n');

    const piped = await sandbox.exec(['cat'], { input: 'piped' });
    assert.equal(piped.stdout.toString(), 'piped');

    const missing = await sandbox.exec(['nope']);
    assert.equal(missing.exitCode, 127);
    assert.match(missing.stderr.toString(), /not found/);

    await sandbox.fs.write('/work/a.txt', 'one');
    await sandbox.fs.write('/work/a.txt', 'two', { append: true });
    assert.equal((await sandbox.fs.read('/work/a.txt')).toString(), 'onetwo');
    assert.deepEqual(
      (await sandbox.fs.list('/work')).map((entry) => entry.name),
      ['a.txt'],
    );
    await sandbox.fs.rename('/work/a.txt', '/work/b.txt');
    assert.equal((await sandbox.fs.stat('/work/b.txt')).size, 6);

    const [fork] = await sandbox.fork(['box-fork']);
    assert.equal((await fork.fs.read('/work/b.txt')).toString(), 'onetwo');

    await sandbox.remove();
    await assert.rejects(sandbox.inspect(), NotFound);
    assert.deepEqual(
      (await client.sandboxes()).map((instance) => instance.spec.name),
      ['box-fork'],
    );
  });

  test('test_a_function_returns_or_raises', async () => {
    assert.equal(await client.function('add').call([1, 2, 3]), 6);
    await assert.rejects(client.function('fail').call(), (error: unknown) => {
      assert.ok(error instanceof CallError);
      assert.equal(error.kind, 'raised');
      assert.match(error.message, /no luck/);
      return true;
    });
  });

  test('test_objects_apply_at_a_revision_and_their_events_arrive', async () => {
    const counters = client.objects('counter');
    const applied = await counters.apply('one', { target: 3 });
    assert.equal(applied.revision, 1);
    await assert.rejects(
      counters.apply('one', { target: 4 }, { ifRevision: 7 }),
      PreconditionFailed,
    );
    await counters.apply('one', { target: 4 }, { ifRevision: 1 });
    assert.deepEqual((await counters.get('one')).spec, { target: 4 });

    const names: string[] = [];
    for await (const event of client.events({ kinds: ['object'], wait: 0 })) {
      names.push(`${event.name} ${event.change}`);
      if (names.length === 2) {
        break;
      }
    }
    assert.deepEqual(names, ['counter/one created', 'counter/one updated']);
  });

  test('test_tokens_and_grants', async () => {
    const created = await client.createToken('ci', { role: 'viewer' });
    assert.match(created.bearer, /^capsid_/);
    const subject = { kind: 'token', name: 'ci' } as const;
    const object = { kind: 'project' } as const;
    await client.grant('viewer', object, subject);
    assert.equal((await client.access()).length, 1);
    await client.revoke('viewer', object, subject);
    assert.equal((await client.access()).length, 0);
    await client.revokeToken('ci');
    assert.deepEqual(await client.tokens(), []);
  });
});
