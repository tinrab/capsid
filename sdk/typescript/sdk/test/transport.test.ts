import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Busy, Internal, NotFound, TimedOut } from '../src/errors.ts';
import { decodeFrames, encodeFrames, readFrames } from '../src/frame.ts';
import { Call } from '../src/functions.ts';
import { Transport } from '../src/transport.ts';
import { json, served } from './server.ts';

test('test_a_request_without_an_answer_throws_a_capsid_error', async () => {
  const nowhere = new Transport({ socket: '/nonexistent/api.sock', prefix: '/v1' });
  await assert.rejects(nowhere.call('GET', '/whoami'), (error: Error) => {
    assert.ok(error instanceof Busy);
    assert.equal(error.status, undefined);
    return true;
  });
  await assert.rejects(nowhere.upgrade('/attach', 'capsid-exec-v1'), Busy);
  await served(
    () => {},
    (transport) => assert.rejects(transport.call('GET', '/slow', { timeout: 0.05 }), TimedOut),
  );
});

test('test_a_reply_that_breaks_off_throws_a_capsid_error', async () => {
  await served(
    (_request, response) => {
      response.writeHead(200, { 'content-length': '100' });
      response.write('{', () => response.destroy());
    },
    (transport) => assert.rejects(transport.call('GET', '/whoami'), Busy),
  );
});

test('test_an_aborted_request_keeps_the_reason_it_was_aborted_for', async () => {
  const stop = new AbortController();
  await served(
    () => stop.abort(),
    (transport) =>
      assert.rejects(transport.call('GET', '/slow', { signal: stop.signal }), {
        name: 'AbortError',
      }),
  );
});

test('test_a_call_that_outlasts_the_callers_wait_times_out', async () => {
  await served(
    (_request, response) => json(response, 200, []),
    (transport) =>
      assert.rejects(new Call(transport, 'call', 'function').result({ timeout: 0 }), TimedOut),
  );
});

test('test_a_failure_body_becomes_the_class_of_its_category', async () => {
  await served(
    (_request, response) =>
      json(response, 404, { failure: 'not_found', reason: 'no such thing', name: 'x' }),
    (transport) =>
      assert.rejects(transport.call('GET', '/thing'), (error: Error) => {
        assert.ok(error instanceof NotFound);
        assert.deepEqual([error.status, error.details], [404, { name: 'x' }]);
        return true;
      }),
  );
});

test('test_frames_come_whole_out_of_any_pieces', async () => {
  const bodies = ['one', '', 'three'].map((text) => Buffer.from(text));
  const data = encodeFrames(bodies);
  assert.deepEqual(decodeFrames(data), bodies);
  assert.throws(() => decodeFrames(data.subarray(0, -1)), Internal);

  async function* pieces() {
    for (const byte of data.subarray(2)) {
      yield Buffer.from([byte]);
    }
  }
  assert.deepEqual(await Array.fromAsync(readFrames(data.subarray(0, 2), pieces(), 16)), bodies);
  await assert.rejects(Array.fromAsync(readFrames(data, pieces(), 3)), Internal);
});
