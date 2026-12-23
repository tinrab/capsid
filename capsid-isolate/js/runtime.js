// The runtime layer of a script, evaluated once per isolate. It takes the
// host's ops, what the version binds, and the factories of the other files
// here, and returns the function that runs one event.
(ops, config, streams, webApis, bindings, durables) => {
  'use strict';

  const web = webApis(ops, streams);
  const {
    AbortController,
    describe,
    DOMException,
    nextTurn,
    noop,
    pour,
    ReadableStream,
    report,
    Request,
    Response,
    sourceStream,
    TAKE,
  } = web;

  // Each running invocation by ID: its `waitUntil` work, the controller of its
  // request's signal, the reader of the stream it answers with, and whether
  // its client left.
  const running = new Map();

  // Has invocation `run` end after `promise`.
  const hold = (run, promise) => {
    const settled = Promise.resolve(promise).catch(report);
    run?.waits.push(settled);
  };
  const keep = (promise) => hold(running.get(ops.current()), promise);

  const env = bindings(ops, web, config, keep);

  // The request an event brings; its signal aborts when its client leaves.
  const requestOf = (id, event, body) => {
    let content = typeof body === 'number' ? sourceStream(body) : body;
    // A GET or HEAD request may come with a body, which the standard's Request
    // can't have.
    if (content instanceof ReadableStream && ['GET', 'HEAD'].includes(event.method)) {
      content.cancel();
      content = null;
    }
    return new Request(event.url, {
      method: event.method,
      headers: event.headers,
      body: content === null || content.length === 0 ? undefined : content,
      signal: running.get(id).controller.signal,
    });
  };

  // Answers invocation `id`, and returns once the whole body was read or the
  // client left.
  const respond = async (id, event, response) => {
    const run = running.get(id);
    const content = response[TAKE]();
    const answer = (body) =>
      ops.respond(id, response.status, JSON.stringify([...response.headers]), body);
    if (!(content instanceof ReadableStream)) return answer(content);
    if (event.method === 'HEAD' || run.left) {
      content.cancel().catch(noop);
      return answer(false);
    }
    const number = ops.open();
    run.answer = content.getReader();
    answer(number);
    let whole = false;
    try {
      whole = await pour(run.answer, number);
    } finally {
      // What is behind a pipe is cancelled later in this turn, and may start
      // work that the invocation then waits for.
      if (!whole) await nextTurn();
    }
  };

  const objects = durables(ops, web, config.durables, env, { keep, requestOf, respond });

  // Tells an invocation that nobody waits for its answer any more: its
  // request's signal aborts, and the stream it answers with is cancelled.
  const leave = (run, { name, message }) => {
    const reason = new DOMException(message, name);
    run.left = true;
    run.controller.abort(reason);
    run.answer?.cancel(reason).catch(noop);
  };

  // The default export, once it has the handler `name`.
  const handling = (namespace, name) => {
    const handler = namespace.default;
    if (typeof handler?.[name] !== 'function') {
      throw new TypeError(`the script exports no ${name} handler`);
    }
    return handler;
  };

  // Runs `reconcile` for an object and answers with what it asked for, which
  // the host writes back once the handler returns.
  const reconcile = async ({ id, event, namespace, ctx }) => {
    const handler = handling(namespace, 'reconcile');
    const asked = { finalize: [], release: [] };
    const object = Object.freeze({
      ...event,
      status: event.status ?? null,
      finalizers: Object.freeze(event.finalizers ?? []),
      removing_since: event.removing_since ?? null,
    });
    const result = await handler.reconcile(
      object,
      env,
      Object.freeze({
        ...ctx,
        status(status) {
          asked.status = status;
        },
        finalize(name) {
          asked.finalize.push(String(name));
        },
        release(name) {
          asked.release.push(String(name));
        },
      }),
    );
    const again = result?.after_ms;
    if (again !== undefined && again !== null) {
      if (!Number.isSafeInteger(again) || again < 0) {
        throw new TypeError('after_ms is a whole number of milliseconds');
      }
      asked.after_ms = again;
    }
    await respond(id, event, new Response(JSON.stringify(asked)));
  };

  // What runs each kind of event of an invocation.
  const EVENTS = {
    fetch: async ({ id, event, body, namespace, ctx }) => {
      const handler = handling(namespace, 'fetch');
      const response = await handler.fetch(requestOf(id, event, body), env, ctx);
      if (!(response instanceof Response)) {
        throw new TypeError('the fetch handler did not return a Response');
      }
      await respond(id, event, response);
    },
    scheduled: ({ event, namespace, ctx }) =>
      handling(namespace, 'scheduled').scheduled(
        Object.freeze({ cron: event.cron, scheduledTime: event.scheduledTime, noRetry() {} }),
        env,
        ctx,
      ),
    event: ({ event, namespace, ctx }) =>
      handling(namespace, 'event').event(Object.freeze(event), env, ctx),
    reconcile,
    'durable-fetch': ({ id, event, body, namespace }) => objects.fetch(id, event, body, namespace),
    'durable-alarm': ({ event, namespace }) => objects.alarm(event, namespace),
    'durable-socket': ({ event, body, namespace }) => objects.socketEvent(event, body, namespace),
  };

  // Runs one event for invocation `id` and reports through the ops: the
  // response or the failure, then the end of its `waitUntil` work. `body` is
  // null, bytes, or the number of a body to read. An eviction belongs to no
  // invocation and only drops an instance.
  return (id, kind, meta, body, namespace) => {
    const event = JSON.parse(meta);
    if (kind === 'durable-evict') return objects.evict(event);
    if (kind === 'left') {
      const run = running.get(id);
      if (run !== undefined) leave(run, event);
      return;
    }
    const waits = [];
    const run = { waits, controller: new AbortController(), answer: undefined, left: false };
    running.set(id, run);
    const ctx = Object.freeze({
      waitUntil: (promise) => hold(run, promise),
      passThroughOnException() {},
    });
    (async () => {
      try {
        await EVENTS[kind]({ id, event, body, namespace, ctx });
      } catch (error) {
        ops.fail(id, describe(error));
      }
      for (let settled = 0; settled < waits.length;) {
        const count = waits.length;
        await Promise.allSettled(waits.slice(settled));
        settled = count;
      }
      running.delete(id);
      ops.done(id);
    })();
  };
};
