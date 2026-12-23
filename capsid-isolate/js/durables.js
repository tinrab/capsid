// The objects of a script's durable classes: their instances, their `ctx`, and
// the events they take. `web` is what `web.js` returned; `requestOf`,
// `respond`, and `keep` are those of the running invocations.
(ops, web, headers, env, invocations) => {
  'use strict';

  const { bytesOf, encodeText, report, Request, RESPONSE, Response } = web;
  const { methodHeader, socketHeader } = headers;
  const { keep, requestOf, respond } = invocations;

  // The instance of each object in this isolate, by class and key.
  const instances = new Map();
  const instanceName = (cls, key) => JSON.stringify([cls, key]);

  const toSql = (param) =>
    typeof param === 'number' && Number.isSafeInteger(param) ? BigInt(param) : param;

  const storage = Object.freeze({
    sql: (query, ...params) => ops.sql(String(query), params.map(toSql)),
    get(key) {
      const value = ops.kvGet(String(key));
      return value === undefined ? undefined : JSON.parse(value);
    },
    put(key, value) {
      const text = JSON.stringify(value);
      if (text === undefined) throw new TypeError('put stores values that JSON can encode');
      ops.kvPut(String(key), text);
    },
    delete: (key) => ops.kvDelete(String(key)),
    list(options = {}) {
      const pairs = ops.kvList(String(options.prefix ?? ''), options.limit);
      return new Map(pairs.map(([key, value]) => [key, JSON.parse(value)]));
    },
  });

  // The object's alarm: one time in milliseconds since the Unix epoch, kept
  // in its storage with the turn's other writes.
  const alarmTime = (time) => {
    const at = time instanceof Date ? time.getTime() : time;
    if (typeof at !== 'number' || !Number.isFinite(at)) {
      throw new TypeError('an alarm is a Date or milliseconds since the Unix epoch');
    }
    return at;
  };

  const CLOSED = Symbol('closed');

  // A socket the object accepted, which the host keeps open while the object
  // sleeps. Its instance holds one wrapper per socket. Once closed, it keeps
  // the attachment it had.
  class Socket {
    #id;
    #tags;
    #closed = null;
    constructor(id, tags) {
      this.#id = id;
      this.#tags = Object.freeze([...tags]);
    }
    [CLOSED](described) {
      this.#closed = described;
    }
    get id() {
      return this.#id;
    }
    get tags() {
      return this.#tags;
    }
    get attachment() {
      const text = this.#closed === null ? ops.socketAttachment(this.#id) : this.#closed.attachment;
      return text === undefined ? undefined : JSON.parse(text);
    }
    setAttachment(value) {
      const text = value === undefined ? undefined : JSON.stringify(value);
      if (value !== undefined && text === undefined) {
        throw new TypeError('an attachment is a value that JSON can encode');
      }
      ops.socketAttach(this.#id, text);
    }
    send(data) {
      ops.socketSend(this.#id, typeof data === 'string' ? data : bytesOf(data));
    }
    close(code = 1000, reason = '') {
      ops.socketClose(this.#id, code, String(reason));
    }
  }

  const socketOf = (record, described) => {
    let socket = record.sockets.get(described.id);
    if (socket === undefined) {
      socket = new Socket(described.id, described.tags);
      record.sockets.set(described.id, socket);
    }
    return socket;
  };

  // Runs `fn` once for a name: its JSON result is kept with the turn's other
  // writes, and later calls of the name return it instead of running `fn`.
  const step = Object.assign(
    async (name, fn) => {
      if (typeof fn !== 'function') throw new TypeError('a step runs a function');
      const recorded = ops.stepGet(String(name));
      if (recorded !== undefined) return JSON.parse(recorded);
      const value = await fn();
      const text = JSON.stringify(value === undefined ? null : value);
      if (text === undefined) throw new TypeError('a step returns a value that JSON can encode');
      ops.stepPut(String(name), text);
      return JSON.parse(ops.stepGet(String(name)));
    },
    { delete: (name) => ops.stepDelete(String(name)) },
  );

  const objectContext = (record, key, Exported) =>
    Object.freeze({
      key,
      storage,
      step,
      alarm: Object.freeze({
        get: () => ops.alarmGet(),
        set(time) {
          if (typeof Exported.prototype.alarm !== 'function') {
            throw new TypeError('a class sets an alarm only when it has an alarm method');
          }
          ops.alarmSet(alarmTime(time));
        },
        delete: () => ops.alarmSet(null),
      }),
      sockets: Object.freeze({
        // Accepts a WebSocket upgrade: the object answers with `response`
        // and talks to the client through `socket`.
        accept(request, options = {}) {
          if (
            !(request instanceof Request) ||
            request.headers.get('upgrade')?.toLowerCase() !== 'websocket'
          ) {
            throw new TypeError('sockets.accept takes a WebSocket upgrade request');
          }
          const tags = [...(options.tags ?? [])].map(String);
          const attachment =
            options.attachment === undefined ? undefined : JSON.stringify(options.attachment);
          const id = ops.socketAccept(JSON.stringify(tags), attachment);
          const socket = socketOf(record, { id, tags });
          const response = new Response(null, { status: 200, headers: { [socketHeader]: id } });
          return Object.freeze({ socket, response: response[RESPONSE]('default', '', false, 101) });
        },
        list: (tag) =>
          JSON.parse(ops.socketList(tag === undefined ? undefined : String(tag))).map((described) =>
            socketOf(record, described),
          ),
      }),
      waitUntil: keep,
      // Holds new events for the object until `callback` settles; one that
      // fails resets the object.
      exclusive(callback) {
        ops.exclusiveBegin();
        const run = (async () => {
          try {
            const value = await callback();
            ops.exclusiveEnd();
            return value;
          } catch (error) {
            ops.exclusiveFail();
            throw error;
          }
        })();
        record.blocked = run.then(
          () => undefined,
          () => undefined,
        );
        return run;
      },
    });

  // The handlers the host calls, which callers can't.
  const HANDLERS = ['constructor', 'fetch', 'alarm', 'socketMessage', 'socketClose', 'socketError'];

  // Own methods of the instance's classes, not Object's.
  const isMethod = (instance, name) => {
    if (HANDLERS.includes(name)) return false;
    for (
      let proto = instance;
      proto && proto !== Object.prototype;
      proto = Object.getPrototypeOf(proto)
    ) {
      if (Object.hasOwn(proto, name)) return typeof proto[name] === 'function';
    }
    return false;
  };

  const respondJson = (id, status, value) =>
    ops.respond(
      id,
      status,
      JSON.stringify([['content-type', 'application/json']]),
      encodeText(JSON.stringify(value ?? null)),
    );

  // The object's instance for the event, built when the object opened or
  // moved since the last one.
  const objectRecord = async (event, namespace) => {
    const name = instanceName(event.class, event.key);
    let record = instances.get(name);
    if (record === undefined || record.incarnation !== event.incarnation) {
      const Exported = namespace[event.export];
      if (typeof Exported !== 'function') {
        throw new TypeError(`the script exports no class ${event.export}`);
      }
      record = {
        incarnation: event.incarnation,
        instance: undefined,
        blocked: undefined,
        sockets: new Map(),
      };
      instances.set(name, record);
      try {
        record.instance = new Exported(objectContext(record, event.key, Exported), env);
      } catch (error) {
        instances.delete(name);
        throw error;
      }
    }
    if (record.blocked !== undefined) await record.blocked;
    return record;
  };

  // Drops an instance, unless the object has a newer one.
  const evict = (event) => {
    const name = instanceName(event.class, event.key);
    if (instances.get(name)?.incarnation === event.incarnation) instances.delete(name);
  };

  const alarm = async (event, namespace) => {
    const record = await objectRecord(event, namespace);
    if (typeof record.instance.alarm !== 'function') {
      throw new TypeError(`class ${event.export} has no alarm method`);
    }
    await record.instance.alarm(
      Object.freeze({
        scheduledTime: event.scheduledTime,
        retryCount: event.retryCount,
        isRetry: event.retryCount > 0,
      }),
    );
  };

  const socketEvent = async (event, body, namespace) => {
    const record = await objectRecord(event, namespace);
    const socket = socketOf(record, event.socket);
    const instance = record.instance;
    if (event.event === 'message') {
      if (typeof instance.socketMessage !== 'function') {
        throw new TypeError(`class ${event.export} has no socketMessage method`);
      }
      const data =
        event.text ??
        (body === null
          ? new ArrayBuffer(0)
          : body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength));
      await instance.socketMessage(socket, data);
      return;
    }
    record.sockets.delete(event.socket.id);
    socket[CLOSED](event.socket);
    if (event.event === 'close') {
      if (typeof instance.socketClose === 'function') {
        await instance.socketClose(socket, event.code, event.reason, event.wasClean);
      }
    } else if (typeof instance.socketError === 'function') {
      await instance.socketError(socket, new Error(event.error));
    }
  };

  const fetch = async (id, event, body, namespace) => {
    const record = await objectRecord(event, namespace);
    const request = requestOf(id, event, body);
    const method = request.headers.get(methodHeader);
    if (method !== null) {
      try {
        if (!isMethod(record.instance, method)) {
          throw new TypeError(`class ${event.export} has no method ${method}`);
        }
        const args = await request.json();
        if (!Array.isArray(args)) throw new TypeError("a method call's body is a JSON array");
        respondJson(id, 200, await record.instance[method](...args));
      } catch (error) {
        report(error);
        respondJson(id, 500, { error: error instanceof Error ? error.message : String(error) });
      }
      return;
    }
    if (typeof record.instance.fetch !== 'function') {
      throw new TypeError(`class ${event.export} has no fetch method`);
    }
    const response = await record.instance.fetch(request);
    if (!(response instanceof Response)) {
      throw new TypeError("the durable's fetch did not return a Response");
    }
    await respond(id, event, response);
  };

  return Object.freeze({ alarm, evict, fetch, socketEvent });
};
