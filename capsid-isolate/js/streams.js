// The streams of the WHATWG Streams standard (https://streams.spec.whatwg.org),
// after its algorithms, without BYOB readers and transfer. The file takes
// nothing from the host: the factory gets the classes that streams need and
// returns the ones it defines. The state of each object is a record under
// `SLOTS`, which the algorithms pass around.
(AbortController, AbortSignal) => {
  "use strict";

  const SLOTS = Symbol("slots");

  const noop = () => {};

  // As it was before a script could patch it.
  const { then: promiseThen } = Promise.prototype;
  const after = (promise, fulfilled, rejected) =>
    Reflect.apply(promiseThen, promise, [fulfilled, rejected]);
  const later = (work) => after(Promise.resolve(), work);
  // A promise settled from outside, which says whether it was.
  const deferred = () => {
    const { promise, resolve, reject } = Promise.withResolvers();
    const made = {
      promise,
      settled: false,
      resolve: (value) => {
        made.settled = true;
        resolve(value);
      },
      reject: (error) => {
        made.settled = true;
        reject(error);
      },
    };
    return made;
  };
  // A rejection that nobody has to look at.
  const handled = (promise) => {
    after(promise, undefined, noop);
    return promise;
  };
  // Unlike `Promise.resolve`, a new promise also for a promise, so reactions
  // run as many turns later as the standard says.
  const resolvedWith = (value) => new Promise((resolve) => resolve(value));
  const rejected = (reason) => handled(Promise.reject(reason));
  // Rejects the promise `name` of a reader or writer, with a new promise in
  // place of one that was settled.
  const turnDown = (holder, name, error) => {
    if (holder[name].settled) holder[name] = deferred();
    holder[name].reject(error);
    handled(holder[name].promise);
  };

  const slotsOf = (value, type, name) => {
    const slots = value instanceof type ? value[SLOTS] : undefined;
    if (slots === undefined) throw new TypeError(`this is not a ${name}`);
    return slots;
  };

  // The algorithms of sources, sinks, and transformers: the method if there is
  // one, called on its object, with what it throws as a rejection.
  const algorithm = (object, name, fallback = async () => undefined) => {
    const method = object[name];
    if (method === undefined) return fallback;
    if (typeof method !== "function") throw new TypeError(`${name} is not a function`);
    return async (...args) => Reflect.apply(method, object, args);
  };

  const dictionary = (value, what) => {
    if (value === undefined || value === null) return {};
    if (typeof value !== "object" && typeof value !== "function")
      throw new TypeError(`${what} is an object`);
    return value;
  };

  // Queuing strategies

  const strategyOf = (strategy, what) => {
    const { highWaterMark, size } = dictionary(strategy, what);
    if (size !== undefined && typeof size !== "function")
      throw new TypeError("a strategy's size is a function");
    return { highWaterMark, size: size === undefined ? undefined : (chunk) => size(chunk) };
  };

  const waterMark = (value, fallback) => {
    if (value === undefined) return fallback;
    const mark = Number(value);
    if (Number.isNaN(mark) || mark < 0)
      throw new RangeError("a strategy's highWaterMark is a number from 0");
    return mark;
  };

  const queueMark = (init) => {
    if (init === null || typeof init !== "object" || init.highWaterMark === undefined)
      throw new TypeError("a queuing strategy takes { highWaterMark }");
    return Number(init.highWaterMark);
  };

  const byteSize = { size: (chunk) => chunk.byteLength }.size;
  const countSize = { size: () => 1 }.size;

  class ByteLengthQueuingStrategy {
    #mark;
    constructor(init) {
      this.#mark = queueMark(init);
    }
    get highWaterMark() {
      return this.#mark;
    }
    get size() {
      // Reading the field checks that this is a strategy.
      return this.#mark === undefined ? undefined : byteSize;
    }
  }

  class CountQueuingStrategy {
    #mark;
    constructor(init) {
      this.#mark = queueMark(init);
    }
    get highWaterMark() {
      return this.#mark;
    }
    get size() {
      return this.#mark === undefined ? undefined : countSize;
    }
  }

  // Queues with sizes

  const resetQueue = (controller) => {
    controller.queue = [];
    controller.total = 0;
  };

  const enqueueSized = (controller, value, size) => {
    const bytes = Number(size);
    if (Number.isNaN(bytes) || bytes < 0 || bytes === Infinity)
      throw new RangeError("the size of a chunk is a finite number from 0");
    controller.queue.push({ value, size: bytes });
    controller.total += bytes;
  };

  const dequeue = (controller) => {
    const { value, size } = controller.queue.shift();
    controller.total = Math.max(0, controller.total - size);
    return value;
  };

  // Readable streams. A reader's requests are `{ chunk, close, error }`.

  const readableStream = () => ({
    state: "readable",
    reader: undefined,
    error: undefined,
    disturbed: false,
    controller: undefined,
  });

  const closeReadable = (stream) => {
    stream.state = "closed";
    const { reader } = stream;
    if (reader === undefined) return;
    reader.closed.resolve();
    for (const request of reader.requests.splice(0)) request.close();
  };

  const errorReadable = (stream, error) => {
    stream.state = "errored";
    stream.error = error;
    const { reader } = stream;
    if (reader === undefined) return;
    reader.closed.reject(error);
    handled(reader.closed.promise);
    for (const request of reader.requests.splice(0)) request.error(error);
  };

  const cancelReadable = (stream, reason) => {
    stream.disturbed = true;
    if (stream.state === "closed") return Promise.resolve();
    if (stream.state === "errored") return rejected(stream.error);
    closeReadable(stream);
    const { controller } = stream;
    resetQueue(controller);
    const cancel = controller.cancel;
    clearReadable(controller);
    return after(cancel(reason), noop);
  };

  const clearReadable = (controller) => {
    controller.pull = undefined;
    controller.cancel = undefined;
    controller.size = undefined;
  };

  const readableRoom = ({ stream, mark, total }) => {
    if (stream.state === "errored") return null;
    return stream.state === "closed" ? 0 : mark - total;
  };

  const readableOpen = (controller) =>
    !controller.closing && controller.stream.state === "readable";

  const errorController = (controller, error) => {
    if (controller.stream.state !== "readable") return;
    resetQueue(controller);
    clearReadable(controller);
    errorReadable(controller.stream, error);
  };

  const wantsPull = (controller) => {
    if (!readableOpen(controller) || !controller.started) return false;
    return controller.stream.reader?.requests.length > 0 || readableRoom(controller) > 0;
  };

  const pullIfNeeded = (controller) => {
    if (!wantsPull(controller)) return;
    if (controller.pulling) {
      controller.again = true;
      return;
    }
    controller.pulling = true;
    after(
      controller.pull(),
      () => {
        controller.pulling = false;
        if (controller.again) {
          controller.again = false;
          pullIfNeeded(controller);
        }
      },
      (error) => errorController(controller, error),
    );
  };

  const closeController = (controller) => {
    if (!readableOpen(controller)) return;
    controller.closing = true;
    if (controller.queue.length === 0) {
      clearReadable(controller);
      closeReadable(controller.stream);
    }
  };

  const enqueueReadable = (controller, chunk) => {
    if (!readableOpen(controller)) return;
    const { reader } = controller.stream;
    if (reader?.requests.length > 0) reader.requests.shift().chunk(chunk);
    else {
      try {
        enqueueSized(controller, chunk, controller.size(chunk));
      } catch (error) {
        errorController(controller, error);
        throw error;
      }
    }
    pullIfNeeded(controller);
  };

  const readFrom = (reader, request) => {
    const { stream } = reader;
    stream.disturbed = true;
    if (stream.state === "closed") return request.close();
    if (stream.state === "errored") return request.error(stream.error);
    const { controller } = stream;
    if (controller.queue.length === 0) {
      reader.requests.push(request);
      return pullIfNeeded(controller);
    }
    const chunk = dequeue(controller);
    if (controller.closing && controller.queue.length === 0) {
      clearReadable(controller);
      closeReadable(stream);
    } else pullIfNeeded(controller);
    return request.chunk(chunk);
  };

  const setUpReadable = (stream, { start, pull, cancel, mark, size, bytes = false }) => {
    const controller = {
      stream,
      bytes,
      queue: [],
      total: 0,
      started: false,
      closing: false,
      pulling: false,
      again: false,
      mark,
      size,
      pull,
      cancel,
    };
    stream.controller = controller;
    after(
      resolvedWith(start(controller)),
      () => {
        controller.started = true;
        pullIfNeeded(controller);
      },
      (error) => errorController(controller, error),
    );
    return controller;
  };

  const ILLEGAL = Symbol("illegal");
  const guard = (key, name) => {
    if (key !== ILLEGAL) throw new TypeError(`${name} cannot be constructed`);
  };

  const wrap = (type, slots) => {
    const object = new type(ILLEGAL);
    object[SLOTS] = slots;
    return object;
  };

  // A stream made by an algorithm of this file rather than by `new`.
  const createReadable = (algorithms) => {
    const slots = readableStream();
    const object = wrap(ReadableStream, slots);
    setUpReadable(slots, { mark: 1, size: () => 1, start: noop, ...algorithms });
    return object;
  };

  class ReadableStreamDefaultController {
    constructor(key) {
      guard(key, "ReadableStreamDefaultController");
    }
    get desiredSize() {
      return readableRoom(controllerSlots(this));
    }
    close() {
      const controller = controllerSlots(this);
      if (!readableOpen(controller)) throw new TypeError("the stream is closed or closing");
      closeController(controller);
    }
    enqueue(chunk = undefined) {
      const controller = controllerSlots(this);
      if (!readableOpen(controller)) throw new TypeError("the stream is closed or closing");
      enqueueReadable(controller, chunk);
    }
    error(error = undefined) {
      errorController(controllerSlots(this), error);
    }
  }

  const controllerSlots = (value) =>
    slotsOf(value, ReadableStreamDefaultController, "ReadableStreamDefaultController");

  // The controller of a `type: "bytes"` source: one that takes only views.
  class ReadableByteStreamController {
    constructor(key) {
      guard(key, "ReadableByteStreamController");
    }
    get byobRequest() {
      byteSlots(this);
      return null;
    }
    get desiredSize() {
      return readableRoom(byteSlots(this));
    }
    close() {
      const controller = byteSlots(this);
      if (!readableOpen(controller)) throw new TypeError("the stream is closed or closing");
      closeController(controller);
    }
    enqueue(chunk) {
      const controller = byteSlots(this);
      if (!ArrayBuffer.isView(chunk))
        throw new TypeError("a byte stream takes typed arrays and DataViews");
      if (chunk.byteLength === 0) throw new TypeError("a chunk of a byte stream is not empty");
      if (!readableOpen(controller)) throw new TypeError("the stream is closed or closing");
      enqueueReadable(controller, new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength));
    }
    error(error = undefined) {
      errorController(byteSlots(this), error);
    }
  }

  const byteSlots = (value) =>
    slotsOf(value, ReadableByteStreamController, "ReadableByteStreamController");

  const acquireReader = (stream) => {
    if (stream.reader !== undefined) throw new TypeError("the stream is locked to a reader");
    const reader = { stream, requests: [], closed: deferred() };
    stream.reader = reader;
    if (stream.state === "closed") reader.closed.resolve();
    else if (stream.state === "errored") {
      reader.closed.reject(stream.error);
      handled(reader.closed.promise);
    }
    return reader;
  };

  const releaseReader = (reader) => {
    const { stream } = reader;
    if (stream === undefined) return;
    const error = new TypeError("the reader was released");
    turnDown(reader, "closed", error);
    stream.reader = undefined;
    reader.stream = undefined;
    for (const request of reader.requests.splice(0)) request.error(error);
  };

  const readerSlots = (value) =>
    slotsOf(value, ReadableStreamDefaultReader, "ReadableStreamDefaultReader");

  class ReadableStreamDefaultReader {
    constructor(stream) {
      this[SLOTS] = acquireReader(readableSlots(stream));
    }
    get closed() {
      try {
        return readerSlots(this).closed.promise;
      } catch (error) {
        return Promise.reject(error);
      }
    }
    async cancel(reason = undefined) {
      const { stream } = readerSlots(this);
      if (stream === undefined) throw new TypeError("the reader was released");
      await cancelReadable(stream, reason);
    }
    read() {
      let reader;
      try {
        reader = readerSlots(this);
        if (reader.stream === undefined) throw new TypeError("the reader was released");
      } catch (error) {
        return Promise.reject(error);
      }
      const { promise, resolve, reject } = deferred();
      readFrom(reader, {
        chunk: (value) => resolve({ value, done: false }),
        close: () => resolve({ value: undefined, done: true }),
        error: reject,
      });
      return promise;
    }
    releaseLock() {
      releaseReader(readerSlots(this));
    }
  }

  const ITERATOR = Object.create(Object.getPrototypeOf(async function* () {}.prototype).__proto__);
  Object.assign(ITERATOR, {
    next() {
      return this[SLOTS] ? this[SLOTS].next() : Promise.reject(new TypeError("not an iterator"));
    },
    return(value) {
      return this[SLOTS]
        ? this[SLOTS].return(value)
        : Promise.reject(new TypeError("not an iterator"));
    },
  });

  const iterate = (stream, preventCancel) => {
    const reader = acquireReader(stream);
    let ongoing;
    let finished = false;
    const step = () => {
      if (finished) return Promise.resolve({ value: undefined, done: true });
      const { promise, resolve, reject } = deferred();
      readFrom(reader, {
        chunk: (value) => resolve({ value, done: false }),
        close: () => {
          finished = true;
          releaseReader(reader);
          resolve({ value: undefined, done: true });
        },
        error: (error) => {
          finished = true;
          releaseReader(reader);
          reject(error);
        },
      });
      // A turn later, as the standard's iterators answer.
      return after(promise, (result) => result);
    };
    const end = (value) => {
      if (finished) return Promise.resolve({ value, done: true });
      finished = true;
      if (preventCancel) {
        releaseReader(reader);
        return Promise.resolve({ value, done: true });
      }
      const cancelled = cancelReadable(stream, value);
      releaseReader(reader);
      return after(cancelled, () => ({ value, done: true }));
    };
    const queue = (work) => {
      ongoing = ongoing === undefined ? work() : after(ongoing, work, work);
      return ongoing;
    };
    const iterator = Object.create(ITERATOR);
    iterator[SLOTS] = { next: () => queue(step), return: (value) => queue(() => end(value)) };
    return iterator;
  };

  const teeReadable = (stream, copy) => {
    const reader = acquireReader(stream);
    let reading = false;
    let again = false;
    const left = [false, false];
    const reasons = [undefined, undefined];
    const cancelled = deferred();
    const branches = [];
    const pull = async () => {
      if (reading) {
        again = true;
        return;
      }
      reading = true;
      readFrom(reader, {
        // A microtask later, so that an error of the stream reaches both
        // branches before they see the chunk.
        chunk: (chunk) =>
          later(() => {
            again = false;
            for (const index of [0, 1]) {
              if (!left[index])
                enqueueReadable(branches[index], copy && index === 1 ? chunk.slice() : chunk);
            }
            reading = false;
            if (again) pull();
          }),
        close: () => {
          reading = false;
          for (const index of [0, 1]) if (!left[index]) closeController(branches[index]);
          if (!left[0] || !left[1]) cancelled.resolve();
        },
        error: () => {
          reading = false;
        },
      });
    };
    const branch = (index) =>
      createReadable({
        mark: stream.controller.bytes ? 0 : 1,
        start: (controller) => {
          branches[index] = controller;
        },
        pull,
        cancel: (reason) => {
          left[index] = true;
          reasons[index] = reason;
          if (left[0] && left[1]) cancelled.resolve(cancelReadable(stream, reasons));
          return cancelled.promise;
        },
      });
    const pair = [branch(0), branch(1)];
    after(reader.closed.promise, undefined, (error) => {
      errorController(branches[0], error);
      errorController(branches[1], error);
      if (!left[0] || !left[1]) cancelled.resolve();
    });
    return pair;
  };

  const isObject = (value) =>
    (typeof value === "object" && value !== null) || typeof value === "function";

  const iteratorOf = (iterable) => {
    if (!isObject(iterable)) throw new TypeError("ReadableStream.from takes an iterable");
    const method = iterable[Symbol.asyncIterator] ?? iterable[Symbol.iterator];
    if (typeof method !== "function") throw new TypeError("ReadableStream.from takes an iterable");
    const iterator = Reflect.apply(method, iterable, []);
    if (!isObject(iterator)) throw new TypeError("the iterator is an object");
    return { iterator, next: iterator.next, sync: iterable[Symbol.asyncIterator] == null };
  };

  const asObject = (value) => {
    if (!isObject(value)) throw new TypeError("an iterator's result is an object");
    return value;
  };

  const pipeOptions = (options) => {
    const chosen = dictionary(options, "options");
    // In the standard's order, which a getter can see.
    const preventAbort = Boolean(chosen.preventAbort);
    const preventCancel = Boolean(chosen.preventCancel);
    const preventClose = Boolean(chosen.preventClose);
    const { signal } = chosen;
    if (signal !== undefined && !(signal instanceof AbortSignal))
      throw new TypeError("signal is an AbortSignal");
    return { preventAbort, preventCancel, preventClose, signal };
  };

  const pipe = (source, dest, { preventClose, preventAbort, preventCancel, signal }) => {
    const reader = acquireReader(source);
    const writer = acquireWriter(dest);
    source.disturbed = true;
    const done = deferred();
    let leaving = false;
    let written = Promise.resolve();
    let abort;

    const finish = (failed, error) => {
      releaseWriter(writer);
      releaseReader(reader);
      if (signal !== undefined) signal.removeEventListener("abort", abort);
      if (failed) done.reject(error);
      else done.resolve();
    };
    // The writes that were handed over, and those that follow meanwhile.
    const drained = () => {
      const last = written;
      return after(last, () => (last === written ? undefined : drained()));
    };
    const leave = (action, failed, error) => {
      if (leaving) return;
      leaving = true;
      const act = () => {
        if (action === undefined) return finish(failed, error);
        return after(
          action(),
          () => finish(failed, error),
          (next) => finish(true, next),
        );
      };
      if (dest.state === "writable" && !closingOrClosed(dest)) after(drained(), act);
      else act();
    };

    if (signal !== undefined) {
      abort = () => {
        const { reason } = signal;
        const actions = [];
        if (!preventAbort)
          actions.push(() =>
            dest.state === "writable" ? abortWritable(dest, reason) : Promise.resolve(),
          );
        if (!preventCancel)
          actions.push(() =>
            source.state === "readable" ? cancelReadable(source, reason) : Promise.resolve(),
          );
        leave(() => Promise.all(actions.map((action) => action())), true, reason);
      };
      if (signal.aborted) {
        abort();
        return done.promise;
      }
      signal.addEventListener("abort", abort);
    }

    const sourceErrored = (error) => {
      if (preventAbort) leave(undefined, true, error);
      else leave(() => abortWritable(dest, error), true, error);
    };
    const destErrored = (error) => {
      if (preventCancel) leave(undefined, true, error);
      else leave(() => cancelReadable(source, error), true, error);
    };
    const sourceClosed = () => {
      if (preventClose) leave();
      else leave(() => closeWriterQuietly(writer));
    };

    if (source.state === "errored") sourceErrored(source.error);
    else after(reader.closed.promise, undefined, sourceErrored);
    if (dest.state === "errored") destErrored(dest.error);
    else after(writer.closed.promise, undefined, destErrored);
    if (source.state === "closed") sourceClosed();
    else after(reader.closed.promise, sourceClosed, noop);
    if (closingOrClosed(dest) || dest.state === "closed") {
      const error = new TypeError("the destination is closed or closing");
      if (preventCancel) leave(undefined, true, error);
      else leave(() => cancelReadable(source, error), true, error);
    }

    const step = () => {
      if (leaving) return Promise.resolve(true);
      return after(writer.ready.promise, () => {
        const { promise, resolve, reject } = deferred();
        if (leaving) return true;
        readFrom(reader, {
          // A microtask later, so that a source's enqueue never runs the
          // sink.
          chunk: (chunk) =>
            later(() => {
              written = after(writeTo(writer, chunk), undefined, noop);
              resolve(false);
            }),
          close: () => resolve(true),
          error: reject,
        });
        return promise;
      });
    };
    const run = () => after(step(), (ended) => (ended ? undefined : run()), noop);
    run();
    return done.promise;
  };

  const readableSlots = (value) => slotsOf(value, ReadableStream, "ReadableStream");

  class ReadableStream {
    constructor(source, strategy) {
      if (source === ILLEGAL) return;
      if (source === null) throw new TypeError("a source is an object");
      const underlying = dictionary(source, "a source");
      const { highWaterMark, size } = strategyOf(strategy, "a strategy");
      const type = underlying.type === undefined ? undefined : String(underlying.type);
      if (type !== undefined && type !== "bytes")
        throw new TypeError(`a source's type is "bytes", not ${type}`);
      const bytes = type === "bytes";
      if (bytes && size !== undefined)
        throw new RangeError("the strategy of a byte stream has no size");
      const slots = readableStream();
      this[SLOTS] = slots;
      const start = underlying.start;
      if (start !== undefined && typeof start !== "function")
        throw new TypeError("start is not a function");
      const facade = new (bytes ? ReadableByteStreamController : ReadableStreamDefaultController)(
        ILLEGAL,
      );
      const pull = algorithm(underlying, "pull");
      setUpReadable(slots, {
        bytes,
        mark: waterMark(highWaterMark, bytes ? 0 : 1),
        size: bytes ? byteSize : (size ?? countSize),
        pull: () => pull(facade),
        cancel: algorithm(underlying, "cancel"),
        start: (controller) => {
          facade[SLOTS] = controller;
          return start === undefined ? undefined : Reflect.apply(start, underlying, [facade]);
        },
      });
    }
    static from(iterable) {
      const { iterator, next, sync } = iteratorOf(iterable);
      const settled = async (result) => (sync ? await result : result);
      let controller;
      return createReadable({
        mark: 0,
        start: (made) => {
          controller = made;
        },
        pull: async () => {
          const result = asObject(await Reflect.apply(next, iterator, []));
          if (result.done) closeController(controller);
          else enqueueReadable(controller, await settled(result.value));
        },
        cancel: async (reason) => {
          const method = iterator.return;
          if (method === undefined || method === null) return;
          asObject(await Reflect.apply(method, iterator, [reason]));
        },
      });
    }
    get locked() {
      return readableSlots(this).reader !== undefined;
    }
    async cancel(reason = undefined) {
      const stream = readableSlots(this);
      if (stream.reader !== undefined) throw new TypeError("the stream is locked to a reader");
      await cancelReadable(stream, reason);
    }
    getReader(options = undefined) {
      const stream = readableSlots(this);
      const { mode } = dictionary(options, "options");
      if (mode !== undefined) {
        if (String(mode) !== "byob") throw new TypeError(`${mode} is not a mode of a reader`);
        throw new TypeError("BYOB readers are not supported; read with getReader()");
      }
      const reader = Object.create(ReadableStreamDefaultReader.prototype);
      reader[SLOTS] = acquireReader(stream);
      return reader;
    }
    pipeThrough(transform, options = undefined) {
      const source = readableSlots(this);
      const { readable } = dictionary(transform, "a transform");
      readableSlots(readable);
      const { writable } = transform;
      const dest = writableSlots(writable);
      const chosen = pipeOptions(options);
      if (source.reader !== undefined) throw new TypeError("the stream is locked to a reader");
      if (dest.writer !== undefined) throw new TypeError("the transform is locked to a writer");
      handled(pipe(source, dest, chosen));
      return readable;
    }
    pipeTo(destination, options = undefined) {
      try {
        const source = readableSlots(this);
        const dest = writableSlots(destination);
        const chosen = pipeOptions(options);
        if (source.reader !== undefined) throw new TypeError("the stream is locked to a reader");
        if (dest.writer !== undefined) throw new TypeError("the destination is locked to a writer");
        return pipe(source, dest, chosen);
      } catch (error) {
        return Promise.reject(error);
      }
    }
    tee() {
      const stream = readableSlots(this);
      return teeReadable(stream, stream.controller.bytes);
    }
    values(options = undefined) {
      const stream = readableSlots(this);
      return iterate(stream, Boolean(dictionary(options, "options").preventCancel));
    }
  }
  Object.defineProperty(ReadableStream.prototype, Symbol.asyncIterator, {
    value: ReadableStream.prototype.values,
    writable: true,
    configurable: true,
  });

  // Writable streams

  const CLOSE = Symbol("close");

  const writableStream = () => ({
    state: "writable",
    error: undefined,
    writer: undefined,
    controller: undefined,
    requests: [],
    inFlight: undefined,
    closeRequest: undefined,
    closing: undefined,
    abort: undefined,
    backpressure: false,
  });

  const closingOrClosed = (stream) =>
    stream.closeRequest !== undefined || stream.closing !== undefined;

  const writableRoom = ({ mark, total }) => mark - total;

  const setBackpressure = (stream, backpressure) => {
    const { writer } = stream;
    if (writer !== undefined && backpressure !== stream.backpressure) {
      if (backpressure) writer.ready = deferred();
      else writer.ready.resolve();
    }
    stream.backpressure = backpressure;
  };

  const clearWritable = (controller) => {
    controller.write = undefined;
    controller.close = undefined;
    controller.abort = undefined;
    controller.size = undefined;
  };

  const rejectClosed = (stream) => {
    if (stream.closeRequest !== undefined) {
      stream.closeRequest.reject(stream.error);
      stream.closeRequest = undefined;
    }
    const { writer } = stream;
    if (writer !== undefined) {
      writer.closed.reject(stream.error);
      handled(writer.closed.promise);
    }
  };

  const finishErroring = (stream) => {
    stream.state = "errored";
    const { controller } = stream;
    resetQueue(controller);
    for (const request of stream.requests.splice(0)) request.reject(stream.error);
    const { abort } = stream;
    stream.abort = undefined;
    if (abort === undefined) return rejectClosed(stream);
    if (abort.wasErroring) {
      abort.reject(stream.error);
      return rejectClosed(stream);
    }
    const run = controller.abort;
    clearWritable(controller);
    return after(
      run(abort.reason),
      () => {
        abort.resolve();
        rejectClosed(stream);
      },
      (error) => {
        abort.reject(error);
        rejectClosed(stream);
      },
    );
  };

  const busyWriting = (stream) => stream.inFlight !== undefined || stream.closing !== undefined;

  const startErroring = (stream, reason) => {
    stream.state = "erroring";
    stream.error = reason;
    const { writer, controller } = stream;
    if (writer !== undefined) turnDown(writer, "ready", reason);
    if (!busyWriting(stream) && controller.started) finishErroring(stream);
  };

  const dealWithRejection = (stream, error) => {
    if (stream.state === "writable") startErroring(stream, error);
    else finishErroring(stream);
  };

  const errorIfNeeded = (controller, error) => {
    if (controller.stream.state === "writable") {
      clearWritable(controller);
      startErroring(controller.stream, error);
    }
  };

  const closeSink = (controller) => {
    const { stream } = controller;
    stream.closing = stream.closeRequest;
    stream.closeRequest = undefined;
    dequeue(controller);
    const close = controller.close;
    clearWritable(controller);
    after(
      close(),
      () => {
        stream.closing.resolve();
        stream.closing = undefined;
        if (stream.state === "erroring") {
          stream.error = undefined;
          if (stream.abort !== undefined) {
            stream.abort.resolve();
            stream.abort = undefined;
          }
        }
        stream.state = "closed";
        stream.writer?.closed.resolve();
      },
      (error) => {
        stream.closing.reject(error);
        stream.closing = undefined;
        if (stream.abort !== undefined) {
          stream.abort.reject(error);
          stream.abort = undefined;
        }
        dealWithRejection(stream, error);
      },
    );
  };

  const writeSink = (controller, chunk) => {
    const { stream } = controller;
    stream.inFlight = stream.requests.shift();
    after(
      controller.write(chunk),
      () => {
        stream.inFlight.resolve();
        stream.inFlight = undefined;
        dequeue(controller);
        if (!closingOrClosed(stream) && stream.state === "writable")
          setBackpressure(stream, writableRoom(controller) <= 0);
        advance(controller);
      },
      (error) => {
        if (stream.state === "writable") clearWritable(controller);
        stream.inFlight.reject(error);
        stream.inFlight = undefined;
        dealWithRejection(stream, error);
      },
    );
  };

  const advance = (controller) => {
    const { stream } = controller;
    if (!controller.started || stream.inFlight !== undefined) return;
    if (stream.state === "erroring") {
      finishErroring(stream);
      return;
    }
    if (controller.queue.length === 0) return;
    const { value } = controller.queue[0];
    if (value === CLOSE) closeSink(controller);
    else writeSink(controller, value);
  };

  const abortWritable = (stream, reason) => {
    if (stream.state === "closed" || stream.state === "errored") return Promise.resolve();
    stream.controller.aborter.abort(reason);
    // The signal's listeners may have changed the state.
    if (stream.state === "closed" || stream.state === "errored") return Promise.resolve();
    if (stream.abort !== undefined) return stream.abort.promise;
    const wasErroring = stream.state === "erroring";
    stream.abort = Object.assign(deferred(), { reason, wasErroring });
    const { promise } = stream.abort;
    if (!wasErroring) startErroring(stream, reason);
    return promise;
  };

  const closeWritable = (stream) => {
    if (stream.state === "closed" || stream.state === "errored")
      return Promise.reject(new TypeError("the stream is closed or failed"));
    stream.closeRequest = deferred();
    const { promise } = stream.closeRequest;
    const { writer, controller } = stream;
    if (writer !== undefined && stream.backpressure && stream.state === "writable")
      writer.ready.resolve();
    enqueueSized(controller, CLOSE, 0);
    advance(controller);
    return promise;
  };

  const writeTo = (writer, chunk) => {
    const { stream } = writer;
    const { controller } = stream;
    let size = 1;
    if (controller.size !== undefined) {
      try {
        size = controller.size(chunk);
      } catch (error) {
        errorIfNeeded(controller, error);
      }
    }
    // The size function may have released the writer or changed the stream.
    if (stream !== writer.stream) return rejected(new TypeError("the writer was released"));
    if (stream.state === "errored") return Promise.reject(stream.error);
    if (closingOrClosed(stream) || stream.state === "closed")
      return Promise.reject(new TypeError("the stream is closed or closing"));
    if (stream.state === "erroring") return Promise.reject(stream.error);
    const request = deferred();
    stream.requests.push(request);
    try {
      enqueueSized(controller, chunk, size);
    } catch (error) {
      errorIfNeeded(controller, error);
      return request.promise;
    }
    if (!closingOrClosed(stream) && stream.state === "writable")
      setBackpressure(stream, writableRoom(controller) <= 0);
    advance(controller);
    return request.promise;
  };

  const setUpWritable = (stream, { start, write, close, abort, mark, size }) => {
    const controller = {
      stream,
      queue: [],
      total: 0,
      started: false,
      aborter: new AbortController(),
      mark,
      size,
      write,
      close,
      abort,
    };
    stream.controller = controller;
    setBackpressure(stream, writableRoom(controller) <= 0);
    after(
      resolvedWith(start(controller)),
      () => {
        controller.started = true;
        advance(controller);
      },
      (error) => {
        controller.started = true;
        dealWithRejection(stream, error);
      },
    );
    return controller;
  };

  const acquireWriter = (stream) => {
    if (stream.writer !== undefined) throw new TypeError("the stream is locked to a writer");
    const writer = { stream, ready: deferred(), closed: deferred() };
    stream.writer = writer;
    switch (stream.state) {
      case "writable":
        if (closingOrClosed(stream) || !stream.backpressure) writer.ready.resolve();
        break;
      case "erroring":
        writer.ready.reject(stream.error);
        handled(writer.ready.promise);
        break;
      case "closed":
        writer.ready.resolve();
        writer.closed.resolve();
        break;
      default:
        writer.ready.reject(stream.error);
        handled(writer.ready.promise);
        writer.closed.reject(stream.error);
        handled(writer.closed.promise);
    }
    return writer;
  };

  const releaseWriter = (writer) => {
    const { stream } = writer;
    if (stream === undefined) return;
    const error = new TypeError("the writer was released");
    turnDown(writer, "ready", error);
    turnDown(writer, "closed", error);
    stream.writer = undefined;
    writer.stream = undefined;
  };

  const closeWriterQuietly = ({ stream }) => {
    if (closingOrClosed(stream) || stream.state === "closed") return Promise.resolve();
    if (stream.state === "errored") return Promise.reject(stream.error);
    return closeWritable(stream);
  };

  class WritableStreamDefaultController {
    constructor(key) {
      guard(key, "WritableStreamDefaultController");
    }
    get signal() {
      return sinkSlots(this).aborter.signal;
    }
    error(error = undefined) {
      const controller = sinkSlots(this);
      if (controller.stream.state === "writable") errorIfNeeded(controller, error);
    }
  }

  const sinkSlots = (value) =>
    slotsOf(value, WritableStreamDefaultController, "WritableStreamDefaultController");

  const writerSlots = (value) =>
    slotsOf(value, WritableStreamDefaultWriter, "WritableStreamDefaultWriter");

  const ownedWriter = (value) => {
    const writer = writerSlots(value);
    if (writer.stream === undefined) throw new TypeError("the writer was released");
    return writer;
  };

  class WritableStreamDefaultWriter {
    constructor(stream) {
      this[SLOTS] = acquireWriter(writableSlots(stream));
    }
    get closed() {
      try {
        return writerSlots(this).closed.promise;
      } catch (error) {
        return Promise.reject(error);
      }
    }
    get desiredSize() {
      const { stream } = ownedWriter(this);
      if (stream.state === "errored" || stream.state === "erroring") return null;
      return stream.state === "closed" ? 0 : writableRoom(stream.controller);
    }
    get ready() {
      try {
        return writerSlots(this).ready.promise;
      } catch (error) {
        return Promise.reject(error);
      }
    }
    abort(reason = undefined) {
      try {
        return abortWritable(ownedWriter(this).stream, reason);
      } catch (error) {
        return Promise.reject(error);
      }
    }
    close() {
      try {
        const { stream } = ownedWriter(this);
        if (closingOrClosed(stream)) throw new TypeError("the stream is already closing");
        return closeWritable(stream);
      } catch (error) {
        return Promise.reject(error);
      }
    }
    releaseLock() {
      releaseWriter(writerSlots(this));
    }
    write(chunk = undefined) {
      try {
        return writeTo(ownedWriter(this), chunk);
      } catch (error) {
        return Promise.reject(error);
      }
    }
  }

  const writableSlots = (value) => slotsOf(value, WritableStream, "WritableStream");

  const unlockedWritable = (value) => {
    const stream = writableSlots(value);
    if (stream.writer !== undefined) throw new TypeError("the stream is locked to a writer");
    return stream;
  };

  class WritableStream {
    constructor(sink, strategy) {
      if (sink === ILLEGAL) return;
      if (sink === null) throw new TypeError("a sink is an object");
      const underlying = dictionary(sink, "a sink");
      const { highWaterMark, size } = strategyOf(strategy, "a strategy");
      if (underlying.type !== undefined) throw new RangeError("a sink has no type");
      const slots = writableStream();
      this[SLOTS] = slots;
      const start = underlying.start;
      if (start !== undefined && typeof start !== "function")
        throw new TypeError("start is not a function");
      const facade = new WritableStreamDefaultController(ILLEGAL);
      const write = algorithm(underlying, "write");
      setUpWritable(slots, {
        mark: waterMark(highWaterMark, 1),
        size: size ?? countSize,
        write: (chunk) => write(chunk, facade),
        close: algorithm(underlying, "close"),
        abort: algorithm(underlying, "abort"),
        start: (controller) => {
          facade[SLOTS] = controller;
          return start === undefined ? undefined : Reflect.apply(start, underlying, [facade]);
        },
      });
    }
    get locked() {
      return writableSlots(this).writer !== undefined;
    }
    abort(reason = undefined) {
      try {
        return abortWritable(unlockedWritable(this), reason);
      } catch (error) {
        return Promise.reject(error);
      }
    }
    close() {
      try {
        const stream = unlockedWritable(this);
        if (closingOrClosed(stream)) throw new TypeError("the stream is already closing");
        return closeWritable(stream);
      } catch (error) {
        return Promise.reject(error);
      }
    }
    getWriter() {
      return new WritableStreamDefaultWriter(this);
    }
  }

  // Transform streams

  const setTransformBackpressure = (stream, backpressure) => {
    stream.change?.resolve();
    stream.change = deferred();
    stream.backpressure = backpressure;
  };

  const clearTransform = (controller) => {
    controller.transform = undefined;
    controller.flush = undefined;
    controller.cancel = undefined;
  };

  const unblockWrite = (stream) => {
    if (stream.backpressure) setTransformBackpressure(stream, false);
  };

  const errorTransform = (stream, error) => {
    errorController(stream.readable.controller, error);
    errorWritableSide(stream, error);
  };

  const errorWritableSide = (stream, error) => {
    clearTransform(stream.controller);
    errorIfNeeded(stream.writable.controller, error);
    unblockWrite(stream);
  };

  const enqueueTransform = (controller, chunk) => {
    const { stream } = controller;
    const readable = stream.readable.controller;
    if (!readableOpen(readable)) throw new TypeError("the readable side is closed or closing");
    try {
      enqueueReadable(readable, chunk);
    } catch (error) {
      errorWritableSide(stream, error);
      throw stream.readable.error;
    }
    const backpressure = !wantsPull(readable);
    if (backpressure !== stream.backpressure) setTransformBackpressure(stream, true);
  };

  const performTransform = (controller, chunk) =>
    after(controller.transform(chunk), undefined, (error) => {
      errorTransform(controller.stream, error);
      throw error;
    });

  const transformWrite = (stream, chunk) => {
    const { controller } = stream;
    if (!stream.backpressure) return performTransform(controller, chunk);
    return after(stream.change.promise, () => {
      const { writable } = stream;
      if (writable.state === "erroring") throw writable.error;
      return performTransform(controller, chunk);
    });
  };

  // The end of one side runs `work` once, whichever side asks first.
  const finishTransform = (stream, work, settle) => {
    const { controller } = stream;
    if (controller.finished !== undefined) return controller.finished.promise;
    controller.finished = deferred();
    handled(controller.finished.promise);
    const running = work();
    clearTransform(controller);
    after(
      running,
      () => settle(controller.finished),
      (error) => settle(controller.finished, { error }),
    );
    return controller.finished.promise;
  };

  const transformAbort = (stream, reason) =>
    finishTransform(
      stream,
      () => stream.controller.cancel(reason),
      (finished, failure) => {
        const { readable } = stream;
        if (failure !== undefined) {
          errorController(readable.controller, failure.error);
          finished.reject(failure.error);
        } else if (readable.state === "errored") finished.reject(readable.error);
        else {
          errorController(readable.controller, reason);
          finished.resolve();
        }
      },
    );

  const transformClose = (stream) =>
    finishTransform(
      stream,
      () => stream.controller.flush(),
      (finished, failure) => {
        const { readable } = stream;
        if (failure !== undefined) {
          errorController(readable.controller, failure.error);
          finished.reject(failure.error);
        } else if (readable.state === "errored") finished.reject(readable.error);
        else {
          closeController(readable.controller);
          finished.resolve();
        }
      },
    );

  const transformCancel = (stream, reason) =>
    finishTransform(
      stream,
      () => stream.controller.cancel(reason),
      (finished, failure) => {
        const { writable } = stream;
        if (failure !== undefined) {
          errorIfNeeded(writable.controller, failure.error);
          unblockWrite(stream);
          finished.reject(failure.error);
        } else if (writable.state === "errored") finished.reject(writable.error);
        else {
          errorIfNeeded(writable.controller, reason);
          unblockWrite(stream);
          finished.resolve();
        }
      },
    );

  class TransformStreamDefaultController {
    constructor(key) {
      guard(key, "TransformStreamDefaultController");
    }
    get desiredSize() {
      return readableRoom(transformerSlots(this).stream.readable.controller);
    }
    enqueue(chunk = undefined) {
      enqueueTransform(transformerSlots(this), chunk);
    }
    error(reason = undefined) {
      errorTransform(transformerSlots(this).stream, reason);
    }
    terminate() {
      const { stream } = transformerSlots(this);
      closeController(stream.readable.controller);
      errorWritableSide(stream, new TypeError("the transform was terminated"));
    }
  }

  const transformerSlots = (value) =>
    slotsOf(value, TransformStreamDefaultController, "TransformStreamDefaultController");

  const transformSlots = (value) => slotsOf(value, TransformStream, "TransformStream");

  class TransformStream {
    constructor(transformer, writableStrategy, readableStrategy) {
      if (transformer === null) throw new TypeError("a transformer is an object");
      const underlying = dictionary(transformer, "a transformer");
      const writing = strategyOf(writableStrategy, "a strategy");
      const reading = strategyOf(readableStrategy, "a strategy");
      if (underlying.readableType !== undefined || underlying.writableType !== undefined)
        throw new RangeError("a transformer has no readableType or writableType");
      const readingMark = waterMark(reading.highWaterMark, 0);
      const writingMark = waterMark(writing.highWaterMark, 1);
      const start = underlying.start;
      if (start !== undefined && typeof start !== "function")
        throw new TypeError("start is not a function");

      const facade = new TransformStreamDefaultController(ILLEGAL);
      const controller = { stream: undefined, finished: undefined };
      const transform = algorithm(underlying, "transform", async (chunk) =>
        enqueueTransform(controller, chunk),
      );
      const flush = algorithm(underlying, "flush");
      controller.transform = (chunk) => transform(chunk, facade);
      controller.flush = () => flush(facade);
      controller.cancel = algorithm(underlying, "cancel");

      const started = deferred();
      const stream = { controller, change: undefined, backpressure: undefined };
      controller.stream = stream;
      stream.writable = writableStream();
      setUpWritable(stream.writable, {
        start: () => started.promise,
        write: (chunk) => transformWrite(stream, chunk),
        close: () => transformClose(stream),
        abort: (reason) => transformAbort(stream, reason),
        mark: writingMark,
        size: writing.size ?? countSize,
      });
      stream.readable = readableStream();
      setUpReadable(stream.readable, {
        start: () => started.promise,
        pull: () => {
          setTransformBackpressure(stream, false);
          return stream.change.promise;
        },
        cancel: (reason) => transformCancel(stream, reason),
        mark: readingMark,
        size: reading.size ?? countSize,
      });
      setTransformBackpressure(stream, true);
      stream.sides = {
        readable: wrap(ReadableStream, stream.readable),
        writable: wrap(WritableStream, stream.writable),
      };
      this[SLOTS] = stream;
      facade[SLOTS] = controller;
      started.resolve(start === undefined ? undefined : Reflect.apply(start, underlying, [facade]));
    }
    get readable() {
      return transformSlots(this).sides.readable;
    }
    get writable() {
      return transformSlots(this).sides.writable;
    }
  }

  const classes = {
    ByteLengthQueuingStrategy,
    CountQueuingStrategy,
    ReadableByteStreamController,
    ReadableStream,
    ReadableStreamDefaultController,
    ReadableStreamDefaultReader,
    TransformStream,
    TransformStreamDefaultController,
    WritableStream,
    WritableStreamDefaultController,
    WritableStreamDefaultWriter,
  };
  for (const [name, type] of Object.entries(classes)) {
    Object.defineProperty(type.prototype, Symbol.toStringTag, { value: name, configurable: true });
    for (const key of Object.getOwnPropertyNames(type.prototype)) {
      if (key === "constructor") continue;
      const descriptor = Object.getOwnPropertyDescriptor(type.prototype, key);
      Object.defineProperty(type.prototype, key, { ...descriptor, enumerable: true });
    }
  }

  return {
    classes,
    // Whether a reader has the stream, or it was read or cancelled.
    used: (stream) => {
      const { reader, disturbed } = readableSlots(stream);
      return reader !== undefined || disturbed;
    },
    // Two branches of a stream of bytes that share no buffer.
    teeBytes: (stream) => teeReadable(readableSlots(stream), true),
  };
};
