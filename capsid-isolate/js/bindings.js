// The bindings of a version in a script's `env`: its durables, buckets,
// functions, KMS keys, certificate authorities, ledgers, and sandboxes, and
// the project API. `web` is what `web.js` returned, and `keep` has the running
// invocation end after a promise.
(ops, web, config, keep) => {
  'use strict';

  const {
    AbortController,
    atob,
    btoa,
    bytesOf,
    encodeText,
    exchange,
    failureOf,
    Headers,
    ignored,
    joined,
    MAX_WHOLE_BYTES,
    randomUUID,
    ReadableStream,
    Request,
    requestPath,
    Response,
    TAKE,
    TextDecoder,
    URL,
    URLSearchParams,
    wholeBytes,
  } = web;
  const { values, durables, guest } = config;
  const METHOD_HEADER = durables.methodHeader;

  // Sends a request to the object `key` of class `cls`; the host holds it
  // until the caller's own writes are durable. A streamed body is read first,
  // since the host may have to send it again while the object's shard moves.
  const callObject = async (cls, key, request) => {
    const meta = JSON.stringify({
      method: request.method,
      url: request.url,
      headers: [...request.headers],
    });
    const content = request[TAKE]();
    const bytes = content instanceof ReadableStream ? await wholeBytes(content) : content;
    return exchange(bytes, request, (number, body) => ops.call(number, cls, key, meta, body));
  };

  // A handle on one object: `fetch` sends a request, and any other name
  // calls the object's method of that name with JSON arguments.
  const handle = (cls, key) => {
    const fetch = (input, init) =>
      callObject(
        cls,
        key,
        input instanceof Request
          ? new Request(input, init)
          : new Request(new URL(String(input), 'http://durable/').href, init),
      );
    const methods = new Map();
    return new Proxy(Object.freeze({ fetch }), {
      get(target, name) {
        if (name === 'fetch') return target.fetch;
        // Not a thenable, so awaiting a handle gives the handle.
        if (typeof name !== 'string' || name === 'then') return undefined;
        let method = methods.get(name);
        if (method === undefined) {
          method = async (...args) => {
            const response = await callObject(
              cls,
              key,
              new Request('http://durable/', {
                method: 'POST',
                headers: { [METHOD_HEADER]: name, 'content-type': 'application/json' },
                body: JSON.stringify(args),
              }),
            );
            if (response.status !== 200) {
              throw await failureOf(response, `durable ${cls}/${key}`);
            }
            const text = await response.text();
            return text === '' ? undefined : JSON.parse(text);
          };
          methods.set(name, method);
        }
        return method;
      },
    });
  };

  const bindings = Object.fromEntries(
    Object.entries(durables.bindings).map(([name, cls]) => [
      name,
      Object.freeze({ get: (key) => handle(cls, String(key)) }),
    ]),
  );

  // Buckets, in the shape of R2's binding, over the guest API's bucket routes.

  const METADATA_PREFIX = guest.metadataPrefix;
  const REQUEST_HEADER = guest.requestHeader;
  const OWNER_HEADER = guest.ownerHeader;

  const quoteEtag = (etag) => {
    const text = String(etag);
    return text === '*' || text.startsWith('"') || text.startsWith('W/') ? text : `"${text}"`;
  };

  const conditionHeaders = (onlyIf, headers) => {
    if (onlyIf == null) return;
    if (onlyIf instanceof Headers) {
      for (const name of ['if-match', 'if-none-match']) {
        if (onlyIf.has(name)) headers.set(name, onlyIf.get(name));
      }
      return;
    }
    if (onlyIf.etagMatches !== undefined) headers.set('if-match', quoteEtag(onlyIf.etagMatches));
    if (onlyIf.etagDoesNotMatch !== undefined)
      headers.set('if-none-match', quoteEtag(onlyIf.etagDoesNotMatch));
  };

  const rangeHeader = (range) => {
    if (range == null) return null;
    if (range instanceof Headers) return range.get('range');
    if (range.suffix !== undefined) return `bytes=-${range.suffix}`;
    const offset = range.offset ?? 0;
    if (range.length !== undefined) return `bytes=${offset}-${offset + range.length - 1}`;
    return `bytes=${offset}-`;
  };

  class BucketObject {
    constructor(object, range) {
      const etag = String(object.digest).replace(/^sha256:/, '');
      this.key = object.key;
      this.version = etag;
      this.size = object.bytes;
      this.etag = etag;
      this.httpEtag = `"${etag}"`;
      this.uploaded = new Date(object.written_at);
      this.httpMetadata = Object.freeze({ contentType: object.content_type });
      this.customMetadata = Object.freeze({ ...(object.metadata ?? {}) });
      this.checksums = Object.freeze({ sha256: etag });
      if (range !== undefined) this.range = range;
    }
    writeHttpMetadata(headers) {
      headers.set('content-type', this.httpMetadata.contentType);
    }
  }

  class BucketObjectBody extends BucketObject {
    #response;
    constructor(object, range, response) {
      super(object, range);
      this.#response = response;
    }
    get body() {
      return this.#response.body;
    }
    get bodyUsed() {
      return this.#response.bodyUsed;
    }
    arrayBuffer() {
      return this.#response.arrayBuffer();
    }
    bytes() {
      return this.#response.bytes();
    }
    text() {
      return this.#response.text();
    }
    json() {
      return this.#response.json();
    }
  }

  const bucketBinding = (binding) => {
    const send = (...request) =>
      requestPath((number, meta, body) => ops.bucket(binding, number, meta, body), ...request);
    const keyPath = (route, key) => `/${route}?key=${encodeURIComponent(String(key))}`;

    const failed = (response) => failureOf(response, `bucket ${binding}`);

    const head = async (key) => {
      const response = await send('GET', keyPath('head', key));
      if (response.status === 404) return null;
      if (!response.ok) throw await failed(response);
      return new BucketObject(await response.json());
    };

    const get = async (key, options = {}) => {
      const headers = new Headers();
      conditionHeaders(options.onlyIf, headers);
      const range = rangeHeader(options.range);
      if (range) headers.set('range', range);
      const response = await send('GET', keyPath('objects', key), {
        headers,
        broken: `reading ${key} of bucket ${binding} broke off; it may have been replaced or deleted`,
      });
      if (response.status === 404) return null;
      // A condition that fails gives the object without its body, as R2 does.
      if (response.status === 304 || response.status === 412) return head(key);
      if (!response.ok) throw await failed(response);
      const metadata = {};
      for (const [name, text] of response.headers) {
        if (name.startsWith(METADATA_PREFIX)) metadata[name.slice(METADATA_PREFIX.length)] = text;
      }
      let size = Number(response.headers.get('content-length'));
      let returned;
      const contentRange = response.headers.get('content-range');
      const match = contentRange && /^bytes (\d+)-(\d+)\/(\d+)$/.exec(contentRange);
      if (match) {
        const [offset, end] = [Number(match[1]), Number(match[2])];
        returned = { offset, length: end - offset + 1 };
        size = Number(match[3]);
      }
      const described = {
        key: String(key),
        digest: String(response.headers.get('etag')).replaceAll('"', ''),
        bytes: size,
        content_type: response.headers.get('content-type'),
        metadata,
        written_at: Date.parse(response.headers.get('last-modified')),
      };
      return new BucketObjectBody(described, returned, response);
    };

    const put = async (key, value, options = {}) => {
      const headers = new Headers();
      conditionHeaders(options.onlyIf, headers);
      const http = options.httpMetadata;
      const contentType = http instanceof Headers ? http.get('content-type') : http?.contentType;
      // Set even when the script gives none, so a string is not stored as text.
      headers.set('content-type', contentType || 'application/octet-stream');
      for (const [name, text] of Object.entries(options.customMetadata ?? {})) {
        headers.set(`${METADATA_PREFIX}${name}`, String(text));
      }
      headers.set(REQUEST_HEADER, randomUUID());
      const body = value instanceof Response || value instanceof Request ? value[TAKE]() : value;
      const response = await send('PUT', keyPath('objects', key), {
        headers,
        body: body ?? new Uint8Array(),
      });
      if (response.status === 412) return null;
      if (!response.ok) throw await failed(response);
      return new BucketObject(await response.json());
    };

    const remove = async (keys) => {
      for (const key of Array.isArray(keys) ? keys : [keys]) {
        const response = await send('DELETE', keyPath('objects', key));
        if (!response.ok && response.status !== 404) throw await failed(response);
      }
    };

    const list = async (options = {}) => {
      const query = new URLSearchParams();
      if (options.prefix) query.set('prefix', options.prefix);
      if (options.delimiter) query.set('delimiter', options.delimiter);
      const after = options.cursor || options.startAfter;
      if (after) query.set('after', after);
      if (options.limit !== undefined) query.set('limit', String(options.limit));
      const response = await send('GET', `/list?${query}`);
      if (!response.ok) throw await failed(response);
      const listing = await response.json();
      const truncated = listing.next != null;
      return {
        objects: listing.objects.map((object) => new BucketObject(object)),
        delimitedPrefixes: listing.prefixes ?? [],
        truncated,
        ...(truncated ? { cursor: listing.next } : {}),
      };
    };

    return Object.freeze({ head, get, put, delete: remove, list });
  };

  const bucketBindings = Object.fromEntries(
    guest.buckets.map((binding) => [binding, bucketBinding(binding)]),
  );

  // Requests through the guest API that act as this script: the host names
  // the script on each, and the gateway checks what the script may do.
  const guestCall = (...request) => requestPath(ops.guest, ...request);

  const guestJson = async (method, path, value, what, { headers, signal } = {}) => {
    const response = await guestCall(method, path, {
      signal,
      headers: { 'content-type': 'application/json', ...headers },
      body: value === undefined ? undefined : JSON.stringify(value),
    });
    if (!response.ok) throw await failureOf(response, what);
    return response.status === 204 ? null : response.json();
  };

  const query = (params) => {
    const search = new URLSearchParams();
    for (const [name, value] of Object.entries(params)) {
      if (value !== undefined && value !== null) search.set(name, String(value));
    }
    const text = search.toString();
    return text ? `?${text}` : '';
  };

  // The project API, with the roles granted to this script.
  const api = Object.freeze({
    fetch: async (path, init = {}) => {
      const text = String(path);
      if (!text.startsWith('/v1/'))
        throw new TypeError(`${guest.api}.fetch takes a path under /v1/, not ${text}`);
      const request = new Request(`http://capsid${text}`, init);
      const url = new URL(request.url);
      return guestCall(request.method, `/api/${url.pathname.slice(4)}${url.search}`, {
        headers: request.headers,
        body: request[TAKE](),
        signal: request.signal,
      });
    },
  });

  // How long `exec` waits for a command by default, and how long each poll
  // of a function call waits for its answer.
  const EXEC_WAIT_MS = 30000;
  const CALL_WAIT_MS = 25000;

  // The script's sandboxes, over the guest API's children routes.
  const sandboxes = (binding) => {
    const path = (name) => `/children/${encodeURIComponent(String(name))}`;
    const read = (target) => guestJson('GET', target, undefined, binding);
    // A change carries a request ID, so the gateway answers a retry once.
    const change = (method, target, value, headers = {}) =>
      guestJson(method, target, value, binding, {
        headers: { [REQUEST_HEADER]: randomUUID(), ...headers },
      });
    return Object.freeze({
      // A kind's script names the object that owns the sandbox, which goes
      // once the object is gone.
      create: (name, manifest, { owner } = {}) =>
        change(
          'POST',
          '/children',
          { ...manifest, name: String(name) },
          owner === undefined ? {} : { [OWNER_HEADER]: String(owner) },
        ),
      get: (name, { waitMs } = {}) => read(`${path(name)}${query({ wait_ms: waitMs })}`),
      list: () => read('/children'),
      remove: (name) => change('DELETE', path(name)),
      logs: (name, { offset, waitMs } = {}) =>
        read(`${path(name)}/logs${query({ offset, wait_ms: waitMs })}`),
      // Runs `argv` and waits up to `waitMs` for it to exit; a command still
      // running answers its state, which `command` asks about again.
      exec: (name, argv, { waitMs = EXEC_WAIT_MS } = {}) =>
        change('POST', `${path(name)}/exec${query({ wait_ms: waitMs })}`, {
          argv: argv.map(String),
        }),
      command: (name, request, attempt, { waitMs } = {}) =>
        read(
          `${path(name)}/exec/${encodeURIComponent(request)}${query({ attempt, wait_ms: waitMs })}`,
        ),
    });
  };

  // JSON in a call's payload, which the guest API carries in base64.
  const toBase64 = (bytes) => {
    let text = '';
    for (const byte of bytes) text += String.fromCharCode(byte);
    return btoa(text);
  };
  const fromBase64 = (text) => Uint8Array.from(atob(text ?? ''), (char) => char.charCodeAt(0));

  // A KMS key of the project. The key stays on the leader; each method is
  // one operation there, with data and context as strings or bytes.
  const kmsBinding = (binding, name) => {
    const what = `KMS key ${binding}`;
    const use = (op) => guestJson('POST', `/kms/${encodeURIComponent(name)}`, op, what);
    const context = (options) =>
      options?.context === undefined ? undefined : toBase64(bytesOf(options.context));
    return Object.freeze({
      encrypt: async (plaintext, options) =>
        (
          await use({
            op: 'encrypt',
            plaintext: toBase64(bytesOf(plaintext)),
            context: context(options),
          })
        ).ciphertext,
      decrypt: async (ciphertext, options) =>
        fromBase64(
          (await use({ op: 'decrypt', ciphertext: String(ciphertext), context: context(options) }))
            .plaintext,
        ),
      rewrap: async (ciphertext, options) =>
        (await use({ op: 'rewrap', ciphertext: String(ciphertext), context: context(options) }))
          .ciphertext,
      dataKey: async (options) => {
        const answer = await use({ op: 'data_key', context: context(options) });
        return { plaintext: fromBase64(answer.plaintext), ciphertext: answer.ciphertext };
      },
      sign: async (message) =>
        (await use({ op: 'sign', message: toBase64(bytesOf(message)) })).signature,
      verify: async (message, signature) =>
        (
          await use({
            op: 'verify',
            message: toBase64(bytesOf(message)),
            signature: String(signature),
          })
        ).valid,
      publicKey: async () => {
        const answer = await use({ op: 'public_key' });
        return { publicKey: answer.public_key, version: answer.version };
      },
    });
  };

  // A certificate authority of the project: certificates for DNS names with
  // a new key or for a CSR, and the roots that verify them.
  const caBinding = (binding, name) => {
    const what = `certificate authority ${binding}`;
    const path = (route) => `/ca/${encodeURIComponent(name)}/${route}`;
    return Object.freeze({
      issue: async ({ names, csr, lifetimeSeconds } = {}) => {
        const issued = await guestJson(
          'POST',
          path('issue'),
          { names, csr, lifetime_seconds: lifetimeSeconds },
          what,
        );
        return {
          certificate: issued.certificate,
          key: issued.key ?? null,
          bundle: issued.bundle,
          expiresAt: issued.expires_at,
        };
      },
      bundle: async () => (await guestJson('GET', path('bundle'), undefined, what)).bundle,
    });
  };

  const caBindings = Object.fromEntries(
    Object.entries(guest.ca).map(([binding, name]) => [binding, caBinding(binding, name)]),
  );

  const kmsBindings = Object.fromEntries(
    Object.entries(guest.kms).map(([binding, name]) => [binding, kmsBinding(binding, name)]),
  );

  // Entries travel as frames: each one's length as a big-endian u32, then
  // its bytes.
  const toFrames = (parts) => {
    const bytes = parts.map(bytesOf);
    const framed = new Uint8Array(bytes.reduce((sum, part) => sum + 4 + part.length, 0));
    const view = new DataView(framed.buffer);
    let offset = 0;
    for (const part of bytes) {
      view.setUint32(offset, part.length);
      framed.set(part, offset + 4);
      offset += 4 + part.length;
    }
    return framed;
  };

  const fromFrames = (framed) => {
    const view = new DataView(framed.buffer, framed.byteOffset, framed.byteLength);
    const parts = [];
    for (let offset = 0; offset < framed.length;) {
      const length = view.getUint32(offset);
      parts.push(framed.slice(offset + 4, offset + 4 + length));
      offset += 4 + length;
    }
    return parts;
  };

  // A ledger of the project. The binding keeps no epoch, since every
  // invocation shares it: a write under a claim names the epoch the claim
  // answered.
  const ledgerBinding = (binding) => {
    const what = `ledger ${binding}`;
    const path = (route) => `/ledgers/${encodeURIComponent(binding)}${route}`;
    const write = async (route, params, options = {}) => {
      const headers = { [REQUEST_HEADER]: options.requestId ?? randomUUID() };
      if (options.contentType) headers['content-type'] = options.contentType;
      const response = await guestCall(options.method ?? 'POST', path(route) + query(params), {
        headers,
        body: options.body,
      });
      if (!response.ok) throw await failureOf(response, what);
      return response.json();
    };
    const read = async ({ from = 1, limit, wait } = {}) => {
      const waitMs = wait === undefined ? undefined : Math.round(wait * 1000);
      const response = await guestCall(
        'GET',
        path('/entries') + query({ from, limit, wait_ms: waitMs }),
      );
      if (!response.ok) throw await failureOf(response, what);
      const [head, ...bodies] = fromFrames(new Uint8Array(await response.arrayBuffer()));
      const page = JSON.parse(ops.decode(head, false));
      return {
        next: page.next,
        tail: page.tail,
        snapshot: page.snapshot ?? null,
        entries: page.entries.map((header, index) => ({ ...header, data: bodies[index] })),
      };
    };
    return Object.freeze({
      append: (entries, { epoch, expectNext, requestId } = {}) =>
        write(
          '/entries',
          { epoch, expect_next: expectNext },
          {
            requestId,
            contentType: guest.entriesType,
            body: toFrames(Array.isArray(entries) ? entries : [entries]),
          },
        ),
      read,
      // The entries from `from` on as they are appended; where they were
      // trimmed, the snapshot that holds them comes first.
      follow: async function* ({ from = 1 } = {}) {
        let next = from;
        for (;;) {
          const page = await read({ from: next, wait: 30 });
          if (page.snapshot && page.snapshot.index >= next) yield { snapshot: page.snapshot };
          yield* page.entries;
          next = page.next;
        }
      },
      tail: ({ linearizable } = {}) =>
        guestJson('GET', path('/tail') + query({ linearizable }), undefined, what),
      claim: ({ expectNext, requestId } = {}) =>
        write('/claim', { expect_next: expectNext }, { requestId }),
      release: ({ epoch, requestId }) => write('/release', { epoch }, { requestId }),
      trim: (through, { epoch, requestId } = {}) =>
        write('/trim', { through, epoch }, { requestId }),
      putSnapshot: (index, data, { epoch, requestId } = {}) =>
        write(
          `/snapshots/${index}`,
          { epoch },
          {
            method: 'PUT',
            requestId,
            contentType: 'application/octet-stream',
            body: bytesOf(data),
          },
        ),
      putSnapshotObjects: (index, objects, { epoch, requestId } = {}) =>
        write(
          `/snapshots/${index}`,
          { epoch },
          {
            method: 'PUT',
            requestId,
            contentType: guest.snapshotObjectsType,
            body: JSON.stringify(objects),
          },
        ),
      snapshot: async (index = 'latest') => {
        const response = await guestCall('GET', path(`/snapshots/${index}`));
        if (!response.ok) throw await failureOf(response, what);
        return {
          index: Number(response.headers.get(guest.snapshotIndexHeader)),
          digest: response.headers.get(guest.snapshotDigestHeader),
          objects: (response.headers.get('content-type') ?? '').startsWith(
            guest.snapshotObjectsType,
          ),
          data: new Uint8Array(await response.arrayBuffer()),
        };
      },
      snapshots: () => guestJson('GET', path('/snapshots'), undefined, what),
    });
  };

  const ledgerBindings = Object.fromEntries(
    guest.ledgers.map((binding) => [binding, ledgerBinding(binding)]),
  );

  // A function of the project, called with JSON arguments; its JSON result
  // comes back as a value.
  const functionBinding = (binding, name) => {
    const what = `function ${binding}`;
    const path = (target, route) => `/functions/${encodeURIComponent(target)}/${route}`;
    const parse = (handle) => {
      const [fn, call] = String(handle).split('/');
      if (!fn || !call) throw new TypeError(`${handle} is not a call of ${what}`);
      return [fn, call];
    };
    const submit = async (method, args, stream) => {
      const call = randomUUID();
      const data = toBase64(encodeText(JSON.stringify({ args, kwargs: {}, method })));
      const submitted = await guestJson(
        'POST',
        path(name, 'calls'),
        { calls: [{ id: call, input: { format: 'json', data }, stream }] },
        what,
      );
      return `${submitted.function}/${call}`;
    };
    // The bytes of what a call returned, whose parts come one by one when it
    // is large.
    const payload = async (fn, call, { data, parts = [] }) => {
      if (parts.length === 0) return fromBase64(data);
      const pieces = [];
      let total = 0;
      for (const index of parts.keys()) {
        const part = await guestJson('POST', path(fn, 'result'), { call, index }, what);
        const bytes = fromBase64(part.data);
        total += bytes.length;
        if (total > MAX_WHOLE_BYTES)
          throw new Error(`the result of ${what} is larger than ${MAX_WHOLE_BYTES} bytes`);
        pieces.push(bytes);
      }
      return joined(pieces);
    };
    const settle = async (fn, { call, outcome }) => {
      if (outcome == null) throw new Error(`the result of ${what} expired`);
      const value = outcome.value ?? outcome.error;
      const parsed = async () => {
        const text = ops.decode(await payload(fn, call, value), false);
        return value.format === 'json' ? JSON.parse(text || 'null') : text;
      };
      switch (outcome.kind) {
        case 'returned':
          if (value.format !== 'json') throw new Error(`${what} returned a value that isn't JSON`);
          return parsed();
        case 'raised': {
          const error = await parsed();
          throw new Error(typeof error === 'string' ? error : JSON.stringify(error));
        }
        case 'timed_out':
          throw new Error(`${what} timed out`);
        case 'cancelled':
          throw new Error(`${what} was cancelled`);
        default:
          throw new Error(`${what} failed: ${outcome.reason ?? 'unknown'}`);
      }
    };
    // The answer of a call, waiting up to `waitMs`, or undefined while it runs.
    const result = async (handle, { waitMs = 0 } = {}) => {
      const [fn, call] = parse(handle);
      const answers = await guestJson(
        'POST',
        path(fn, 'answers'),
        { calls: [call], wait_ms: waitMs },
        what,
      );
      const answer = answers.find((item) => item.call === call);
      return answer === undefined ? undefined : { value: await settle(fn, answer) };
    };
    // The values a call yields, as lines of JSON that pages may split. The
    // call is made when the stream is first read, and cancelled with it.
    const stream = (method, args) => {
      const aborter = new AbortController();
      const decoder = new TextDecoder();
      let submitted;
      let position = { offset: 0 };
      let rest = '';
      let ended = false;
      const next = async (controller) => {
        submitted ??= submit(method, args, true);
        const [fn, call] = parse(await submitted);
        for (let yielded = false; !yielded;) {
          const page = await guestJson(
            'POST',
            path(fn, 'stream'),
            { call, ...position, wait_ms: CALL_WAIT_MS },
            what,
            { signal: aborter.signal },
          );
          position = { offset: page.offset, attempt: page.attempt };
          const lines = (rest + decoder.decode(fromBase64(page.data), { stream: true })).split(
            '\n',
          );
          rest = lines.pop();
          for (const line of lines) {
            controller.enqueue(JSON.parse(line));
            yielded = true;
          }
          if (page.ended != null) {
            ended = true;
            // The worker keeps a result until its caller says it has it.
            keep(guestJson('POST', path(fn, 'answers'), { calls: [], received: [call] }, what));
            await settle(fn, page.ended);
            return controller.close();
          }
        }
      };
      const stop = async () => {
        aborter.abort();
        if (submitted === undefined || ended) return;
        ended = true;
        // Nothing runs when the call wasn't taken; the stream has the error.
        const handle = await submitted.catch(ignored);
        if (handle === undefined) return;
        const [fn, call] = parse(handle);
        await guestJson('POST', path(fn, 'cancel'), { calls: [call] }, what);
      };
      return new ReadableStream(
        {
          async pull(controller) {
            try {
              await next(controller);
            } catch (error) {
              keep(stop());
              throw error;
            }
          },
          cancel() {
            keep(stop());
          },
        },
        { highWaterMark: 0 },
      );
    };
    // The ways to call the function, or one method of a class.
    const calls = (method) => ({
      spawn: (...args) => submit(method, args, false),
      stream: (...args) => stream(method, args),
      call: async (...args) => {
        const handle = await submit(method, args, false);
        for (;;) {
          const answer = await result(handle, { waitMs: CALL_WAIT_MS });
          if (answer !== undefined) return answer.value;
        }
      },
    });
    return Object.freeze({
      ...calls(null),
      method: (called) => Object.freeze(calls(String(called))),
      result: async (handle, options) => (await result(handle, options))?.value,
      done: async (handle) => (await result(handle)) !== undefined,
    });
  };

  const functionBindings = Object.fromEntries(
    Object.entries(guest.functions).map(([binding, name]) => [
      binding,
      functionBinding(binding, name),
    ]),
  );

  return Object.freeze({
    ...values,
    ...bindings,
    ...bucketBindings,
    ...functionBindings,
    ...kmsBindings,
    ...caBindings,
    ...ledgerBindings,
    [guest.api]: api,
    ...(guest.sandboxes ? { [guest.sandboxes]: sandboxes(guest.sandboxes) } : {}),
  });
};
