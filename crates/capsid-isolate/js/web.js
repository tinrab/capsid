// The Web APIs a script sees as globals, built on the host's ops. The factory
// takes the factory of `streams.js`, and returns what the other files use,
// which a script that replaces a global doesn't change.
(ops, streams) => {
  'use strict';

  const TAKE = Symbol('take');
  const FORK = Symbol('fork');
  const encodeText = (text) => ops.encode(String(text));

  const define = (name, value) =>
    Object.defineProperty(globalThis, name, {
      value,
      writable: true,
      configurable: true,
      enumerable: false,
    });

  class DOMException extends Error {
    #name;
    constructor(message = '', name = 'Error') {
      super(message);
      this.#name = String(name);
    }
    get name() {
      return this.#name;
    }
  }

  // console

  const inspect = (value, depth = 0, seen = new Set()) => {
    if (typeof value === 'string') return depth === 0 ? value : JSON.stringify(value);
    if (typeof value === 'function') return `[Function ${value.name || 'anonymous'}]`;
    if (typeof value === 'bigint') return `${value}n`;
    if (typeof value === 'symbol') return value.toString();
    if (value === null || typeof value !== 'object') return String(value);
    if (value instanceof Error) return value.stack || `${value.name}: ${value.message}`;
    if (seen.has(value)) return '[Circular]';
    if (depth > 3) return Array.isArray(value) ? '[Array]' : '[Object]';
    seen.add(value);
    try {
      if (Array.isArray(value)) {
        return `[ ${value.map((item) => inspect(item, depth + 1, seen)).join(', ')} ]`;
      }
      if (value instanceof Map) {
        const entries = [...value].map(
          ([key, item]) => `${inspect(key, depth + 1, seen)} => ${inspect(item, depth + 1, seen)}`,
        );
        return `Map(${value.size}) { ${entries.join(', ')} }`;
      }
      if (value instanceof Set) {
        const entries = [...value].map((item) => inspect(item, depth + 1, seen));
        return `Set(${value.size}) { ${entries.join(', ')} }`;
      }
      if (ArrayBuffer.isView(value)) {
        return `${value.constructor.name}(${value.length ?? value.byteLength})`;
      }
      const entries = Object.entries(value).map(
        ([key, item]) => `${key}: ${inspect(item, depth + 1, seen)}`,
      );
      const name =
        value.constructor && value.constructor !== Object ? `${value.constructor.name} ` : '';
      return entries.length === 0 ? `${name}{}` : `${name}{ ${entries.join(', ')} }`;
    } finally {
      seen.delete(value);
    }
  };

  const format = (args) => args.map((arg) => inspect(arg)).join(' ');
  const logger =
    (level) =>
    (...args) =>
      ops.log(level, format(args));
  define(
    'console',
    Object.freeze({
      log: logger('log'),
      info: logger('info'),
      debug: logger('debug'),
      warn: logger('warn'),
      error: logger('error'),
      trace: logger('trace'),
    }),
  );

  const report = (error) => console.error(error);

  // Calls a script's callback, whose exception goes to its log.
  const attempt = (callback, ...args) => {
    try {
      callback(...args);
    } catch (error) {
      report(error);
    }
  };

  // A guest API failure, `{"failure": CATEGORY, "reason": ...}`, as an Error
  // whose `failure` names the category and whose `details` are the other
  // fields. A durable's method that threw answers `{"error": MESSAGE}`,
  // whichever SDK it is written with.
  const failureOf = async (response, what) => {
    const text = await response.text();
    let body = {};
    try {
      body = JSON.parse(text);
    } catch {}
    const reason = [body?.reason, body?.error].find((item) => typeof item === 'string') ?? text;
    const error = new Error(reason.trim() || `${what} answered ${response.status}`);
    const { failure = 'internal', reason: _, ...details } = body ?? {};
    return Object.assign(error, { failure, details });
  };

  // Text and base64

  const viewBytes = (input) => {
    if (input instanceof ArrayBuffer) return new Uint8Array(input);
    if (ArrayBuffer.isView(input)) {
      return new Uint8Array(input.buffer, input.byteOffset, input.byteLength);
    }
    throw new TypeError('expected an ArrayBuffer or a view of one');
  };

  const bytesOf = (value) => (typeof value === 'string' ? encodeText(value) : viewBytes(value));

  class TextEncoder {
    get encoding() {
      return 'utf-8';
    }
    encode(input = '') {
      return encodeText(input);
    }
    encodeInto(source, destination) {
      const bytes = encodeText(source);
      let written = Math.min(bytes.length, destination.length);
      while (written < bytes.length && (bytes[written] & 0xc0) === 0x80) written--;
      destination.set(bytes.subarray(0, written));
      const read =
        written === bytes.length
          ? String(source).length
          : ops.decode(bytes.subarray(0, written), false).length;
      return { read, written };
    }
  }

  // The second bytes that the standard allows after these lead bytes, where
  // it allows fewer than 0x80 to 0xbf.
  const SECOND_BYTES = {
    0xe0: [0xa0, 0xbf],
    0xed: [0x80, 0x9f],
    0xf0: [0x90, 0xbf],
    0xf4: [0x80, 0x8f],
  };

  // How many bytes a character has that begins with `lead`.
  const characterBytes = (lead) => {
    if (lead >= 0xc2 && lead <= 0xdf) return 2;
    if (lead >= 0xe0 && lead <= 0xef) return 3;
    return lead >= 0xf0 && lead <= 0xf4 ? 4 : 1;
  };

  // How many bytes at the end of `bytes` are the start of a character whose
  // rest may still come.
  const unfinished = (bytes) => {
    for (let count = 1; count <= Math.min(3, bytes.length); count++) {
      const at = bytes.length - count;
      const lead = bytes[at];
      if (lead >= 0x80 && lead <= 0xbf) continue;
      if (characterBytes(lead) <= count) return 0;
      const [first, last] = SECOND_BYTES[lead] ?? [0x80, 0xbf];
      return count > 1 && (bytes[at + 1] < first || bytes[at + 1] > last) ? 0 : count;
    }
    return 0;
  };

  const joined = (chunks) => {
    const bytes = new Uint8Array(chunks.reduce((total, chunk) => total + chunk.length, 0));
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    return bytes;
  };

  class TextDecoder {
    #fatal;
    #ignoreBOM;
    // The start of a character, kept between calls with `stream`.
    #left = new Uint8Array();
    #started = false;
    constructor(label = 'utf-8', options = {}) {
      const normalized = String(label).trim().toLowerCase();
      if (!['utf-8', 'utf8', 'unicode-1-1-utf-8'].includes(normalized)) {
        throw new RangeError(`the ${label} encoding is not supported`);
      }
      this.#fatal = Boolean(options.fatal);
      this.#ignoreBOM = Boolean(options.ignoreBOM);
    }
    get encoding() {
      return 'utf-8';
    }
    get fatal() {
      return this.#fatal;
    }
    get ignoreBOM() {
      return this.#ignoreBOM;
    }
    decode(input = new Uint8Array(), options = {}) {
      let bytes = viewBytes(input);
      if (this.#left.length > 0) bytes = joined([this.#left, bytes]);
      const end = options?.stream ? bytes.length - unfinished(bytes) : bytes.length;
      this.#left = bytes.slice(end);
      bytes = bytes.subarray(0, end);
      const marked = bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf;
      if (marked && !this.#started && !this.#ignoreBOM) bytes = bytes.subarray(3);
      this.#started = Boolean(options?.stream) && (this.#started || end > 0);
      return ops.decode(bytes, this.#fatal);
    }
  }

  const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';

  const btoa = (input) => {
    const text = String(input);
    let output = '';
    for (let index = 0; index < text.length; index += 3) {
      const codes = [
        text.charCodeAt(index),
        text.charCodeAt(index + 1),
        text.charCodeAt(index + 2),
      ];
      for (const code of codes) {
        if (code > 0xff) {
          throw new DOMException(
            'the string has characters outside Latin-1',
            'InvalidCharacterError',
          );
        }
      }
      const [a, b, c] = codes;
      output += ALPHABET[a >> 2];
      output += ALPHABET[((a & 3) << 4) | (Number.isNaN(b) ? 0 : b >> 4)];
      output += Number.isNaN(b) ? '=' : ALPHABET[((b & 15) << 2) | (Number.isNaN(c) ? 0 : c >> 6)];
      output += Number.isNaN(c) ? '=' : ALPHABET[c & 63];
    }
    return output;
  };

  const atob = (input) => {
    let text = String(input).replace(/[\t\n\f\r ]/g, '');
    if (text.length % 4 === 0) text = text.replace(/==?$/, '');
    if (text.length % 4 === 1 || /[^A-Za-z0-9+/]/.test(text)) {
      throw new DOMException('the string is not valid base64', 'InvalidCharacterError');
    }
    let output = '';
    let buffer = 0;
    let bits = 0;
    for (const character of text) {
      buffer = (buffer << 6) | ALPHABET.indexOf(character);
      bits += 6;
      if (bits >= 8) {
        bits -= 8;
        output += String.fromCharCode((buffer >> bits) & 0xff);
      }
    }
    return output;
  };

  // Events and aborts

  const STOPPED = Symbol('stopped');

  class Event {
    #type;
    #defaultPrevented = false;
    #cancelable;
    constructor(type, init = {}) {
      this.#type = String(type);
      this.#cancelable = Boolean(init.cancelable);
      this.target = null;
      this.timeStamp = Date.now();
      this[STOPPED] = false;
    }
    get type() {
      return this.#type;
    }
    get defaultPrevented() {
      return this.#defaultPrevented;
    }
    get cancelable() {
      return this.#cancelable;
    }
    preventDefault() {
      if (this.#cancelable) this.#defaultPrevented = true;
    }
    stopPropagation() {}
    stopImmediatePropagation() {
      this[STOPPED] = true;
    }
  }

  class CustomEvent extends Event {
    #detail;
    constructor(type, init = {}) {
      super(type, init);
      this.#detail = init.detail ?? null;
    }
    get detail() {
      return this.#detail;
    }
  }

  class EventTarget {
    #listeners = new Map();
    addEventListener(type, listener, options = {}) {
      if (listener == null) return;
      const list = this.#listeners.get(type) ?? [];
      if (list.some((entry) => entry.listener === listener)) return;
      list.push({ listener, once: typeof options === 'object' && Boolean(options.once) });
      this.#listeners.set(type, list);
    }
    removeEventListener(type, listener) {
      const list = this.#listeners.get(type);
      if (list) {
        this.#listeners.set(
          type,
          list.filter((entry) => entry.listener !== listener),
        );
      }
    }
    dispatchEvent(event) {
      event.target = this;
      for (const entry of [...(this.#listeners.get(event.type) ?? [])]) {
        if (entry.once) this.removeEventListener(event.type, entry.listener);
        try {
          if (typeof entry.listener === 'function') entry.listener.call(this, event);
          else entry.listener.handleEvent(event);
        } catch (error) {
          report(error);
        }
        if (event[STOPPED]) break;
      }
      event[STOPPED] = false;
      return !event.defaultPrevented;
    }
  }

  const ABORT = Symbol('abort');

  class AbortSignal extends EventTarget {
    #aborted = false;
    #reason;
    onabort = null;
    get aborted() {
      return this.#aborted;
    }
    get reason() {
      return this.#reason;
    }
    throwIfAborted() {
      if (this.#aborted) throw this.#reason;
    }
    [ABORT](reason) {
      if (this.#aborted) return;
      this.#aborted = true;
      this.#reason =
        reason === undefined ? new DOMException('the operation was aborted', 'AbortError') : reason;
      const event = new Event('abort');
      if (typeof this.onabort === 'function') this.onabort(event);
      this.dispatchEvent(event);
    }
    static abort(reason) {
      const signal = new AbortSignal();
      signal[ABORT](reason);
      return signal;
    }
    static timeout(milliseconds) {
      const signal = new AbortSignal();
      setTimeout(
        () => signal[ABORT](new DOMException('the operation timed out', 'TimeoutError')),
        milliseconds,
      );
      return signal;
    }
    static any(signals) {
      const signal = new AbortSignal();
      for (const source of signals) {
        if (source.aborted) {
          signal[ABORT](source.reason);
          break;
        }
        source.addEventListener('abort', () => signal[ABORT](source.reason), { once: true });
      }
      return signal;
    }
  }

  class AbortController {
    #signal = new AbortSignal();
    get signal() {
      return this.#signal;
    }
    abort(reason) {
      this.#signal[ABORT](reason);
    }
  }

  // Streams

  const { classes: streamClasses, disturbed, teeBytes } = streams(AbortController, AbortSignal);
  const { ReadableStream, TransformStream } = streamClasses;

  // The stream classes of text have the two ends of a transform, and no
  // controller a script could reach.
  class TextEncoderStream {
    #transform;
    constructor() {
      // The first half of a character whose second half may still come.
      let half = '';
      this.#transform = new TransformStream({
        transform(chunk, controller) {
          let text = half + String(chunk);
          half = /[\uD800-\uDBFF]$/.test(text) ? text.slice(-1) : '';
          if (half !== '') text = text.slice(0, -1);
          if (text !== '') controller.enqueue(encodeText(text));
        },
        flush(controller) {
          if (half !== '') controller.enqueue(encodeText(half));
        },
      });
    }
    get encoding() {
      return 'utf-8';
    }
    get readable() {
      return this.#transform.readable;
    }
    get writable() {
      return this.#transform.writable;
    }
  }

  class TextDecoderStream {
    #decoder;
    #transform;
    constructor(label = 'utf-8', options = {}) {
      const decoder = new TextDecoder(label, options);
      this.#decoder = decoder;
      this.#transform = new TransformStream({
        transform(chunk, controller) {
          const text = decoder.decode(viewBytes(chunk), { stream: true });
          if (text !== '') controller.enqueue(text);
        },
        flush(controller) {
          const text = decoder.decode();
          if (text !== '') controller.enqueue(text);
        },
      });
    }
    get encoding() {
      return this.#decoder.encoding;
    }
    get fatal() {
      return this.#decoder.fatal;
    }
    get ignoreBOM() {
      return this.#decoder.ignoreBOM;
    }
    get readable() {
      return this.#transform.readable;
    }
    get writable() {
      return this.#transform.writable;
    }
  }

  // Timers

  // Each timer waits in at most one `ops.sleep`, which goes by its ID.
  let nextTimer = 1;
  const timers = new Set();

  const setTimeout = (callback, milliseconds = 0, ...args) => {
    const id = nextTimer++;
    ops.sleep(id, Math.max(0, Number(milliseconds) || 0)).then(() => {
      if (timers.delete(id)) attempt(callback, ...args);
    });
    timers.add(id);
    return id;
  };

  const setInterval = (callback, milliseconds = 0, ...args) => {
    const id = nextTimer++;
    const delay = Math.max(1, Number(milliseconds) || 0);
    const tick = () => {
      ops.sleep(id, delay).then(() => {
        if (!timers.has(id)) return;
        attempt(callback, ...args);
        if (timers.has(id)) attempt(tick);
      });
    };
    tick();
    timers.add(id);
    return id;
  };

  const clearTimeout = (id) => {
    if (timers.delete(id)) ops.wake(id);
  };

  // Settles in a later turn of the isolate.
  const nextTurn = () => ops.sleep(nextTimer++, 0);

  const queueMicrotask = (callback) => {
    Promise.resolve().then(() => attempt(callback));
  };

  // structuredClone

  const structuredClone = (value) => {
    const seen = new Map();
    const clone = (item) => {
      if (item === null || typeof item !== 'object') {
        if (typeof item === 'function' || typeof item === 'symbol') {
          throw new DOMException(`${String(item)} could not be cloned`, 'DataCloneError');
        }
        return item;
      }
      if (seen.has(item)) return seen.get(item);
      let copy;
      if (item instanceof Date) copy = new Date(item.getTime());
      else if (item instanceof RegExp) copy = new RegExp(item.source, item.flags);
      else if (item instanceof ArrayBuffer) copy = item.slice(0);
      else if (ArrayBuffer.isView(item)) {
        copy = new item.constructor(
          item.buffer.slice(item.byteOffset, item.byteOffset + item.byteLength),
        );
      } else if (item instanceof Map) {
        copy = new Map();
        seen.set(item, copy);
        for (const [key, entry] of item) copy.set(clone(key), clone(entry));
        return copy;
      } else if (item instanceof Set) {
        copy = new Set();
        seen.set(item, copy);
        for (const entry of item) copy.add(clone(entry));
        return copy;
      } else if (item instanceof Error) {
        copy = new item.constructor(item.message);
      } else if (Array.isArray(item)) {
        copy = [];
        seen.set(item, copy);
        item.forEach((entry, index) => {
          copy[index] = clone(entry);
        });
        return copy;
      } else {
        copy = {};
        seen.set(item, copy);
        for (const key of Object.keys(item)) copy[key] = clone(item[key]);
        return copy;
      }
      seen.set(item, copy);
      return copy;
    };
    return clone(value);
  };

  // crypto

  const INTEGER_ARRAYS = [
    Int8Array,
    Uint8Array,
    Uint8ClampedArray,
    Int16Array,
    Uint16Array,
    Int32Array,
    Uint32Array,
    BigInt64Array,
    BigUint64Array,
  ];

  const getRandomValues = (view) => {
    if (!INTEGER_ARRAYS.some((type) => view instanceof type)) {
      throw new DOMException('getRandomValues takes an integer typed array', 'TypeMismatchError');
    }
    if (view.byteLength > 65536) {
      throw new DOMException('getRandomValues takes at most 65536 bytes', 'QuotaExceededError');
    }
    new Uint8Array(view.buffer, view.byteOffset, view.byteLength).set(ops.random(view.byteLength));
    return view;
  };

  const randomUUID = () => {
    const bytes = ops.random(16);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    const hex = [...bytes].map((byte) => byte.toString(16).padStart(2, '0')).join('');
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  };

  const subtle = Object.freeze({
    digest: async (algorithm, data) => {
      const name = typeof algorithm === 'string' ? algorithm : algorithm?.name;
      return ops.digest(String(name).toUpperCase(), viewBytes(data)).buffer;
    },
  });

  // URL

  const parseUrl = (href, base, component, value) =>
    JSON.parse(ops.url(href, base, component, value));

  const LINK = Symbol('link');

  class URLSearchParams {
    #entries = [];
    #update = null;
    constructor(init = '') {
      if (init instanceof URLSearchParams) this.#entries = [...init];
      else if (typeof init === 'object' && init !== null) {
        const pairs = Symbol.iterator in init ? [...init] : Object.entries(init);
        for (const pair of pairs) {
          if (pair.length !== 2) throw new TypeError('each search parameter is a name and a value');
          this.#entries.push([String(pair[0]), String(pair[1])]);
        }
      } else this.#entries = decodeForm(String(init));
    }
    static [LINK](params, update, search) {
      params.#entries = decodeForm(search);
      params.#update = update;
    }
    #changed() {
      if (this.#update) this.#update(this.toString());
    }
    get size() {
      return this.#entries.length;
    }
    append(name, value) {
      this.#entries.push([String(name), String(value)]);
      this.#changed();
    }
    delete(name, value) {
      this.#entries = this.#entries.filter(
        ([key, entry]) => key !== String(name) || (value !== undefined && entry !== String(value)),
      );
      this.#changed();
    }
    get(name) {
      return this.#entries.find(([key]) => key === String(name))?.[1] ?? null;
    }
    getAll(name) {
      return this.#entries.filter(([key]) => key === String(name)).map(([, value]) => value);
    }
    has(name, value) {
      return this.#entries.some(
        ([key, entry]) => key === String(name) && (value === undefined || entry === String(value)),
      );
    }
    set(name, value) {
      const key = String(name);
      const index = this.#entries.findIndex(([entry]) => entry === key);
      if (index === -1) this.#entries.push([key, String(value)]);
      else {
        this.#entries[index] = [key, String(value)];
        this.#entries = this.#entries.filter(
          ([entry], position) => entry !== key || position === index,
        );
      }
      this.#changed();
    }
    sort() {
      this.#entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      this.#changed();
    }
    forEach(callback, thisArg) {
      for (const [name, value] of this.#entries) callback.call(thisArg, value, name, this);
    }
    *entries() {
      yield* this.#entries.map(([name, value]) => [name, value]);
    }
    *keys() {
      for (const [name] of this.#entries) yield name;
    }
    *values() {
      for (const [, value] of this.#entries) yield value;
    }
    [Symbol.iterator]() {
      return this.entries();
    }
    toString() {
      return this.#entries
        .map(([name, value]) => `${encodeForm(name)}=${encodeForm(value)}`)
        .join('&');
    }
  }

  const decodeForm = (text) => {
    const query = text.startsWith('?') ? text.slice(1) : text;
    const decode = (part) => {
      const spaced = part.replace(/\+/g, ' ');
      try {
        return decodeURIComponent(spaced);
      } catch {
        return spaced;
      }
    };
    return query
      .split('&')
      .filter((part) => part !== '')
      .map((part) => {
        const index = part.indexOf('=');
        return index === -1
          ? [decode(part), '']
          : [decode(part.slice(0, index)), decode(part.slice(index + 1))];
      });
  };

  const encodeForm = (text) =>
    encodeURIComponent(text)
      .replace(/[!'()~]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`)
      .replace(/%20/g, '+');

  class URL {
    #parts;
    #params = null;
    constructor(url, base) {
      this.#parts = parseUrl(String(url), base === undefined ? undefined : String(base));
    }
    static canParse(url, base) {
      try {
        new URL(url, base);
        return true;
      } catch {
        return false;
      }
    }
    static parse(url, base) {
      try {
        return new URL(url, base);
      } catch {
        return null;
      }
    }
    #apply(component, value) {
      this.#parts = parseUrl(this.#parts.href, undefined, component, String(value));
    }
    #set(component, value) {
      this.#apply(component, value);
      this.#link();
    }
    #link() {
      if (this.#params) {
        URLSearchParams[LINK](
          this.#params,
          (search) => this.#apply('search', search),
          this.#parts.search,
        );
      }
    }
    get href() {
      return this.#parts.href;
    }
    set href(value) {
      this.#parts = parseUrl(String(value));
      this.#link();
    }
    get origin() {
      return this.#parts.origin;
    }
    get protocol() {
      return this.#parts.protocol;
    }
    set protocol(value) {
      this.#set('protocol', value);
    }
    get username() {
      return this.#parts.username;
    }
    set username(value) {
      this.#set('username', value);
    }
    get password() {
      return this.#parts.password;
    }
    set password(value) {
      this.#set('password', value);
    }
    get host() {
      return this.#parts.host;
    }
    set host(value) {
      this.#set('host', value);
    }
    get hostname() {
      return this.#parts.hostname;
    }
    set hostname(value) {
      this.#set('hostname', value);
    }
    get port() {
      return this.#parts.port;
    }
    set port(value) {
      this.#set('port', value);
    }
    get pathname() {
      return this.#parts.pathname;
    }
    set pathname(value) {
      this.#set('pathname', value);
    }
    get search() {
      return this.#parts.search;
    }
    set search(value) {
      this.#set('search', value);
    }
    get hash() {
      return this.#parts.hash;
    }
    set hash(value) {
      this.#set('hash', value);
    }
    get searchParams() {
      if (!this.#params) {
        this.#params = new URLSearchParams();
        this.#link();
      }
      return this.#params;
    }
    toString() {
      return this.href;
    }
    toJSON() {
      return this.href;
    }
  }

  // Headers, Request, and Response

  const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

  const headerName = (name) => {
    const text = String(name);
    if (!TOKEN.test(text)) throw new TypeError(`${text} is not a valid header name`);
    return text.toLowerCase();
  };

  const headerValue = (value) => {
    const text = String(value).replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, '');
    if (/[\0\r\n]/.test(text)) throw new TypeError('a header value cannot hold NUL, CR, or LF');
    return text;
  };

  class Headers {
    #map = new Map();
    constructor(init) {
      if (init == null) return;
      if (init instanceof Headers) {
        for (const [name, value] of init) this.append(name, value);
      } else if (typeof init === 'object' && Symbol.iterator in init) {
        for (const pair of init) {
          const entry = [...pair];
          if (entry.length !== 2) throw new TypeError('each header is a name and a value');
          this.append(entry[0], entry[1]);
        }
      } else if (typeof init === 'object') {
        for (const [name, value] of Object.entries(init)) this.append(name, value);
      } else throw new TypeError('headers are an object or a list of pairs');
    }
    append(name, value) {
      const key = headerName(name);
      const list = this.#map.get(key);
      if (list) list.push(headerValue(value));
      else this.#map.set(key, [headerValue(value)]);
    }
    delete(name) {
      this.#map.delete(headerName(name));
    }
    get(name) {
      const list = this.#map.get(headerName(name));
      return list ? list.join(', ') : null;
    }
    getSetCookie() {
      return [...(this.#map.get('set-cookie') ?? [])];
    }
    has(name) {
      return this.#map.has(headerName(name));
    }
    set(name, value) {
      this.#map.set(headerName(name), [headerValue(value)]);
    }
    forEach(callback, thisArg) {
      for (const [name, value] of this) callback.call(thisArg, value, name, this);
    }
    *entries() {
      for (const name of [...this.#map.keys()].sort()) {
        if (name === 'set-cookie') for (const value of this.#map.get(name)) yield [name, value];
        else yield [name, this.get(name)];
      }
    }
    *keys() {
      for (const [name] of this.entries()) yield name;
    }
    *values() {
      for (const [, value] of this.entries()) yield value;
    }
    [Symbol.iterator]() {
      return this.entries();
    }
  }

  // What a body is made of: bytes, a stream, or null.
  const contentOf = (body, headers) => {
    if (body == null) return null;
    if (body instanceof ReadableStream) {
      if (body.locked || disturbed(body)) {
        throw new TypeError('the stream is locked or was already read');
      }
      return body;
    }
    const contentType = (type) => {
      if (!headers.has('content-type')) headers.set('content-type', type);
    };
    if (typeof body === 'string') {
      contentType('text/plain;charset=UTF-8');
      return encodeText(body);
    }
    if (body instanceof URLSearchParams) {
      contentType('application/x-www-form-urlencoded;charset=UTF-8');
      return encodeText(body.toString());
    }
    if (body instanceof ArrayBuffer) return new Uint8Array(body.slice(0));
    if (ArrayBuffer.isView(body)) {
      return new Uint8Array(body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength));
    }
    contentType('text/plain;charset=UTF-8');
    return encodeText(String(body));
  };

  // The most that `text` and the like read of a stream.
  const MAX_WHOLE_BYTES = 32 * 1024 * 1024;

  const pieceBytes = (piece) => {
    if (piece instanceof ArrayBuffer || ArrayBuffer.isView(piece)) return viewBytes(piece);
    throw new TypeError(
      "a body's stream gives bytes; pipe one of strings through a TextEncoderStream",
    );
  };

  const wholeBytes = async (stream) => {
    const pieces = [];
    let total = 0;
    for await (const piece of stream) {
      const bytes = pieceBytes(piece);
      total += bytes.length;
      if (total > MAX_WHOLE_BYTES) {
        throw new TypeError(
          `the body is larger than ${MAX_WHOLE_BYTES} bytes; read it as a stream`,
        );
      }
      pieces.push(bytes);
    }
    return pieces.length === 1 ? pieces[0] : joined(pieces);
  };

  // Holds bytes or a stream. Bytes stay bytes unless something reads the
  // stream that `body` makes of them.
  class Body {
    #bytes = null;
    #stream = null;
    #used = false;
    constructor(content) {
      if (content instanceof ReadableStream) this.#stream = content;
      else this.#bytes = content;
    }
    get body() {
      if (this.#stream === null && this.#bytes !== null) {
        const bytes = this.#bytes;
        this.#stream = new ReadableStream({
          start(controller) {
            if (bytes.length > 0) controller.enqueue(bytes.slice());
            controller.close();
          },
        });
        if (this.#used) this.#stream.cancel();
      }
      return this.#stream;
    }
    get bodyUsed() {
      return this.#used || (this.#stream !== null && disturbed(this.#stream));
    }
    // The bytes or the stream, for whatever sends or copies the body.
    [TAKE]() {
      if (this.bodyUsed || this.#stream?.locked) throw new TypeError('the body was already read');
      return this.#bytes ?? this.#stream;
    }
    // The same content for another body.
    [FORK]() {
      const content = this[TAKE]();
      if (!(content instanceof ReadableStream)) return content;
      const [kept, copy] = teeBytes(content);
      this.#stream = kept;
      return copy;
    }
    async #consume() {
      const content = this[TAKE]();
      this.#used = content !== null;
      if (content instanceof ReadableStream) return wholeBytes(content);
      return content ?? new Uint8Array();
    }
    async arrayBuffer() {
      const bytes = await this.#consume();
      return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
    }
    async bytes() {
      return new Uint8Array(await this.arrayBuffer());
    }
    async text() {
      return ops.decode(await this.#consume(), false);
    }
    async json() {
      return JSON.parse(await this.text());
    }
    async formData() {
      throw new TypeError('formData is not supported');
    }
    async blob() {
      throw new TypeError('blob is not supported');
    }
  }

  const METHODS = ['DELETE', 'GET', 'HEAD', 'OPTIONS', 'POST', 'PUT', 'PATCH'];

  class Request extends Body {
    #url;
    #method;
    #headers;
    #signal;
    #redirect;
    constructor(input, init = {}) {
      let url;
      let method = 'GET';
      let headers;
      let content = null;
      let signal;
      let redirect = 'follow';
      if (input instanceof Request) {
        url = input.url;
        method = input.method;
        headers = new Headers(input.headers);
        if (init.body == null) content = input[TAKE]();
        signal = input.signal;
        redirect = input.redirect;
      } else {
        url = new URL(String(input)).href;
      }
      if (init.method !== undefined) {
        const upper = String(init.method).toUpperCase();
        method = METHODS.includes(upper) ? upper : String(init.method);
        if (!TOKEN.test(method)) throw new TypeError(`${method} is not a valid method`);
      }
      if (init.headers !== undefined) headers = new Headers(init.headers);
      headers ??= new Headers();
      if (init.body !== undefined) content = contentOf(init.body, headers);
      if (content !== null && (method === 'GET' || method === 'HEAD')) {
        throw new TypeError(`a ${method} request cannot have a body`);
      }
      if (init.redirect !== undefined) redirect = String(init.redirect);
      super(content);
      this.#url = url;
      this.#method = method;
      this.#headers = headers;
      this.#signal = init.signal ?? signal ?? new AbortController().signal;
      this.#redirect = redirect;
    }
    get url() {
      return this.#url;
    }
    get method() {
      return this.#method;
    }
    get headers() {
      return this.#headers;
    }
    get signal() {
      return this.#signal;
    }
    get redirect() {
      return this.#redirect;
    }
    clone() {
      const content = this[FORK]();
      return content === null ? new Request(this) : new Request(this, { body: content });
    }
  }

  const NULL_BODY = [101, 204, 205, 304];
  const RESPONSE = Symbol('response');

  class Response extends Body {
    #status;
    #statusText;
    #headers;
    #type = 'default';
    #url = '';
    #redirected = false;
    constructor(body = null, init = {}) {
      const status = init.status ?? 200;
      if (!Number.isInteger(status) || status < 200 || status > 599) {
        throw new RangeError(`${status} is not a response status`);
      }
      const headers = new Headers(init.headers);
      const content = contentOf(body, headers);
      if (content !== null && NULL_BODY.includes(status)) {
        throw new TypeError(`a ${status} response cannot have a body`);
      }
      super(content);
      this.#status = status;
      this.#statusText = String(init.statusText ?? '');
      this.#headers = headers;
    }
    [RESPONSE](type, url, redirected, status) {
      this.#type = type;
      this.#url = url;
      this.#redirected = redirected;
      if (status !== undefined) this.#status = status;
      return this;
    }
    get status() {
      return this.#status;
    }
    get statusText() {
      return this.#statusText;
    }
    get ok() {
      return this.#status >= 200 && this.#status < 300;
    }
    get headers() {
      return this.#headers;
    }
    get type() {
      return this.#type;
    }
    get url() {
      return this.#url;
    }
    get redirected() {
      return this.#redirected;
    }
    clone() {
      const copy = new Response(this[FORK](), {
        status: this.#status,
        statusText: this.#statusText,
        headers: this.#headers,
      });
      return copy[RESPONSE](this.#type, this.#url, this.#redirected);
    }
    static json(data, init = {}) {
      const headers = new Headers(init.headers);
      if (!headers.has('content-type')) headers.set('content-type', 'application/json');
      return new Response(JSON.stringify(data), { ...init, headers });
    }
    static redirect(url, status = 302) {
      if (![301, 302, 303, 307, 308].includes(status)) {
        throw new RangeError(`${status} is not a redirect status`);
      }
      return new Response(null, { status, headers: { location: new URL(url).href } });
    }
    static error() {
      return new Response(null, { status: 200 })[RESPONSE]('error', '', false, 0);
    }
  }

  const noop = () => {};

  // The stream of a body the host reads, by its number, until `signal` aborts.
  // `broken` begins the message when it breaks off.
  const sourceStream = (number, signal, broken) => {
    let abort;
    const ended = () => signal?.removeEventListener('abort', abort);
    return new ReadableStream(
      {
        start(controller) {
          abort = () => {
            ops.cancel(number);
            controller.error(signal.reason);
          };
          signal?.addEventListener('abort', abort);
        },
        async pull(controller) {
          let piece;
          try {
            piece = await ops.read(number);
          } catch (error) {
            ended();
            throw broken === undefined ? error : new Error(`${broken}: ${error.message}`);
          }
          if (piece !== null) return controller.enqueue(piece);
          ended();
          controller.close();
        },
        cancel() {
          ended();
          ops.cancel(number);
        },
      },
      { highWaterMark: 0 },
    );
  };

  // Writes what `reader` gives into an outlet, each piece once the one before
  // it was taken. Returns true at the end, or false when whoever read the body
  // left before it. When the stream fails, breaks the outlet's body off and
  // throws the stream's error.
  const pour = async (reader, number) => {
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        const bytes = pieceBytes(value);
        if (bytes.length > 0) await ops.write(number, bytes);
      }
      await ops.close(number);
      return true;
    } catch (error) {
      const left = ops.abandon(number);
      await reader.cancel(error).catch(noop);
      if (left) return false;
      throw error;
    }
  };

  // Calls `send` with a body as the ops take it: bytes, or the number of an
  // outlet that the stream is poured into meanwhile. When the stream fails,
  // its error is why the request fails.
  const sending = async (content, send) => {
    if (!(content instanceof ReadableStream)) return send(content);
    const number = ops.open();
    let failed;
    pour(content.getReader(), number).catch((error) => {
      failed = { error };
    });
    try {
      return await send(number);
    } catch (error) {
      throw failed === undefined ? error : failed.error;
    }
  };

  // Makes a request of the host through `op`, which takes the request's
  // number and its body, until `signal` aborts. `broken` is that of
  // `sourceStream`.
  const exchange = async (content, { signal, broken }, op) => {
    signal?.throwIfAborted();
    const number = ops.task();
    const abort = () => ops.cancel(number);
    signal?.addEventListener('abort', abort);
    try {
      const [answer, body] = await sending(content, (sent) => op(number, sent));
      signal?.throwIfAborted();
      return received(answer, body === true ? sourceStream(number, signal, broken) : body);
    } catch (error) {
      signal?.throwIfAborted();
      throw error;
    } finally {
      signal?.removeEventListener('abort', abort);
    }
  };

  // A request that `op` sends to a path of the guest API, as the script.
  const requestPath = async (op, method, path, init = {}) => {
    const headers = new Headers(init.headers);
    const content = contentOf(init.body, headers);
    const meta = JSON.stringify({ method, url: path, headers: [...headers] });
    return exchange(content, init, (number, body) => op(number, meta, body));
  };

  // The Response for what an op answered: its fields as JSON, and its body.
  const received = (answer, content) => {
    const parsed = JSON.parse(answer);
    const empty = NULL_BODY.includes(parsed.status);
    if (empty && content instanceof ReadableStream) content.cancel();
    const response = new Response(empty ? null : content, {
      status: parsed.status < 200 ? 200 : parsed.status,
      statusText: parsed.statusText,
      headers: parsed.headers,
    });
    return response[RESPONSE]('basic', parsed.url, parsed.redirected, parsed.status);
  };

  const USER_AGENT = 'Capsid';

  const fetch = async (input, init) => {
    const request = new Request(input, init);
    const headers = new Headers(request.headers);
    if (!headers.has('user-agent')) headers.set('user-agent', USER_AGENT);
    const meta = JSON.stringify({
      method: request.method,
      url: request.url,
      headers: [...headers],
      redirect: request.redirect,
    });
    return exchange(request[TAKE](), request, (number, body) => ops.fetch(number, meta, body));
  };

  const start = Date.now();
  const performance = Object.freeze({
    timeOrigin: start,
    now: () => Date.now() - start,
  });

  for (const [name, value] of Object.entries({
    DOMException,
    TextEncoder,
    TextDecoder,
    ...streamClasses,
    TextEncoderStream,
    TextDecoderStream,
    atob,
    btoa,
    Event,
    CustomEvent,
    EventTarget,
    AbortSignal,
    AbortController,
    setTimeout,
    setInterval,
    clearTimeout,
    clearInterval: clearTimeout,
    queueMicrotask,
    structuredClone,
    URL,
    URLSearchParams,
    Headers,
    Request,
    Response,
    fetch,
    performance,
    navigator: Object.freeze({ userAgent: USER_AGENT }),
    crypto: Object.freeze({ getRandomValues, randomUUID, subtle }),
  })) {
    define(name, value);
  }
  define('self', globalThis);

  const describe = (error) =>
    error instanceof Error
      ? error.stack || `${error.name}: ${error.message}`
      : `Uncaught ${inspect(error)}`;

  return Object.freeze({
    AbortController,
    atob,
    btoa,
    bytesOf,
    describe,
    DOMException,
    encodeText,
    exchange,
    failureOf,
    Headers,
    joined,
    MAX_WHOLE_BYTES,
    nextTurn,
    noop,
    pour,
    randomUUID,
    ReadableStream,
    report,
    Request,
    requestPath,
    RESPONSE,
    Response,
    sourceStream,
    TAKE,
    TextDecoder,
    URL,
    URLSearchParams,
    wholeBytes,
  });
};
