// The Web APIs a script sees, built on the host's ops. Evaluated once per
// isolate, it returns the function that runs one invocation. `streams` is the
// factory of `streams.js`.
(ops, streams, values, durables, guest) => {
  "use strict";

  const TAKE = Symbol("take");
  const FORK = Symbol("fork");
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
    constructor(message = "", name = "Error") {
      super(message);
      this.#name = String(name);
    }
    get name() {
      return this.#name;
    }
  }

  // console

  const inspect = (value, depth = 0, seen = new Set()) => {
    if (typeof value === "string") return depth === 0 ? value : JSON.stringify(value);
    if (typeof value === "function") return `[Function ${value.name || "anonymous"}]`;
    if (typeof value === "bigint") return `${value}n`;
    if (typeof value === "symbol") return value.toString();
    if (value === null || typeof value !== "object") return String(value);
    if (value instanceof Error) return value.stack || `${value.name}: ${value.message}`;
    if (seen.has(value)) return "[Circular]";
    if (depth > 3) return Array.isArray(value) ? "[Array]" : "[Object]";
    seen.add(value);
    try {
      if (Array.isArray(value)) {
        return `[ ${value.map((item) => inspect(item, depth + 1, seen)).join(", ")} ]`;
      }
      if (value instanceof Map) {
        const entries = [...value].map(
          ([key, item]) => `${inspect(key, depth + 1, seen)} => ${inspect(item, depth + 1, seen)}`,
        );
        return `Map(${value.size}) { ${entries.join(", ")} }`;
      }
      if (value instanceof Set) {
        const entries = [...value].map((item) => inspect(item, depth + 1, seen));
        return `Set(${value.size}) { ${entries.join(", ")} }`;
      }
      if (ArrayBuffer.isView(value))
        return `${value.constructor.name}(${value.length ?? value.byteLength})`;
      const entries = Object.entries(value).map(
        ([key, item]) => `${key}: ${inspect(item, depth + 1, seen)}`,
      );
      const name =
        value.constructor && value.constructor !== Object ? `${value.constructor.name} ` : "";
      return entries.length === 0 ? `${name}{}` : `${name}{ ${entries.join(", ")} }`;
    } finally {
      seen.delete(value);
    }
  };

  const format = (args) => args.map((arg) => inspect(arg)).join(" ");
  const logger =
    (level) =>
    (...args) =>
      ops.log(level, format(args));
  define(
    "console",
    Object.freeze({
      log: logger("log"),
      info: logger("info"),
      debug: logger("debug"),
      warn: logger("warn"),
      error: logger("error"),
      trace: logger("trace"),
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
  // whose `failure` names the category. A durable's method that threw answers
  // `{"error": MESSAGE}`, whichever SDK it is written with.
  const failureOf = async (response, what) => {
    const text = await response.text();
    let body = {};
    try {
      body = JSON.parse(text);
    } catch {}
    const reason = [body?.reason, body?.error].find((item) => typeof item === "string") ?? text;
    const error = new Error(reason.trim() || `${what} answered ${response.status}`);
    error.failure = body?.failure ?? "internal";
    return error;
  };

  // Text and base64

  const viewBytes = (input) => {
    if (input instanceof ArrayBuffer) return new Uint8Array(input);
    if (ArrayBuffer.isView(input))
      return new Uint8Array(input.buffer, input.byteOffset, input.byteLength);
    throw new TypeError("expected an ArrayBuffer or a view of one");
  };

  class TextEncoder {
    get encoding() {
      return "utf-8";
    }
    encode(input = "") {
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
    constructor(label = "utf-8", options = {}) {
      const normalized = String(label).trim().toLowerCase();
      if (!["utf-8", "utf8", "unicode-1-1-utf-8"].includes(normalized)) {
        throw new RangeError(`the ${label} encoding is not supported`);
      }
      this.#fatal = Boolean(options.fatal);
      this.#ignoreBOM = Boolean(options.ignoreBOM);
    }
    get encoding() {
      return "utf-8";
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

  const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

  const btoa = (input) => {
    const text = String(input);
    let output = "";
    for (let index = 0; index < text.length; index += 3) {
      const codes = [
        text.charCodeAt(index),
        text.charCodeAt(index + 1),
        text.charCodeAt(index + 2),
      ];
      for (const code of codes) {
        if (code > 0xff)
          throw new DOMException(
            "the string has characters outside Latin-1",
            "InvalidCharacterError",
          );
      }
      const [a, b, c] = codes;
      output += ALPHABET[a >> 2];
      output += ALPHABET[((a & 3) << 4) | (Number.isNaN(b) ? 0 : b >> 4)];
      output += Number.isNaN(b) ? "=" : ALPHABET[((b & 15) << 2) | (Number.isNaN(c) ? 0 : c >> 6)];
      output += Number.isNaN(c) ? "=" : ALPHABET[c & 63];
    }
    return output;
  };

  const atob = (input) => {
    let text = String(input).replace(/[\t\n\f\r ]/g, "");
    if (text.length % 4 === 0) text = text.replace(/==?$/, "");
    if (text.length % 4 === 1 || /[^A-Za-z0-9+/]/.test(text)) {
      throw new DOMException("the string is not valid base64", "InvalidCharacterError");
    }
    let output = "";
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

  class Event {
    #type;
    #defaultPrevented = false;
    #cancelable;
    constructor(type, init = {}) {
      this.#type = String(type);
      this.#cancelable = Boolean(init.cancelable);
      this.target = null;
      this.timeStamp = Date.now();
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
    stopImmediatePropagation() {}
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
      list.push({ listener, once: typeof options === "object" && Boolean(options.once) });
      this.#listeners.set(type, list);
    }
    removeEventListener(type, listener) {
      const list = this.#listeners.get(type);
      if (list)
        this.#listeners.set(
          type,
          list.filter((entry) => entry.listener !== listener),
        );
    }
    dispatchEvent(event) {
      event.target = this;
      for (const entry of [...(this.#listeners.get(event.type) ?? [])]) {
        if (entry.once) this.removeEventListener(event.type, entry.listener);
        try {
          if (typeof entry.listener === "function") entry.listener.call(this, event);
          else entry.listener.handleEvent(event);
        } catch (error) {
          report(error);
        }
      }
      return !event.defaultPrevented;
    }
  }

  const ABORT = Symbol("abort");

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
        reason === undefined ? new DOMException("the operation was aborted", "AbortError") : reason;
      const event = new Event("abort");
      if (typeof this.onabort === "function") this.onabort(event);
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
        () => signal[ABORT](new DOMException("the operation timed out", "TimeoutError")),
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
        source.addEventListener("abort", () => signal[ABORT](source.reason), { once: true });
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
      let half = "";
      this.#transform = new TransformStream({
        transform(chunk, controller) {
          let text = half + String(chunk);
          half = /[\uD800-\uDBFF]$/.test(text) ? text.slice(-1) : "";
          if (half !== "") text = text.slice(0, -1);
          if (text !== "") controller.enqueue(encodeText(text));
        },
        flush(controller) {
          if (half !== "") controller.enqueue(encodeText(half));
        },
      });
    }
    get encoding() {
      return "utf-8";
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
    constructor(label = "utf-8", options = {}) {
      const decoder = new TextDecoder(label, options);
      this.#decoder = decoder;
      this.#transform = new TransformStream({
        transform(chunk, controller) {
          const text = decoder.decode(viewBytes(chunk), { stream: true });
          if (text !== "") controller.enqueue(text);
        },
        flush(controller) {
          const text = decoder.decode();
          if (text !== "") controller.enqueue(text);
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

  const queueMicrotask = (callback) => {
    Promise.resolve().then(() => attempt(callback));
  };

  // structuredClone

  const structuredClone = (value) => {
    const seen = new Map();
    const clone = (item) => {
      if (item === null || typeof item !== "object") {
        if (typeof item === "function" || typeof item === "symbol") {
          throw new DOMException(`${String(item)} could not be cloned`, "DataCloneError");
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
      throw new DOMException("getRandomValues takes an integer typed array", "TypeMismatchError");
    }
    if (view.byteLength > 65536) {
      throw new DOMException("getRandomValues takes at most 65536 bytes", "QuotaExceededError");
    }
    new Uint8Array(view.buffer, view.byteOffset, view.byteLength).set(ops.random(view.byteLength));
    return view;
  };

  const randomUUID = () => {
    const bytes = ops.random(16);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    const hex = [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  };

  const subtle = Object.freeze({
    digest: async (algorithm, data) => {
      const name = typeof algorithm === "string" ? algorithm : algorithm?.name;
      return ops.digest(String(name).toUpperCase(), viewBytes(data)).buffer;
    },
  });

  // URL

  const parseUrl = (href, base, component, value) =>
    JSON.parse(ops.url(href, base, component, value));

  const LINK = Symbol("link");

  class URLSearchParams {
    #entries = [];
    #update = null;
    constructor(init = "") {
      if (init instanceof URLSearchParams) this.#entries = [...init];
      else if (typeof init === "object" && init !== null) {
        const pairs = Symbol.iterator in init ? [...init] : Object.entries(init);
        for (const pair of pairs) {
          if (pair.length !== 2) throw new TypeError("each search parameter is a name and a value");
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
        .join("&");
    }
  }

  const decodeForm = (text) => {
    const query = text.startsWith("?") ? text.slice(1) : text;
    const decode = (part) => {
      const spaced = part.replace(/\+/g, " ");
      try {
        return decodeURIComponent(spaced);
      } catch {
        return spaced;
      }
    };
    return query
      .split("&")
      .filter((part) => part !== "")
      .map((part) => {
        const index = part.indexOf("=");
        return index === -1
          ? [decode(part), ""]
          : [decode(part.slice(0, index)), decode(part.slice(index + 1))];
      });
  };

  const encodeForm = (text) =>
    encodeURIComponent(text)
      .replace(/[!'()~]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`)
      .replace(/%20/g, "+");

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
          (search) => this.#apply("search", search),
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
      this.#set("protocol", value);
    }
    get username() {
      return this.#parts.username;
    }
    set username(value) {
      this.#set("username", value);
    }
    get password() {
      return this.#parts.password;
    }
    set password(value) {
      this.#set("password", value);
    }
    get host() {
      return this.#parts.host;
    }
    set host(value) {
      this.#set("host", value);
    }
    get hostname() {
      return this.#parts.hostname;
    }
    set hostname(value) {
      this.#set("hostname", value);
    }
    get port() {
      return this.#parts.port;
    }
    set port(value) {
      this.#set("port", value);
    }
    get pathname() {
      return this.#parts.pathname;
    }
    set pathname(value) {
      this.#set("pathname", value);
    }
    get search() {
      return this.#parts.search;
    }
    set search(value) {
      this.#set("search", value);
    }
    get hash() {
      return this.#parts.hash;
    }
    set hash(value) {
      this.#set("hash", value);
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
    const text = String(value).replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "");
    if (/[\0\r\n]/.test(text)) throw new TypeError("a header value cannot hold NUL, CR, or LF");
    return text;
  };

  class Headers {
    #map = new Map();
    constructor(init) {
      if (init == null) return;
      if (init instanceof Headers) {
        for (const [name, value] of init) this.append(name, value);
      } else if (typeof init === "object" && Symbol.iterator in init) {
        for (const pair of init) {
          const entry = [...pair];
          if (entry.length !== 2) throw new TypeError("each header is a name and a value");
          this.append(entry[0], entry[1]);
        }
      } else if (typeof init === "object") {
        for (const [name, value] of Object.entries(init)) this.append(name, value);
      } else throw new TypeError("headers are an object or a list of pairs");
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
      return list ? list.join(", ") : null;
    }
    getSetCookie() {
      return [...(this.#map.get("set-cookie") ?? [])];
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
        if (name === "set-cookie") for (const value of this.#map.get(name)) yield [name, value];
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
      if (body.locked || disturbed(body))
        throw new TypeError("the stream is locked or was already read");
      return body;
    }
    const contentType = (type) => {
      if (!headers.has("content-type")) headers.set("content-type", type);
    };
    if (typeof body === "string") {
      contentType("text/plain;charset=UTF-8");
      return encodeText(body);
    }
    if (body instanceof URLSearchParams) {
      contentType("application/x-www-form-urlencoded;charset=UTF-8");
      return encodeText(body.toString());
    }
    if (body instanceof ArrayBuffer) return new Uint8Array(body.slice(0));
    if (ArrayBuffer.isView(body))
      return new Uint8Array(body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength));
    contentType("text/plain;charset=UTF-8");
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
      if (total > MAX_WHOLE_BYTES)
        throw new TypeError(
          `the body is larger than ${MAX_WHOLE_BYTES} bytes; read it as a stream`,
        );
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
      if (this.bodyUsed || this.#stream?.locked) throw new TypeError("the body was already read");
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
      throw new TypeError("formData is not supported");
    }
    async blob() {
      throw new TypeError("blob is not supported");
    }
  }

  const METHODS = ["DELETE", "GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH"];

  class Request extends Body {
    #url;
    #method;
    #headers;
    #signal;
    #redirect;
    constructor(input, init = {}) {
      let url;
      let method = "GET";
      let headers;
      let content = null;
      let signal;
      let redirect = "follow";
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
      if (content !== null && (method === "GET" || method === "HEAD")) {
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
  const RESPONSE = Symbol("response");

  class Response extends Body {
    #status;
    #statusText;
    #headers;
    #type = "default";
    #url = "";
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
      this.#statusText = String(init.statusText ?? "");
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
      if (!headers.has("content-type")) headers.set("content-type", "application/json");
      return new Response(JSON.stringify(data), { ...init, headers });
    }
    static redirect(url, status = 302) {
      if (![301, 302, 303, 307, 308].includes(status))
        throw new RangeError(`${status} is not a redirect status`);
      return new Response(null, { status, headers: { location: new URL(url).href } });
    }
    static error() {
      return new Response(null, { status: 200 })[RESPONSE]("error", "", false, 0);
    }
  }

  const ignored = () => {};

  // The stream of a body the host reads, by its number, until `signal` aborts.
  // `broken` begins the message when it breaks off.
  const sourceStream = (number, signal, broken) => {
    let abort;
    const ended = () => signal?.removeEventListener("abort", abort);
    return new ReadableStream(
      {
        start(controller) {
          abort = () => {
            ops.cancel(number);
            controller.error(signal.reason);
          };
          signal?.addEventListener("abort", abort);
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
      await reader.cancel(error).catch(ignored);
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
    signal?.addEventListener("abort", abort);
    try {
      const [answer, body] = await sending(content, (sent) => op(number, sent));
      signal?.throwIfAborted();
      return received(answer, body === true ? sourceStream(number, signal, broken) : body);
    } catch (error) {
      signal?.throwIfAborted();
      throw error;
    } finally {
      signal?.removeEventListener("abort", abort);
    }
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
    return response[RESPONSE]("basic", parsed.url, parsed.redirected, parsed.status);
  };

  const fetch = async (input, init) => {
    const request = new Request(input, init);
    const meta = JSON.stringify({
      method: request.method,
      url: request.url,
      headers: [...request.headers],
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
    navigator: Object.freeze({ userAgent: "Capsid" }),
    crypto: Object.freeze({ getRandomValues, randomUUID, subtle }),
  })) {
    define(name, value);
  }
  define("self", globalThis);

  const describe = (error) =>
    error instanceof Error
      ? error.stack || `${error.name}: ${error.message}`
      : `Uncaught ${inspect(error)}`;

  // Durables

  const METHOD_HEADER = durables.methodHeader;
  const SOCKET_HEADER = durables.socketHeader;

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
          : new Request(new URL(String(input), "http://durable/").href, init),
      );
    const methods = new Map();
    return new Proxy(Object.freeze({ fetch }), {
      get(target, name) {
        if (name === "fetch") return target.fetch;
        // Not a thenable, so awaiting a handle gives the handle.
        if (typeof name !== "string" || name === "then") return undefined;
        let method = methods.get(name);
        if (method === undefined) {
          method = async (...args) => {
            const response = await callObject(
              cls,
              key,
              new Request("http://durable/", {
                method: "POST",
                headers: { [METHOD_HEADER]: name, "content-type": "application/json" },
                body: JSON.stringify(args),
              }),
            );
            if (response.status !== 200) {
              throw await failureOf(response, `durable ${cls}/${key}`);
            }
            const text = await response.text();
            return text === "" ? undefined : JSON.parse(text);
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
    return text === "*" || text.startsWith('"') || text.startsWith("W/") ? text : `"${text}"`;
  };

  const conditionHeaders = (onlyIf, headers) => {
    if (onlyIf == null) return;
    if (onlyIf instanceof Headers) {
      for (const name of ["if-match", "if-none-match"]) {
        if (onlyIf.has(name)) headers.set(name, onlyIf.get(name));
      }
      return;
    }
    if (onlyIf.etagMatches !== undefined) headers.set("if-match", quoteEtag(onlyIf.etagMatches));
    if (onlyIf.etagDoesNotMatch !== undefined)
      headers.set("if-none-match", quoteEtag(onlyIf.etagDoesNotMatch));
  };

  const rangeHeader = (range) => {
    if (range == null) return null;
    if (range instanceof Headers) return range.get("range");
    if (range.suffix !== undefined) return `bytes=-${range.suffix}`;
    const offset = range.offset ?? 0;
    if (range.length !== undefined) return `bytes=${offset}-${offset + range.length - 1}`;
    return `bytes=${offset}-`;
  };

  class BucketObject {
    constructor(object, range) {
      const etag = String(object.digest).replace(/^sha256:/, "");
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
      headers.set("content-type", this.httpMetadata.contentType);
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
    const send = async (method, path, init = {}) => {
      const headers = new Headers(init.headers);
      const content = contentOf(init.body, headers);
      const meta = JSON.stringify({ method, url: path, headers: [...headers] });
      return exchange(content, init, (number, body) => ops.bucket(binding, number, meta, body));
    };
    const keyPath = (route, key) => `/${route}?key=${encodeURIComponent(String(key))}`;

    const failed = (response) => failureOf(response, `bucket ${binding}`);

    const head = async (key) => {
      const response = await send("GET", keyPath("head", key));
      if (response.status === 404) return null;
      if (!response.ok) throw await failed(response);
      return new BucketObject(await response.json());
    };

    const get = async (key, options = {}) => {
      const headers = new Headers();
      conditionHeaders(options.onlyIf, headers);
      const range = rangeHeader(options.range);
      if (range) headers.set("range", range);
      const response = await send("GET", keyPath("objects", key), {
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
      let size = Number(response.headers.get("content-length"));
      let returned;
      const contentRange = response.headers.get("content-range");
      const match = contentRange && /^bytes (\d+)-(\d+)\/(\d+)$/.exec(contentRange);
      if (match) {
        const [offset, end] = [Number(match[1]), Number(match[2])];
        returned = { offset, length: end - offset + 1 };
        size = Number(match[3]);
      }
      const described = {
        key: String(key),
        digest: String(response.headers.get("etag")).replaceAll('"', ""),
        bytes: size,
        content_type: response.headers.get("content-type"),
        metadata,
        written_at: Date.parse(response.headers.get("last-modified")),
      };
      return new BucketObjectBody(described, returned, response);
    };

    const put = async (key, value, options = {}) => {
      const headers = new Headers();
      conditionHeaders(options.onlyIf, headers);
      const http = options.httpMetadata;
      const contentType = http instanceof Headers ? http.get("content-type") : http?.contentType;
      // Set even when the script gives none, so a string is not stored as text.
      headers.set("content-type", contentType || "application/octet-stream");
      for (const [name, text] of Object.entries(options.customMetadata ?? {})) {
        headers.set(`${METADATA_PREFIX}${name}`, String(text));
      }
      headers.set(REQUEST_HEADER, randomUUID());
      const body = value instanceof Response || value instanceof Request ? value[TAKE]() : value;
      const response = await send("PUT", keyPath("objects", key), {
        headers,
        body: body ?? new Uint8Array(),
      });
      if (response.status === 412) return null;
      if (!response.ok) throw await failed(response);
      return new BucketObject(await response.json());
    };

    const remove = async (keys) => {
      for (const key of Array.isArray(keys) ? keys : [keys]) {
        const response = await send("DELETE", keyPath("objects", key));
        if (!response.ok) throw await failed(response);
      }
    };

    const list = async (options = {}) => {
      const query = new URLSearchParams();
      if (options.prefix) query.set("prefix", options.prefix);
      if (options.delimiter) query.set("delimiter", options.delimiter);
      const after = options.cursor || options.startAfter;
      if (after) query.set("after", after);
      if (options.limit !== undefined) query.set("limit", String(options.limit));
      const response = await send("GET", `/list?${query}`);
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
  const guestCall = async (method, path, init = {}) => {
    const headers = new Headers(init.headers);
    const content = contentOf(init.body, headers);
    const meta = JSON.stringify({ method, url: path, headers: [...headers] });
    return exchange(content, init, (number, body) => ops.guest(number, meta, body));
  };

  const guestJson = async (method, path, value, what, { headers, signal } = {}) => {
    const response = await guestCall(method, path, {
      signal,
      headers: { "content-type": "application/json", ...headers },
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
    return text ? `?${text}` : "";
  };

  // Each running invocation by ID: its `waitUntil` work, the controller of its
  // request's signal, the reader of the stream it answers with, and whether
  // its client left.
  const running = new Map();

  // Work of the running invocation that it ends after.
  const keep = (promise) => {
    const settled = Promise.resolve(promise).catch(report);
    running.get(ops.current())?.waits.push(settled);
  };

  // The project API, with the roles granted to this script.
  const api = Object.freeze({
    fetch: async (path, init = {}) => {
      const text = String(path);
      if (!text.startsWith("/v1/"))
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
    const read = (target) => guestJson("GET", target, undefined, binding);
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
          "POST",
          "/children",
          { ...manifest, name: String(name) },
          owner === undefined ? {} : { [OWNER_HEADER]: String(owner) },
        ),
      get: (name, { waitMs } = {}) => read(`${path(name)}${query({ wait_ms: waitMs })}`),
      list: () => read("/children"),
      remove: (name) => change("DELETE", path(name)),
      logs: (name, { offset, waitMs } = {}) =>
        read(`${path(name)}/logs${query({ offset, wait_ms: waitMs })}`),
      // Runs `argv` and waits up to `waitMs` for it to exit; a command still
      // running answers its state, which `command` asks about again.
      exec: (name, argv, { waitMs = EXEC_WAIT_MS } = {}) =>
        change("POST", `${path(name)}/exec${query({ wait_ms: waitMs })}`, {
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
    let text = "";
    for (const byte of bytes) text += String.fromCharCode(byte);
    return btoa(text);
  };
  const fromBase64 = (text) => Uint8Array.from(atob(text ?? ""), (char) => char.charCodeAt(0));

  const kmsBytes = (value) => (typeof value === "string" ? encodeText(value) : viewBytes(value));

  // A KMS key of the project. The key stays on the leader; each method is
  // one operation there, with data and context as strings or bytes.
  const kmsBinding = (binding, name) => {
    const what = `KMS key ${binding}`;
    const use = (op) => guestJson("POST", `/kms/${encodeURIComponent(name)}`, op, what);
    const context = (options) =>
      options?.context === undefined ? undefined : toBase64(kmsBytes(options.context));
    return Object.freeze({
      encrypt: async (plaintext, options) =>
        (
          await use({
            op: "encrypt",
            plaintext: toBase64(kmsBytes(plaintext)),
            context: context(options),
          })
        ).ciphertext,
      decrypt: async (ciphertext, options) =>
        fromBase64(
          (await use({ op: "decrypt", ciphertext: String(ciphertext), context: context(options) }))
            .plaintext,
        ),
      rewrap: async (ciphertext, options) =>
        (await use({ op: "rewrap", ciphertext: String(ciphertext), context: context(options) }))
          .ciphertext,
      dataKey: async (options) => {
        const answer = await use({ op: "data_key", context: context(options) });
        return { plaintext: fromBase64(answer.plaintext), ciphertext: answer.ciphertext };
      },
      sign: async (message) =>
        (await use({ op: "sign", message: toBase64(kmsBytes(message)) })).signature,
      verify: async (message, signature) =>
        (
          await use({
            op: "verify",
            message: toBase64(kmsBytes(message)),
            signature: String(signature),
          })
        ).valid,
      publicKey: async () => {
        const answer = await use({ op: "public_key" });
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
          "POST",
          path("issue"),
          { names, csr, lifetime_seconds: lifetimeSeconds },
          what,
        );
        return {
          certificate: issued.certificate,
          key: issued.key ?? null,
          bundle: issued.bundle,
          expiresAt: issued.expires_at_ms,
        };
      },
      bundle: async () => (await guestJson("GET", path("bundle"), undefined, what)).bundle,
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
    const bytes = parts.map((part) =>
      typeof part === "string" ? encodeText(part) : viewBytes(part),
    );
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
      if (options.contentType) headers["content-type"] = options.contentType;
      const response = await guestCall(options.method ?? "POST", path(route) + query(params), {
        headers,
        body: options.body,
      });
      if (!response.ok) throw await failureOf(response, what);
      return response.json();
    };
    const read = async ({ from = 1, limit, wait } = {}) => {
      const waitMs = wait === undefined ? undefined : Math.round(wait * 1000);
      const response = await guestCall(
        "GET",
        path("/entries") + query({ from, limit, wait_ms: waitMs }),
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
          "/entries",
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
      follow: async function* (from = 1) {
        let next = from;
        for (;;) {
          const page = await read({ from: next, wait: 30 });
          if (page.snapshot && page.snapshot.index >= next) yield { snapshot: page.snapshot };
          yield* page.entries;
          next = page.next;
        }
      },
      tail: ({ linearizable } = {}) =>
        guestJson("GET", path("/tail") + query({ linearizable }), undefined, what),
      claim: ({ expectNext, requestId } = {}) =>
        write("/claim", { expect_next: expectNext }, { requestId }),
      release: ({ epoch, requestId }) => write("/release", { epoch }, { requestId }),
      trim: (through, { epoch, requestId } = {}) =>
        write("/trim", { through, epoch }, { requestId }),
      putSnapshot: (index, data, { epoch, requestId } = {}) =>
        write(
          `/snapshots/${index}`,
          { epoch },
          {
            method: "PUT",
            requestId,
            contentType: "application/octet-stream",
            body: typeof data === "string" ? encodeText(data) : viewBytes(data),
          },
        ),
      putSnapshotObjects: (index, objects, { epoch, requestId } = {}) =>
        write(
          `/snapshots/${index}`,
          { epoch },
          {
            method: "PUT",
            requestId,
            contentType: guest.snapshotObjectsType,
            body: JSON.stringify(objects),
          },
        ),
      snapshot: async (index = "latest") => {
        const response = await guestCall("GET", path(`/snapshots/${index}`));
        if (!response.ok) throw await failureOf(response, what);
        return {
          index: Number(response.headers.get(guest.snapshotIndexHeader)),
          digest: response.headers.get(guest.snapshotDigestHeader),
          objects: (response.headers.get("content-type") ?? "").startsWith(
            guest.snapshotObjectsType,
          ),
          data: new Uint8Array(await response.arrayBuffer()),
        };
      },
      snapshots: () => guestJson("GET", path("/snapshots"), undefined, what),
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
      const [fn, call] = String(handle).split("/");
      if (!fn || !call) throw new TypeError(`${handle} is not a call of ${what}`);
      return [fn, call];
    };
    const submit = async (method, args, stream) => {
      const call = randomUUID();
      const data = toBase64(encodeText(JSON.stringify({ args, kwargs: {}, method })));
      const submitted = await guestJson(
        "POST",
        path(name, "calls"),
        { calls: [{ id: call, input: { format: "json", data }, stream }] },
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
        const part = await guestJson("POST", path(fn, "result"), { call, index }, what);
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
        return value.format === "json" ? JSON.parse(text || "null") : text;
      };
      switch (outcome.kind) {
        case "returned":
          if (value.format !== "json") throw new Error(`${what} returned a value that isn't JSON`);
          return parsed();
        case "raised": {
          const error = await parsed();
          throw new Error(typeof error === "string" ? error : JSON.stringify(error));
        }
        case "timed_out":
          throw new Error(`${what} timed out`);
        case "cancelled":
          throw new Error(`${what} was cancelled`);
        default:
          throw new Error(`${what} failed: ${outcome.reason ?? "unknown"}`);
      }
    };
    // The answer of a call, waiting up to `waitMs`, or undefined while it runs.
    const result = async (handle, { waitMs = 0 } = {}) => {
      const [fn, call] = parse(handle);
      const answers = await guestJson(
        "POST",
        path(fn, "answers"),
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
      let rest = "";
      let ended = false;
      const next = async (controller) => {
        submitted ??= submit(method, args, true);
        const [fn, call] = parse(await submitted);
        for (let yielded = false; !yielded;) {
          const page = await guestJson(
            "POST",
            path(fn, "stream"),
            { call, ...position, wait_ms: CALL_WAIT_MS },
            what,
            { signal: aborter.signal },
          );
          position = { offset: page.offset, attempt: page.attempt };
          const lines = (rest + decoder.decode(fromBase64(page.data), { stream: true })).split(
            "\n",
          );
          rest = lines.pop();
          for (const line of lines) {
            controller.enqueue(JSON.parse(line));
            yielded = true;
          }
          if (page.ended != null) {
            ended = true;
            // The worker keeps a result until its caller says it has it.
            keep(guestJson("POST", path(fn, "answers"), { calls: [], received: [call] }, what));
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
        await guestJson("POST", path(fn, "cancel"), { calls: [call] }, what);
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

  const env = Object.freeze({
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

  // The instance of each object in this isolate, by class and key.
  const instances = new Map();
  const instanceName = (cls, key) => JSON.stringify([cls, key]);

  const toSql = (param) =>
    typeof param === "number" && Number.isSafeInteger(param) ? BigInt(param) : param;

  const storage = Object.freeze({
    sql: (query, ...params) => ops.sql(String(query), params.map(toSql)),
    get(key) {
      const value = ops.kvGet(String(key));
      return value === undefined ? undefined : JSON.parse(value);
    },
    put(key, value) {
      const text = JSON.stringify(value);
      if (text === undefined) throw new TypeError("put stores values that JSON can encode");
      ops.kvPut(String(key), text);
    },
    delete: (key) => ops.kvDelete(String(key)),
    list(options = {}) {
      const pairs = ops.kvList(String(options.prefix ?? ""), options.limit);
      return new Map(pairs.map(([key, value]) => [key, JSON.parse(value)]));
    },
  });

  // The object's alarm: one time in milliseconds since the Unix epoch, kept
  // in its storage with the turn's other writes.
  const alarmTime = (time) => {
    const at = time instanceof Date ? time.getTime() : time;
    if (typeof at !== "number" || !Number.isFinite(at))
      throw new TypeError("an alarm is a Date or milliseconds since the Unix epoch");
    return at;
  };

  const CLOSED = Symbol("closed");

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
      if (value !== undefined && text === undefined)
        throw new TypeError("an attachment is a value that JSON can encode");
      ops.socketAttach(this.#id, text);
    }
    send(data) {
      if (typeof data === "string") return ops.socketSend(this.#id, data);
      if (data instanceof ArrayBuffer) return ops.socketSend(this.#id, new Uint8Array(data));
      if (ArrayBuffer.isView(data))
        return ops.socketSend(
          this.#id,
          new Uint8Array(data.buffer, data.byteOffset, data.byteLength),
        );
      throw new TypeError("a socket sends a string or bytes");
    }
    close(code = 1000, reason = "") {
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
      if (typeof fn !== "function") throw new TypeError("a step runs a function");
      const recorded = ops.stepGet(String(name));
      if (recorded !== undefined) return JSON.parse(recorded);
      const value = await fn();
      const text = JSON.stringify(value === undefined ? null : value);
      if (text === undefined) throw new TypeError("a step returns a value that JSON can encode");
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
          if (typeof Exported.prototype.alarm !== "function")
            throw new TypeError("a class sets an alarm only when it has an alarm method");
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
            request.headers.get("upgrade")?.toLowerCase() !== "websocket"
          )
            throw new TypeError("sockets.accept takes a WebSocket upgrade request");
          const tags = [...(options.tags ?? [])].map(String);
          const attachment =
            options.attachment === undefined ? undefined : JSON.stringify(options.attachment);
          const id = ops.socketAccept(JSON.stringify(tags), attachment);
          const socket = socketOf(record, { id, tags });
          const response = new Response(null, { status: 200, headers: { [SOCKET_HEADER]: id } });
          return Object.freeze({ socket, response: response[RESPONSE]("default", "", false, 101) });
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
        ops.exclusive(true, false);
        const run = (async () => {
          try {
            const value = await callback();
            ops.exclusive(false, false);
            return value;
          } catch (error) {
            ops.exclusive(false, true);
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
  const HANDLERS = ["constructor", "fetch", "alarm", "socketMessage", "socketClose", "socketError"];

  // Own methods of the instance's classes, not Object's.
  const isMethod = (instance, name) => {
    if (HANDLERS.includes(name)) return false;
    for (
      let proto = instance;
      proto && proto !== Object.prototype;
      proto = Object.getPrototypeOf(proto)
    ) {
      if (Object.hasOwn(proto, name)) return typeof proto[name] === "function";
    }
    return false;
  };

  const respondJson = (id, status, value) =>
    ops.respond(
      id,
      status,
      JSON.stringify([["content-type", "application/json"]]),
      encodeText(JSON.stringify(value ?? null)),
    );

  // The object's instance for the event, built when the object opened or
  // moved since the last one.
  const objectRecord = async (event, namespace) => {
    const name = instanceName(event.class, event.key);
    let record = instances.get(name);
    if (record === undefined || record.incarnation !== event.incarnation) {
      const Exported = namespace[event.export];
      if (typeof Exported !== "function")
        throw new TypeError(`the script exports no class ${event.export}`);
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

  const durableAlarm = async (event, namespace) => {
    const record = await objectRecord(event, namespace);
    if (typeof record.instance.alarm !== "function")
      throw new TypeError(`class ${event.export} has no alarm method`);
    await record.instance.alarm(
      Object.freeze({
        scheduledTime: event.scheduledTime,
        retryCount: event.retryCount,
        isRetry: event.retryCount > 0,
      }),
    );
  };

  const durableSocket = async (event, body, namespace) => {
    const record = await objectRecord(event, namespace);
    const socket = socketOf(record, event.socket);
    const instance = record.instance;
    if (event.event === "message") {
      if (typeof instance.socketMessage !== "function")
        throw new TypeError(`class ${event.export} has no socketMessage method`);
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
    if (event.event === "close") {
      if (typeof instance.socketClose === "function")
        await instance.socketClose(socket, event.code, event.reason, event.wasClean);
    } else if (typeof instance.socketError === "function") {
      await instance.socketError(socket, new Error(event.error));
    }
  };

  // The request an event brings; its signal aborts when its client leaves.
  const requestOf = (id, event, body) => {
    let content = typeof body === "number" ? sourceStream(body) : body;
    // A GET or HEAD request may come with a body, which the standard's Request
    // can't have.
    if (content instanceof ReadableStream && ["GET", "HEAD"].includes(event.method)) {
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
    if (event.method === "HEAD" || run.left) {
      content.cancel().catch(ignored);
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
      if (!whole) await ops.sleep(nextTimer++, 0);
    }
  };

  const durableFetch = async (id, event, body, namespace) => {
    const record = await objectRecord(event, namespace);
    const request = requestOf(id, event, body);
    const method = request.headers.get(METHOD_HEADER);
    if (method !== null) {
      try {
        if (!isMethod(record.instance, method))
          throw new TypeError(`class ${event.export} has no method ${method}`);
        const args = await request.json();
        if (!Array.isArray(args)) throw new TypeError("a method call's body is a JSON array");
        respondJson(id, 200, await record.instance[method](...args));
      } catch (error) {
        report(error);
        respondJson(id, 500, { error: error instanceof Error ? error.message : String(error) });
      }
      return;
    }
    if (typeof record.instance.fetch !== "function")
      throw new TypeError(`class ${event.export} has no fetch method`);
    const response = await record.instance.fetch(request);
    if (!(response instanceof Response))
      throw new TypeError("the durable's fetch did not return a Response");
    await respond(id, event, response);
  };

  // Tells an invocation that nobody waits for its answer any more: its
  // request's signal aborts, and the stream it answers with is cancelled.
  const leave = (run, { name, message }) => {
    const reason = new DOMException(message, name);
    run.left = true;
    run.controller.abort(reason);
    run.answer?.cancel(reason).catch(ignored);
  };

  // Runs `reconcile` for an object and answers with what it asked for, which
  // the host writes back once the handler returns.
  const reconcile = async (id, event, handler, ctx) => {
    if (typeof handler?.reconcile !== "function")
      throw new TypeError("the script exports no reconcile handler");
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
      if (!Number.isSafeInteger(again) || again < 0)
        throw new TypeError("after_ms is a whole number of milliseconds");
      asked.after_ms = again;
    }
    await respond(id, event, new Response(JSON.stringify(asked)));
  };

  // Runs one event for invocation `id` and reports through the ops: the
  // response or the failure, then the end of its `waitUntil` work. `body` is
  // null, bytes, or the number of a body to read. An eviction belongs to no
  // invocation and only drops an instance.
  return (id, kind, meta, body, namespace) => {
    const event = JSON.parse(meta);
    if (kind === "durable-evict") {
      const name = instanceName(event.class, event.key);
      if (instances.get(name)?.incarnation === event.incarnation) instances.delete(name);
      return;
    }
    if (kind === "left") {
      const run = running.get(id);
      if (run !== undefined) leave(run, event);
      return;
    }
    const handler = namespace.default;
    const waits = [];
    running.set(id, { waits, controller: new AbortController(), answer: undefined, left: false });
    const ctx = Object.freeze({
      waitUntil(promise) {
        waits.push(Promise.resolve(promise).catch(report));
      },
      passThroughOnException() {},
    });
    (async () => {
      try {
        if (kind === "fetch") {
          if (typeof handler?.fetch !== "function")
            throw new TypeError("the script exports no fetch handler");
          const response = await handler.fetch(requestOf(id, event, body), env, ctx);
          if (!(response instanceof Response))
            throw new TypeError("the fetch handler did not return a Response");
          await respond(id, event, response);
        } else if (kind === "durable-fetch") {
          await durableFetch(id, event, body, namespace);
        } else if (kind === "durable-alarm") {
          await durableAlarm(event, namespace);
        } else if (kind === "durable-socket") {
          await durableSocket(event, body, namespace);
        } else if (kind === "event") {
          if (typeof handler?.event !== "function")
            throw new TypeError("the script exports no event handler");
          await handler.event(Object.freeze(event), env, ctx);
        } else if (kind === "reconcile") {
          await reconcile(id, event, handler, ctx);
        } else {
          if (typeof handler?.scheduled !== "function")
            throw new TypeError("the script exports no scheduled handler");
          await handler.scheduled(
            Object.freeze({ cron: event.cron, scheduledTime: event.scheduledTime, noRetry() {} }),
            env,
            ctx,
          );
        }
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
