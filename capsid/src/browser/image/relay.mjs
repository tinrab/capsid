// Gives the DevTools protocol of Chromium an address that stays the same, for
// `capsid link --devtools`: Chromium's own has an ID in it that changes with
// each start, and takes no client that comes through another host.
import { createServer, request as send } from 'node:http';

const CHROMIUM = 'http://127.0.0.1:9222';

const PORT = 9223;

// Capsid ends a connection that carries nothing for 5 minutes, as that of a
// client that waits.
const PING_INTERVAL_MS = 60_000;

const PING = Buffer.from([0x89, 0]);

// Follows the WebSocket frames that Chromium sends, for a ping to go between
// two of them.
class Frames {
  #header = Buffer.alloc(0);
  #left = 0;

  get between() {
    return this.#left === 0 && this.#header.length === 0;
  }

  follow(chunk) {
    while (chunk.length > 0) {
      if (this.#left > 0) {
        const here = Math.min(this.#left, chunk.length);
        this.#left -= here;
        chunk = chunk.subarray(here);
        continue;
      }

      const missing = headerLength(this.#header) - this.#header.length;
      this.#header = Buffer.concat([this.#header, chunk.subarray(0, missing)]);
      chunk = chunk.subarray(missing);
      if (this.#header.length === headerLength(this.#header)) {
        this.#left = payloadLength(this.#header);
        this.#header = Buffer.alloc(0);
      }
    }
  }
}

function headerLength(header) {
  const code = header.length < 2 ? 0 : header[1] & 0x7f;
  if (code === 127) {
    return 10;
  }
  return code === 126 ? 4 : 2;
}

function payloadLength(header) {
  const code = header[1] & 0x7f;
  if (code === 127) {
    return Number(header.readBigUInt64BE(2));
  }
  return code === 126 ? header.readUInt16BE(2) : code;
}

function refuse(client) {
  client.end('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
}

async function join(request, client, head) {
  const version = await fetch(`${CHROMIUM}/json/version`);
  const { pathname } = new URL((await version.json()).webSocketDebuggerUrl);
  // Chromium refuses other hosts than its own, and pages.
  const { host, origin, ...headers } = request.headers;
  const asked = send(`${CHROMIUM}${pathname}`, { headers });
  asked.on('error', () => refuse(client));
  asked.on('response', () => refuse(client));
  asked.on('upgrade', ({ rawHeaders }, browser, first) => {
    const frames = new Frames();
    const pinging = setInterval(() => {
      if (frames.between) {
        client.write(PING);
      }
    }, PING_INTERVAL_MS);
    for (const [one, other] of [
      [client, browser],
      [browser, client],
    ]) {
      one.on('error', () => {});
      one.on('close', () => {
        clearInterval(pinging);
        other.destroy();
      });
    }

    client.write('HTTP/1.1 101 Switching Protocols\r\n');
    for (let at = 0; at < rawHeaders.length; at += 2) {
      client.write(`${rawHeaders[at]}: ${rawHeaders[at + 1]}\r\n`);
    }
    client.write('\r\n');
    browser.on('data', (chunk) => frames.follow(chunk));
    browser.unshift(first);
    browser.pipe(client);
    browser.write(head);
    client.pipe(browser);
  });
  asked.end();
}

const server = createServer((_, response) => response.writeHead(426).end());
server.on('upgrade', (request, client, head) => {
  client.on('error', () => client.destroy());
  join(request, client, head).catch(() => refuse(client));
});
server.listen(PORT, '127.0.0.1');
