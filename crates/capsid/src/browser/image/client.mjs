// What `capsid exec` runs as root for `capsid browser`: it hands code to the
// driver, asks people on the screen, types secrets into pages, and keeps their
// values out of what it prints. Only root reads the secrets.
import { spawn, spawnSync } from 'node:child_process';
import { createHmac } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync, rmSync } from 'node:fs';
import { connect as dial } from 'node:net';
import { text } from 'node:stream/consumers';
import { setTimeout as sleep } from 'node:timers/promises';
import { connect, front } from './tabs.mjs';

const SOCKET = '/run/browser/driver.sock';

const DRIVER = '/opt/browser/driver.mjs';

const SECRETS = '/run/capsid/secrets';

const MAX_ANSWER_BYTES = 256 * 1024;

// An answer that is read once this has ended has to fit into what the sandbox
// keeps of a command's output.
const MAX_KEPT_BYTES = 48 * 1024;

// What the driver may take beyond the code's own time.
const GRACE_MS = 5_000;

const FILL_TIMEOUT_MS = 10_000;

const START_TIMEOUT_MS = 30_000;

const BROWSER_UID = 1000;

const MAX_QUESTION = 500;

const COLUMNS = 44;

// What yad exits with when its window is closed instead of answered.
const CLOSED = 252;

// The host that each secret of the launch is for, by the secret's name here.
const hosts = JSON.parse(process.env.BROWSER_SECRETS ?? '{}');

function stored(name) {
  return readFileSync(`${SECRETS}/${name}`, 'utf8').replace(/\r?\n$/, '');
}

function decoded(base32) {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  let bits = '';
  for (const character of base32.toUpperCase().replace(/[\s=-]/g, '')) {
    bits += alphabet.indexOf(character).toString(2).padStart(5, '0');
  }
  return Buffer.from((bits.match(/.{8}/g) ?? []).map((byte) => parseInt(byte, 2)));
}

// The one-time code of an `otpauth://` URL, by RFC 6238, `steps` from now.
function code(url, steps = 0) {
  const option = (name, usual) => url.searchParams.get(name) ?? usual;
  const digits = Number(option('digits', '6'));
  const counter = Buffer.alloc(8);
  const period = Number(option('period', '30'));
  counter.writeBigUInt64BE(BigInt(Math.floor(Date.now() / 1000 / period) + steps));
  const digest = createHmac(option('algorithm', 'SHA1'), decoded(option('secret', '')))
    .update(counter)
    .digest();
  const number = digest.readUInt32BE(digest.at(-1) & 15) & 0x7fffffff;
  return String(number % 10 ** digits).padStart(digits, '0');
}

// What to type for a secret, and everything of it that must not be printed.
function values(name) {
  const secret = stored(name);
  if (!secret.startsWith('otpauth://totp/')) {
    return { typed: secret, hidden: [secret] };
  }
  const url = new URL(secret);
  const typed = code(url);
  return { typed, hidden: [secret, url.searchParams.get('secret'), typed, code(url, -1)] };
}

function print(result) {
  let printed = JSON.stringify(result);
  for (const name of Object.keys(hosts)) {
    for (const value of values(name).hidden.filter(Boolean)) {
      printed = printed.replaceAll(JSON.stringify(value).slice(1, -1), `[${name}]`);
    }
  }
  process.stdout.write(printed);
}

// Connects to the driver, which may just be starting.
async function driver() {
  const deadline = Date.now() + START_TIMEOUT_MS;
  for (;;) {
    const socket = dial(SOCKET);
    try {
      await once(socket, 'connect');
      return socket;
    } catch (error) {
      if (Date.now() > deadline) {
        throw new Error('the driver does not answer', { cause: error });
      }
      await sleep(200);
    }
  }
}

// Has the driver run the code, and answers with at most `limit` bytes.
async function evaluate(code, timeout, limit) {
  const socket = await driver();
  // The driver can't let go of code that runs, so it is killed and starts again.
  let killed;
  const kill = (reason) => {
    killed = reason;
    spawnSync('pkill', ['-KILL', '-u', 'browser', '-f', DRIVER]);
  };
  const stuck = setTimeout(
    () => kill(`the code never yielded for ${timeout / 1000} s, so its process was killed`),
    timeout + GRACE_MS,
  );
  process.once('SIGTERM', () => kill('the code was cancelled'));
  socket.end(JSON.stringify({ code, timeout, limit }));
  const answer = await text(socket).catch(() => '');
  clearTimeout(stuck);
  if (answer === '') {
    throw new Error(`${killed ?? 'the process that ran the code ended'}; \`state\` is empty again`);
  }
  return JSON.parse(answer);
}

// Runs the code of a file, which it removes, or of its standard input.
async function run(timeout, file) {
  if (file === undefined) {
    return evaluate(await text(process.stdin), timeout, MAX_ANSWER_BYTES);
  }
  const code = readFileSync(file, 'utf8');
  rmSync(file);
  return evaluate(code, timeout, MAX_KEPT_BYTES);
}

function belongs(frame, host) {
  const url = new URL(frame.url() || 'about:blank');
  const local = url.hostname === 'localhost' && url.protocol === 'http:';
  return url.hostname === host && (url.protocol === 'https:' || local);
}

// The first match, in the page or a frame in it, and rather on `host`.
async function field(page, selector, host) {
  const deadline = Date.now() + FILL_TIMEOUT_MS;
  while (Date.now() < deadline) {
    const matches = [];
    for (const frame of page.frames()) {
      // A frame may go away meanwhile.
      const element = frame.isDetached() ? null : await frame.$(selector);
      if (element) {
        matches.push({ frame, element });
      }
    }
    if (matches.length > 0) {
      return matches.find(({ frame }) => belongs(frame, host)) ?? matches[0];
    }
    await page.waitForTimeout(200);
  }
  throw new Error(`nothing on the page matches ${selector}`);
}

async function fill(name, selector) {
  const host = hosts[name];
  if (host === undefined) {
    throw new Error(`the browser has no secret ${name}`);
  }
  // Nothing can connect to a page with an open dialog, which the driver closes
  // before it runs any code.
  const { log } = await evaluate('', FILL_TIMEOUT_MS, MAX_ANSWER_BYTES);
  const browser = await connect({ noDefaults: true });
  const page = await front(browser);
  // The element belongs to its document, so a page that navigates away
  // between the check and the typing gets nothing.
  const { frame, element } = await field(page, selector, host);
  if (!belongs(frame, host)) {
    throw new Error(`${name} is only for https://${host}, and the field is on ${frame.url()}`);
  }
  await element.fill(values(name).typed, { timeout: FILL_TIMEOUT_MS });
  return { value: null, log, url: frame.url(), title: await page.title() };
}

// Lines that fit the window, which doesn't wrap them itself.
function wrapped(text) {
  const wide = (character) => character >= '\u1100';
  const width = (part) => [...part].reduce((sum, one) => sum + (wide(one) ? 2 : 1), 0);
  const lines = [];
  for (const paragraph of text.split('\n')) {
    let line = '';
    // Scripts without spaces can break anywhere.
    for (const word of paragraph.match(/[^\x00-\u10ff]|[^\s\u1100-\u{10ffff}]{1,44}|\s+/gu) ?? []) {
      if (width(line + word) > COLUMNS) {
        lines.push(line.trimEnd());
        line = word.trimStart();
      } else {
        line += word;
      }
    }
    lines.push(line);
  }
  return lines.join('\n');
}

// Shows the question on the screen until someone clicks Done or closes it, the
// time is up, or a signal ends this. A new question takes the place of the one
// before.
async function ask(timeout, message) {
  const question = message.replace(/[^\P{Cc}\n]/gu, ' ').trim();
  if (question === '' || [...question].length > MAX_QUESTION) {
    throw new Error(`a question has 1 to ${MAX_QUESTION} characters`);
  }
  spawnSync('pkill', ['-x', '-u', String(BROWSER_UID), 'yad']);
  const window = spawn(
    'yad',
    [
      // yad reads backslash escapes in its text.
      `--text=${wrapped(question).replaceAll('\\', '\\\\')}`,
      ...['--title=Your turn', '--button=Done:0', '--no-markup', '--no-escape', '--no-focus'],
      ...['--on-top', '--sticky', '--skip-taskbar', '--fixed', '--borders=12'],
      // Below Chromium's address, which says what site this is about.
      ...['--posx=-24', '--posy=72'],
    ],
    {
      env: { DISPLAY: ':1', HOME: '/home/browser', LC_ALL: 'C.UTF-8', PATH: process.env.PATH },
      uid: BROWSER_UID,
      gid: BROWSER_UID,
      stdio: ['ignore', 'ignore', 'pipe'],
      timeout,
    },
  );
  process.once('SIGTERM', () => window.kill());
  const complaint = text(window.stderr);
  const [status, signal] = await once(window, 'exit');
  if (signal === null && status !== 0 && status !== CLOSED) {
    throw new Error(`the screen can't show the question: ${(await complaint).trim()}`);
  }
  return { value: status === 0, log: [], url: '', title: '' };
}

const commands = {
  run: (timeout, file) => run(Number(timeout), file),
  fill,
  ask: (timeout, message) => ask(Number(timeout), message),
};

const [command, ...parameters] = process.argv.slice(2);
try {
  print(await commands[command](...parameters));
} catch (error) {
  print({ value: null, log: [], error: String(error.message), url: '', title: '' });
}
process.exit(0);
