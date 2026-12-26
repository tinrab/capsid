// Runs Playwright code for `client.mjs` on one lasting connection to Chromium,
// so `state` and what the code left in it stay between calls.
import { linkSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { join, parse } from 'node:path';
import { inspect, stripVTControlCharacters } from 'node:util';
import { connect, front } from './tabs.mjs';

const SOCKET = '/run/browser/driver.sock';

const DOWNLOADS = '/home/browser/Downloads';

// Where Playwright keeps downloads, under names of its own, on the same disk.
const ARTIFACTS = '/home/browser/.cache/downloads';

const MAX_ANSWER_BYTES = 256 * 1024;

const MAX_LOG_CHARACTERS = 64 * 1024;

// A wrong locator should fail before the call's own time is up.
const ACTION_TIMEOUT_MS = 10_000;

// The sandbox is ready once the driver answers, so that waits this long for the
// page the browser opened with.
const FIRST_PAGE_TIMEOUT_MS = 10_000;

const AsyncFunction = (async () => {}).constructor;

const state = {};

let connecting;

let chromium;

// Gives a finished download its own name, as Chromium does without Playwright.
async function keep(download) {
  const path = await download.path();
  const { name, ext } = parse(download.suggestedFilename());
  for (let copy = 0; ; copy += 1) {
    const file = copy === 0 ? `${name}${ext}` : `${name} (${copy})${ext}`;
    try {
      linkSync(path, join(DOWNLOADS, file));
      return;
    } catch (error) {
      if (error.code !== 'EEXIST') {
        throw error;
      }
    }
  }
}

async function connected() {
  let browser = await connecting?.catch(() => undefined);
  if (!browser?.isConnected()) {
    rmSync(ARTIFACTS, { recursive: true, force: true });
    connecting = connect({ artifactsDir: ARTIFACTS });
    browser = await connecting;
    chromium = await browser.newBrowserCDPSession();
    const [context] = browser.contexts();
    context.setDefaultTimeout(ACTION_TIMEOUT_MS);
    context.on('download', (download) => keep(download).catch(console.error));
  }
  return browser;
}

function recorder(log) {
  let left = MAX_LOG_CHARACTERS;
  const record = (...values) => {
    const line = values
      .map((value) => (typeof value === 'string' ? value : inspect(value)))
      .join(' ');
    if (left > 0) {
      log.push(line.slice(0, left));
    }
    left -= line.length;
  };
  return { log: record, info: record, warn: record, error: record, debug: record };
}

async function evaluate(code, log) {
  const browser = await connected();
  // Another Playwright that connected meanwhile has taken over the downloads.
  await chromium.send('Browser.setDownloadBehavior', {
    behavior: 'allowAndName',
    downloadPath: ARTIFACTS,
    eventsEnabled: true,
  });
  const page = await front(browser);
  const call = new AsyncFunction('page', 'context', 'browser', 'state', 'console', code);
  const value = await call(page, page.context(), browser, state, recorder(log));
  return value === undefined ? null : JSON.parse(JSON.stringify(value));
}

async function answer({ code, timeout }) {
  const log = [];
  const result = { value: null, log };
  let timer;
  const expired = new Promise((_, reject) => {
    const reason = `the code took more than ${timeout / 1000} s, and what it started may still run`;
    timer = setTimeout(() => reject(new Error(reason)), timeout);
  });
  try {
    result.value = await Promise.race([evaluate(code, log), expired]);
  } catch (error) {
    result.error = stripVTControlCharacters(String(error?.message ?? error));
  } finally {
    clearTimeout(timer);
  }

  const page = await front(await connected()).catch(() => undefined);
  result.url = page?.url() ?? '';
  result.title = (await page?.title().catch(() => '')) ?? '';
  const bytes = Buffer.from(JSON.stringify(result));
  if (bytes.length > MAX_ANSWER_BYTES) {
    const error = `the result has ${bytes.length} bytes, and at most ${MAX_ANSWER_BYTES} fit; return less`;
    return JSON.stringify({ ...result, value: null, log: [], error });
  }
  return bytes;
}

// Code that forgot to await something must not end the driver.
process.on('unhandledRejection', (error) => console.error(error));

const server = createServer({ allowHalfOpen: true }, (socket) => {
  const request = [];
  socket.on('data', (chunk) => request.push(chunk));
  socket.on('end', async () => socket.end(await answer(JSON.parse(Buffer.concat(request)))));
  socket.on('error', () => socket.destroy());
});
const opened = await front(await connected());
if (process.argv.length > 2) {
  await opened
    .waitForURL(({ href }) => href !== 'about:blank', {
      waitUntil: 'domcontentloaded',
      timeout: FIRST_PAGE_TIMEOUT_MS,
    })
    .catch(() => {});
}
rmSync(SOCKET, { force: true });
server.listen(SOCKET);
