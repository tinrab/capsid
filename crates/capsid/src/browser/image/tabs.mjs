import { setTimeout as sleep } from 'node:timers/promises';
import { chromium } from 'playwright-core';

const ENDPOINT = 'http://127.0.0.1:9222';

const CONNECT_TIMEOUT_MS = 15_000;

// The DevTools target of each page, which a page with an open dialog doesn't
// tell.
const ids = new WeakMap();

// Connects to Chromium, which may just be starting. Without `noDefaults`,
// Playwright also takes over its downloads.
export async function connect(options) {
  const deadline = Date.now() + CONNECT_TIMEOUT_MS;
  for (;;) {
    try {
      return await chromium.connectOverCDP(ENDPOINT, { isLocal: true, ...options });
    } catch (error) {
      if (Date.now() > deadline) {
        throw new Error('Chromium does not answer', { cause: error });
      }
      await sleep(200);
    }
  }
}

async function target(context, page) {
  if (!ids.has(page)) {
    const session = await context.newCDPSession(page);
    const { targetInfo } = await session.send('Target.getTargetInfo');
    await session.detach();
    ids.set(page, targetInfo.targetId);
  }
  return ids.get(page);
}

// The tab in front, which is the one that the screen shows: Chromium lists its
// tabs by when they were last used.
export async function front(browser) {
  const [context] = browser.contexts();
  const targets = await (await fetch(`${ENDPOINT}/json/list`)).json();
  const first = targets.find(({ type }) => type === 'page');
  for (const page of context.pages()) {
    if ((await target(context, page)) === first?.id) {
      return page;
    }
  }
  return context.pages()[0] ?? (await context.newPage());
}
