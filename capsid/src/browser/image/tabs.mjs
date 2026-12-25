import { setTimeout as sleep } from 'node:timers/promises';
import { chromium } from 'playwright-core';

const ENDPOINT = 'http://127.0.0.1:9222';

const CONNECT_TIMEOUT_MS = 15_000;

// Connects to Chromium, which may just be starting.
export async function connect() {
    const deadline = Date.now() + CONNECT_TIMEOUT_MS;
    for (;;) {
        try {
            return await chromium.connectOverCDP(ENDPOINT, { isLocal: true, noDefaults: true });
        } catch (error) {
            if (Date.now() > deadline) {
                throw new Error('Chromium does not answer', { cause: error });
            }
            await sleep(200);
        }
    }
}

// The tab in front, which is the one that the screen shows: Chromium lists its
// tabs by when they were last used.
export async function front(browser) {
    const [context] = browser.contexts();
    const targets = await (await fetch(`${ENDPOINT}/json/list`)).json();
    const first = targets.find(({ type }) => type === 'page');
    for (const page of context.pages()) {
        const session = await context.newCDPSession(page);
        const { targetInfo } = await session.send('Target.getTargetInfo');
        await session.detach();
        if (targetInfo.targetId === first?.id) {
            return page;
        }
    }
    return context.pages()[0] ?? (await context.newPage());
}
