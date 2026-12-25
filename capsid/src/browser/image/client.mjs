// What `capsid exec` runs as root for `capsid browser`: it hands code to the
// driver, types secrets into pages, and keeps their values out of what it
// prints. Only root reads the secrets.
import { spawnSync } from 'node:child_process';
import { createHmac } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { connect as dial } from 'node:net';
import { text } from 'node:stream/consumers';
import { setTimeout as sleep } from 'node:timers/promises';
import { connect, front } from './tabs.mjs';

const SOCKET = '/run/browser/driver.sock';

const DRIVER = '/opt/browser/driver.mjs';

const SECRETS = '/run/capsid/secrets';

// What the driver may take beyond the code's own time.
const GRACE_MS = 5_000;

const FILL_TIMEOUT_MS = 10_000;

const START_TIMEOUT_MS = 30_000;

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

async function run(timeout) {
    const code = await text(process.stdin);
    const socket = await driver();
    // Code that never yields holds the driver, which starts again without it.
    let killed = false;
    const stuck = setTimeout(() => {
        killed = true;
        spawnSync('pkill', ['-KILL', '-u', 'browser', '-f', DRIVER]);
    }, timeout + GRACE_MS);
    socket.end(JSON.stringify({ code, timeout }));
    const answer = await text(socket).catch(() => '');
    clearTimeout(stuck);
    if (answer === '') {
        throw new Error(
            killed
                ? `the code never yielded for ${timeout / 1000} s, so its process was killed; \`state\` is empty again`
                : 'the process that ran the code ended; `state` is empty again',
        );
    }
    return JSON.parse(answer);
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
    const browser = await connect();
    const page = await front(browser);
    // The element belongs to its document, so a page that navigates away
    // between the check and the typing gets nothing.
    const { frame, element } = await field(page, selector, host);
    if (!belongs(frame, host)) {
        throw new Error(`${name} is only for https://${host}, and the field is on ${frame.url()}`);
    }
    await element.fill(values(name).typed, { timeout: FILL_TIMEOUT_MS });
    return { value: null, log: [], url: frame.url(), title: await page.title() };
}

const [command, ...parameters] = process.argv.slice(2);
try {
    const work = command === 'run' ? run(Number(parameters[0])) : fill(...parameters);
    print(await work);
} catch (error) {
    print({ value: null, log: [], error: String(error.message), url: '', title: '' });
}
process.exit(0);
