import { randomUUID } from 'node:crypto';

import { Conflict, Internal, InvalidInput, NotFound } from './errors.ts';
import type { Forward } from './forward.ts';
import type { RunSpec, Runtime } from './generated/api.ts';
import { segment } from './route.ts';
import { usualRuntime } from './runtime.ts';
import { attachment, type ForkOptions, launch, Sandbox, until } from './sandbox.ts';
import { milliseconds } from './time.ts';
import type { Transport } from './transport.ts';

// The browser's image, as `capsid browser build` makes it, and what
// `capsid browser` knows of it.
const IMAGE = 'browser';

const CLIENT = '/opt/browser/client.mjs';

const READY_FILE = '/run/browser/driver.sock';

const PROFILE_DIRECTORY = '/home/browser/profile';

const EXTENSIONS_DIRECTORY = '/opt/browser/extensions';

const PROFILE_MIB = 4096;

// About what a browser with one page uses.
const RESERVE_MIB = 1024;

const BROWSER_UID = 1000;

const DEVTOOLS_PORT = 9222;

const READY_TIMEOUT = 120;

const VOLUME_TIMEOUT = 200;

const FILL_TIMEOUT = 10;

// How long the client in the sandbox may take beside the code that it runs.
const CLIENT_GRACE = 45;

export interface BrowserSecret {
  // A secret of the project, by name.
  secret: string;
  // The only host whose pages it is typed into.
  host: string;
}

export interface BrowserOptions {
  name?: string;
  // A volume that keeps cookies, logins, and history, created if it's missing.
  profile?: string;
  // What `fill` types, by the names it takes.
  secrets?: Record<string, BrowserSecret>;
  // `public` by default.
  egress?: RunSpec['egress'];
  // The private network it joins, by name or ID.
  network?: string;
  // The services of the network that it opens, each as `SERVICE:PORT`.
  allow?: string[];
  // The size of the screen, which the window fills; 1280 × 800 by default.
  windowSize?: { width: number; height: number };
  // Unpacked Chromium extensions, as the IDs that `capsid bundle import` gives
  // their directories.
  extensions?: string[];
  // An IANA time zone, UTC by default.
  timezone?: string;
  // What the browser speaks and asks sites for, `en-US` by default.
  language?: string;
  // Keeps videos of the screen in the sandbox's `/var/lib/recordings`.
  record?: boolean;
  // Seconds idle after which it sleeps until its next use, 600 by default.
  sleepAfter?: number;
  cpus?: number;
  memoryMib?: number;
  // As in the `CreateOptions` of a sandbox, 1024 by default or all of less.
  memoryReserveMib?: number;
  writableMib?: number;
  image?: string;
  // Firecracker, or gVisor if no worker has KVM.
  runtime?: Runtime;
  // Any other field of the run, which wins over the options above.
  spec?: Partial<RunSpec>;
}

// What code left behind, and the tab that was in front after it.
export interface BrowserResult<T = unknown> {
  value: T;
  log: string[];
  url: string;
  title: string;
}

// Code that failed in a browser; `result` has what it logged before.
export class BrowserError extends Conflict {
  readonly result: BrowserResult;

  constructor(reason: string, result: BrowserResult) {
    super(reason);
    this.result = result;
  }
}

interface VolumeInspection {
  volume: { state: { kind: string; reason?: string } };
}

async function ensureProfile(transport: Transport, name: string, runtime: Runtime): Promise<void> {
  const inspect = () => transport.call<VolumeInspection>('GET', `/volumes/${segment(name)}`);
  try {
    await inspect();
    return;
  } catch (error) {
    if (!(error instanceof NotFound)) {
      throw error;
    }
  }
  await transport.call('POST', '/volumes', {
    body: {
      request_id: randomUUID(),
      spec: { name, size_mib: PROFILE_MIB, uid: BROWSER_UID, gid: BROWSER_UID, runtime },
    },
  });
  await until(VOLUME_TIMEOUT, `the volume ${name}`, async () => {
    const { state } = (await inspect()).volume;
    if (state.kind === 'failed') {
      throw new Internal(state.reason ?? `the volume ${name} failed`);
    }
    return state.kind === 'ready' ? true : undefined;
  });
}

// A sandbox with a browser, which an agent drives and a person can watch.
export class Browser extends Sandbox {
  private devtools: Promise<Forward> | undefined;

  // Starts a browser at `url`, and returns it once it takes commands.
  static async start(
    transport: Transport,
    url?: string,
    options: BrowserOptions = {},
  ): Promise<Browser> {
    const runtime =
      options.runtime ?? options.spec?.runtime ?? (await usualRuntime(transport, false));
    const sleeps = runtime === 'firecracker';
    const name = options.name ?? `browser-${randomUUID().replaceAll('-', '').slice(0, 12)}`;
    const secrets = Object.entries(options.secrets ?? {});
    const { windowSize, extensions = [], timezone, language, record } = options;
    if (options.profile !== undefined) {
      await ensureProfile(transport, options.profile, runtime);
    }
    const memoryMib = options.memoryMib ?? 2048;
    const run: RunSpec = {
      name,
      image: options.image ?? IMAGE,
      runtime,
      // The image comes from `capsid browser build`, never from a registry.
      pull_policy: 'never',
      argv: url === undefined ? [] : [url],
      screen: true,
      readiness: { kind: 'file', path: READY_FILE },
      resources: {
        vcpus: options.cpus ?? 2,
        memory_mib: memoryMib,
        memory_reserve_mib:
          options.memoryReserveMib ?? (sleeps ? Math.min(RESERVE_MIB, memoryMib) : undefined),
        writable_mib: options.writableMib ?? 4096,
      },
      egress: options.egress ?? 'public',
      private_network: attachment(options),
      sleep_after_ms: sleeps ? milliseconds(options.sleepAfter ?? 600) : undefined,
      secrets: {
        files: Object.fromEntries(secrets.map(([key, { secret }]) => [key, secret])),
      },
      environment: {
        BROWSER_SECRETS: JSON.stringify(
          Object.fromEntries(secrets.map(([key, { host }]) => [key, host])),
        ),
        ...(windowSize && {
          BROWSER_WINDOW_SIZE: `${windowSize.width}x${windowSize.height}`,
        }),
        ...(timezone !== undefined && { TZ: timezone }),
        ...(language !== undefined && { BROWSER_LANGUAGE: language }),
        ...(record && { BROWSER_RECORD: '1' }),
      },
      bundles: extensions.map((bundle, index) => ({
        bundle,
        target: `${EXTENSIONS_DIRECTORY}/${index}`,
      })),
      mounts:
        options.profile === undefined
          ? []
          : [{ volume: options.profile, target: PROFILE_DIRECTORY }],
      ...options.spec,
    };
    await launch(transport, run);
    const browser = new Browser(transport, name);
    await until(READY_TIMEOUT, `the browser ${name}`, async () => {
      const { observed } = await browser.waitRunning();
      return observed.kind === 'running' && observed.application_ready ? true : undefined;
    });
    return browser;
  }

  // Where Playwright, Puppeteer, and other clients connect to the browser: an
  // address on this machine, until `disconnect`.
  async cdpUrl(): Promise<string> {
    this.devtools ??= this.forward(DEVTOOLS_PORT);
    return `http://${(await this.devtools).address}`;
  }

  // Closes the address of `cdpUrl`, with the connections through it.
  async disconnect(): Promise<void> {
    const devtools = await this.devtools;
    this.devtools = undefined;
    devtools?.close();
  }

  private async call(
    argv: string[],
    timeout: number,
    input?: string,
  ): Promise<BrowserResult & { error?: string }> {
    const { exitCode, stdout, stderr } = await this.exec(['node', CLIENT, ...argv], {
      input,
      timeout: timeout + CLIENT_GRACE,
    });
    if (exitCode !== 0) {
      throw new InvalidInput(`${this.name} has no browser to drive: ${stderr.toString().trim()}`);
    }
    return JSON.parse(stdout.toString());
  }

  // Runs Playwright code in the sandbox: JavaScript with `page`, `context`,
  // `browser`, `state`, and `console`, which may `await` and `return`. Code
  // that throws, or takes longer than `timeout` seconds, throws `BrowserError`.
  async run<T = unknown>(
    code: string,
    options: { timeout?: number } = {},
  ): Promise<BrowserResult<T>> {
    const timeout = options.timeout ?? 60;
    const { error, ...result } = await this.call(
      ['run', String(milliseconds(timeout))],
      timeout,
      code,
    );
    if (error !== undefined) {
      throw new BrowserError(error, result);
    }
    return result as BrowserResult<T>;
  }

  // Shows `message`, of up to 500 characters, on the browser's screen with a Done
  // button, and returns whether someone clicked it within `timeout` seconds, 300
  // by default and up to 600. A new question takes the place of one that waits.
  async ask(message: string, options: { timeout?: number } = {}): Promise<boolean> {
    const timeout = options.timeout ?? 300;
    const { error, value } = await this.call(
      ['ask', String(milliseconds(timeout)), message],
      timeout,
    );
    if (error !== undefined) {
      throw new InvalidInput(error);
    }
    return value === true;
  }

  // Types a secret of `start` into the field that matches a Playwright
  // selector; a field on another host than the secret's throws `Conflict`.
  async fill(selector: string, secret: string): Promise<void> {
    const { error } = await this.call(['fill', secret, selector], FILL_TIMEOUT);
    if (error !== undefined) {
      throw new Conflict(error);
    }
  }

  // The page in front as a PNG, with `fullPage` also what is scrolled away.
  async screenshot(options: { fullPage?: boolean } = {}): Promise<Buffer> {
    const path = `/tmp/${randomUUID()}.png`;
    const shot = JSON.stringify({ path, fullPage: options.fullPage ?? false });
    await this.run(`await page.screenshot(${shot})`);
    try {
      return await this.fs.read(path);
    } finally {
      await this.fs.remove(path);
    }
  }

  override async fork(names: string[], options: ForkOptions = {}): Promise<Browser[]> {
    const forks = await super.fork(names, options);
    return forks.map((fork) => new Browser(this.transport, fork.name));
  }

  override async remove(): Promise<void> {
    await this.disconnect();
    await super.remove();
  }
}
