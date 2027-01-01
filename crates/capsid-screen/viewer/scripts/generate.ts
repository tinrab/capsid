// Writes ../src/viewer.html, the page with its style and its script in it, and
// beside it the licenses of what the script holds. With --check it only
// compares.

import { existsSync, readFileSync, writeFileSync } from 'node:fs';

import { build } from 'esbuild';

const here = new URL('../src/', import.meta.url);
const output = new URL('../../src/', import.meta.url);
const novnc = new URL('../', import.meta.resolve('@novnc/novnc'));

function read(path: string, base: URL): string {
  return readFileSync(new URL(path, base), 'utf8');
}

function between(text: string, start: string, end: string): string {
  return text.slice(text.indexOf(start), text.indexOf(end) + end.length);
}

const bundled = await build({
  entryPoints: [new URL('viewer.ts', here).pathname],
  bundle: true,
  minify: true,
  format: 'esm',
  target: 'es2022',
  legalComments: 'none',
  write: false,
});
const script = bundled.outputFiles[0].text.trim();
if (/<\/script/i.test(script)) {
  throw new Error('the script would end the element it is in');
}

const { version } = JSON.parse(read('package.json', novnc)) as { version: string };
const banner =
  `<!-- This page contains noVNC ${version}, under the Mozilla Public License 2.0.\n` +
  `     Its source is at https://github.com/novnc/noVNC/tree/v${version}, and its\n` +
  `     licenses are in viewer.licenses.txt. -->`;
const page = read('index.html', here)
  .replace('<!-- licenses -->', () => banner)
  .replace('/* style */', () => read('style.css', here).trim())
  .replace('/* script */', () => script);
const licenses = [
  read('LICENSE.txt', novnc),
  between(read('core/crypto/des.js', novnc), '/*', '*/'),
  read('vendor/pako/LICENSE', novnc),
  read('docs/LICENSE.MPL-2.0', novnc),
];

const files = {
  'viewer.html': page,
  'viewer.licenses.txt': `${licenses.map((license) => license.trim()).join('\n\n---\n\n')}\n`,
};
for (const [name, text] of Object.entries(files)) {
  const target = new URL(name, output);
  if (!process.argv.includes('--check')) {
    writeFileSync(target, text);
  } else if (!existsSync(target) || readFileSync(target, 'utf8') !== text) {
    console.error(
      `crates/capsid-screen/src/${name} is stale; run pnpm --filter @capsidjs/screen-viewer generate`,
    );
    process.exitCode = 1;
  }
}
