// Writes the site's favicons into `public` from the logo in the repository's
// `assets`, and `assets/logo-text.svg`, the README's logo. Run it with
// `pnpm favicons` after the logo changes, and commit the result.
import fs from 'node:fs/promises';
import path from 'node:path';

import { favicons } from 'favicons';

const ASSETS = path.join(import.meta.dirname, '..', '..', '..', 'assets');

const PUBLIC = path.join(import.meta.dirname, '..', 'public');

// The color of the logo for light backgrounds; `logo-light.svg` is white.
const INK = '#212121';

const PAPER = '#ffffff';

const APPLE_ICON = 'apple-touch-icon.png';

const APPLE_ICON_SIZE = 180;

// iOS rounds the corners of the whole square, so the mark keeps a margin.
const APPLE_LOGO_SIZE = 140;

const logo = await fs.readFile(path.join(ASSETS, 'logo-dark.svg'), 'utf8');

const logoText = await fs.readFile(path.join(ASSETS, 'logo-text-dark.svg'), 'utf8');

// An SVG drawn in INK that takes the viewer's color scheme instead: dark on a
// light background, white on a dark one. The favicon follows the browser's
// scheme this way, and the README's logo the system's, in renderers that pick
// a `<picture>` source without its media query.
const adaptive = (svg: string) =>
  svg
    .replaceAll(`"${INK}"`, '"currentColor"')
    .replace(
      /(<svg\b[^>]*>)/u,
      `$1<style>svg{color:${INK}}@media (prefers-color-scheme:dark){svg{color:${PAPER}}}</style>`,
    );

const inset = (APPLE_ICON_SIZE - APPLE_LOGO_SIZE) / 2;
const appleSource = `<svg xmlns="http://www.w3.org/2000/svg" width="${APPLE_ICON_SIZE}" height="${APPLE_ICON_SIZE}"><rect width="100%" height="100%" fill="${PAPER}"/>${logo
  .replace(/<svg\b/u, `<svg x="${inset}" y="${inset}"`)
  .replace(/(<svg\b[^>]*?)\swidth="[^"]*"/u, `$1 width="${APPLE_LOGO_SIZE}"`)
  .replace(/(<svg\b[^>]*?)\sheight="[^"]*"/u, `$1 height="${APPLE_LOGO_SIZE}"`)}</svg>`;

const only = { android: false, appleStartup: false, windows: false, yandex: false };

const icons = await favicons(Buffer.from(logo), {
  icons: { ...only, appleIcon: false, favicons: ['favicon.ico'] },
});
const apple = await favicons(Buffer.from(appleSource), {
  icons: {
    ...only,
    favicons: false,
    appleIcon: [`apple-touch-icon-${APPLE_ICON_SIZE}x${APPLE_ICON_SIZE}.png`],
  },
});

await fs.mkdir(PUBLIC, { recursive: true });
await fs.writeFile(path.join(PUBLIC, 'favicon.svg'), adaptive(logo));
await fs.writeFile(path.join(ASSETS, 'logo-text.svg'), adaptive(logoText));
for (const image of [...icons.images, ...apple.images]) {
  const name = image.name.startsWith('apple-touch-icon') ? APPLE_ICON : image.name;
  await fs.writeFile(path.join(PUBLIC, name), image.contents);
}
