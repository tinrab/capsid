// Writes the site's favicons into `public` from the logos in the repository's
// `assets`. Run it with `pnpm favicons` after the logos change, and commit the
// result.
import fs from 'node:fs/promises';
import path from 'node:path';

import { favicons } from 'favicons';

const ASSETS = path.join(import.meta.dirname, '..', '..', '..', 'assets');

const PUBLIC = path.join(import.meta.dirname, '..', 'public');

const PAPER = '#ffffff';

const ICON_SIZE = 512;

const APPLE_ICON = 'apple-touch-icon.png';

const APPLE_ICON_SIZE = 180;

// iOS rounds the corners of the whole square, so the mark keeps a margin.
const APPLE_LOGO_SIZE = 140;

const readLogo = async (name: string) =>
  (await fs.readFile(path.join(ASSETS, name), 'utf8')).trim();

const square = (size: number, ...content: string[]) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${size} ${size}">${content.join('')}</svg>\n`;

const withAttributes = (svg: string, attributes: string) =>
  svg.replace('<svg', `<svg ${attributes}`);

const dark = await readLogo('logo-dark.svg');
const light = await readLogo('logo-light.svg');

// Follows the browser's color scheme: the dark logo on a light background, and
// the light one on a dark background.
const favicon = square(
  ICON_SIZE,
  '<style>.light{display:none}@media (prefers-color-scheme:dark){.dark{display:none}.light{display:inline}}</style>',
  withAttributes(dark, 'class="dark"'),
  withAttributes(light, 'class="light"'),
);

const inset = (APPLE_ICON_SIZE - APPLE_LOGO_SIZE) / 2;
const appleSource = square(
  APPLE_ICON_SIZE,
  `<rect width="100%" height="100%" fill="${PAPER}"/>`,
  withAttributes(
    dark,
    `x="${inset}" y="${inset}" width="${APPLE_LOGO_SIZE}" height="${APPLE_LOGO_SIZE}"`,
  ),
);

const only = { android: false, appleStartup: false, windows: false, yandex: false };

const icons = await favicons(Buffer.from(square(ICON_SIZE, dark)), {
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
await fs.writeFile(path.join(PUBLIC, 'favicon.svg'), favicon);
for (const image of [...icons.images, ...apple.images]) {
  const name = image.name.startsWith('apple-touch-icon') ? APPLE_ICON : image.name;
  await fs.writeFile(path.join(PUBLIC, name), image.contents);
}
