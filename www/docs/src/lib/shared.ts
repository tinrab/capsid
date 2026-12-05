import { createGetUrl } from 'fumadocs-core/source';

export const appName = 'Capsid';
export const docsRoute = '/docs';
export const docsImageRoute = '/og/docs';

export const gitConfig = {
  user: 'tinrab',
  repo: 'capsid',
  branch: 'main',
  contentDir: 'www/docs/content/docs',
};

const getImageUrl = createGetUrl(docsImageRoute);

export function getPageImageUrl(page: { slugs: string[]; locale?: string }) {
  const segments = [...page.slugs, 'image.webp'];

  return { segments, url: getImageUrl(segments, page.locale) };
}
