import { createGetUrl } from 'fumadocs-core/source';

export const appName = 'Capsid';
export const docsRoute = '/docs';
export const docsImageRoute = '/og/docs';

export const repositoryUrl = 'https://github.com/tinrab/capsid';

export function getPageSourceUrl(path: string) {
  return `${repositoryUrl}/blob/main/www/docs/content/docs/${encodeURI(path)}`;
}

const getImageUrl = createGetUrl(docsImageRoute);

export function getPageImageUrl(page: { slugs: string[]; locale?: string }) {
  const segments = [...page.slugs, 'image.webp'];

  return { segments, url: getImageUrl(segments, page.locale) };
}
