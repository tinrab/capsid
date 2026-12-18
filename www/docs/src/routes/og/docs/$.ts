import logo from '@assets/logo-light.svg?raw';
import { createFileRoute } from '@tanstack/react-router';
import { createElement } from 'react';

import { appName } from '@/lib/shared';
import { source } from '@/lib/source';

// The white mark, since the image has a dark background.
const ICON = `data:image/svg+xml;base64,${btoa(logo)}`;

const ICON_SIZE = 64;

export const Route = createFileRoute('/og/docs/$')({
  server: {
    handlers: {
      GET: async ({ params }) => {
        const slugs = (params._splat?.split('/') ?? []).filter((v) => v.length > 0).slice(0, -1);
        const page = source.getPage(slugs);
        if (!page) return new Response(undefined, { status: 404 });

        // The renderer loads a WebAssembly module, which the Worker can import but Node
        // cannot while the build prerenders pages; importing it here keeps it out of them.
        const { generateOGImage } = await import('fumadocs-ui/og/takumi');
        return generateOGImage({
          title: page.data.title,
          description: page.data.description,
          site: appName,
          icon: createElement('img', { src: ICON, width: ICON_SIZE, height: ICON_SIZE }),
          format: 'webp',
        });
      },
    },
  },
});
