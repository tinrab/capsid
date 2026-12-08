import { createFileRoute } from '@tanstack/react-router';

import { appName } from '@/lib/shared';
import { source } from '@/lib/source';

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
          format: 'webp',
        });
      },
    },
  },
});
