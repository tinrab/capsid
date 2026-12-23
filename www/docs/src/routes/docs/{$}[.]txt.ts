import { createFileRoute } from '@tanstack/react-router';

import { serveMarkdown } from '@/lib/source';

export const Route = createFileRoute('/docs/{$}.txt')({
  server: {
    handlers: { GET: serveMarkdown },
  },
});
