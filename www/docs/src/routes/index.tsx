import { createFileRoute, Link } from '@tanstack/react-router';
import { HomeLayout } from 'fumadocs-ui/layouts/home';

import { baseOptions } from '@/lib/layout.shared';

export const Route = createFileRoute('/')({
  component: Home,
});

const example = `$ capsid run -d --name box docker.io/library/python:3.13-slim -- sleep infinity
box
$ capsid exec box -- python3 -c 'print("hello from a microVM")'
hello from a microVM`;

function Home() {
  return (
    <HomeLayout
      {...baseOptions()}
      links={[
        { text: 'Docs', url: '/docs' },
        { text: 'Guides', url: '/docs/guides' },
        { text: 'Architecture', url: '/docs/architecture' },
      ]}
    >
      <main className="flex flex-1 flex-col items-center justify-center gap-8 px-4 py-16">
        <div className="max-w-2xl text-center">
          <h1 className="mb-4 text-4xl font-semibold tracking-tight">Capsid</h1>
          <p className="text-lg text-fd-muted-foreground">
            Run Docker images in small virtual machines, each with its own kernel. Use them as
            sandboxes for AI agents, or for your services and jobs. Start with one server and add
            more when you need them.
          </p>
        </div>
        <pre className="w-full max-w-3xl overflow-x-auto rounded-lg border bg-fd-card p-4 text-[13px]">
          <code>{example}</code>
        </pre>
        <div className="flex gap-3">
          <Link
            to="/docs/$"
            params={{ _splat: 'quickstart' }}
            className="rounded-lg bg-fd-primary px-4 py-2 text-sm font-medium text-fd-primary-foreground"
          >
            Quickstart
          </Link>
          <Link
            to="/docs/$"
            params={{ _splat: 'guides' }}
            className="rounded-lg border px-4 py-2 text-sm font-medium"
          >
            Guides
          </Link>
        </div>
      </main>
    </HomeLayout>
  );
}
