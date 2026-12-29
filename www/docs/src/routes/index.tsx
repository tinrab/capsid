import { createFileRoute, Link } from '@tanstack/react-router';
import { cn } from 'cn';
import { DynamicCodeBlock } from 'fumadocs-ui/components/dynamic-codeblock';
import { HomeLayout } from 'fumadocs-ui/layouts/home';
import { type KeyboardEvent, useRef, useState } from 'react';

import { Logo } from '@/components/logo';
import { baseOptions } from '@/lib/layout.shared';

export const Route = createFileRoute('/')({
  component: Home,
});

type Line = { kind: 'command' | 'output'; text: string };

type Example = {
  id: string;
  label: string;
  summary: string;
  guide: string;
  file?: { name: string; lang: string; code: string };
  session: Line[];
};

const command = (text: string): Line => ({ kind: 'command', text });
const output = (text: string): Line => ({ kind: 'output', text });

// Commands and outputs come from the guides each example links to, and the
// files are trimmed from theirs; keep them in step when a guide changes.
const examples: Example[] = [
  {
    id: 'sandboxes',
    label: 'Sandboxes',
    summary:
      'Start a sandbox for an agent with a ten-minute lifetime, copy code in, and run it. Checkpoint the sandbox and fork it to try several approaches from the same state.',
    guide: 'guides/run-untrusted-code',
    session: [
      command(
        'capsid run -d --name session-1 --lifetime 10m --memory-mib 512 \\\n    docker.io/library/python:3.13-slim -- sleep infinity',
      ),
      command('capsid cp main.py session-1:/root/main.py'),
      command('capsid exec session-1 -- timeout 30 python3 /root/main.py'),
      command('capsid checkpoint create session-1 --name ready'),
      command('capsid checkpoint fork ready --name idea --count 3'),
    ],
  },
  {
    id: 'services',
    label: 'Services',
    summary:
      'Declare a service in a manifest. Capsid keeps its replicas running, waits for them to pass the readiness check, and replaces them gradually when the manifest changes.',
    guide: 'guides/deploy-a-web-service',
    file: {
      name: 'web.toml',
      lang: 'toml',
      code: `name = "web"
kind = "service"
image = "docker.io/library/nginx:1.29-alpine"
replicas = 2
published_ports = ["0.0.0.0:8080:80"]

[readiness]
kind = "http"
port = 80
path = "/"`,
    },
    session: [
      command('capsid deploy web.toml'),
      command('capsid scale web --replicas 4'),
      command('capsid route put web --service web --port 80 --host web.example.com'),
    ],
  },
  {
    id: 'jobs',
    label: 'Jobs',
    summary:
      'Submit jobs to a group that runs a fixed number at a time. A job that fails is retried up to its attempt limit.',
    guide: 'guides/run-a-batch-of-jobs',
    file: {
      name: 'page.toml',
      lang: 'toml',
      code: `name = "page-1"
kind = "job"
image = "docker.io/library/alpine:3.22"
argv = ["/bin/sh", "-c", "echo page $PAGE; sleep 2"]

[environment]
PAGE = "1"

[job]
timeout_ms = 60000
retry = "on_failure"
max_attempts = 3`,
    },
    session: [
      command('capsid job-group create pages --concurrency 2'),
      command('capsid job-group submit pages page.toml'),
      command('capsid job-group wait pages'),
    ],
  },
  {
    id: 'functions',
    label: 'Functions',
    summary:
      'Write Python functions and deploy them from the same file. Each call runs in its own sandbox, with a timeout, retries, and a limit on how many sandboxes run at once.',
    guide: 'guides/deploy-python-functions',
    file: {
      name: 'texts.py',
      lang: 'python',
      code: `import capsidpy

app = capsidpy.App("texts")


@app.function(timeout=60, retries=2, max_sandboxes=20)
def count_words(text):
    return len(text.split())


if __name__ == "__main__":
    app.deploy()`,
    },
    session: [
      command('python3 texts.py'),
      command(`capsid function call texts-count-words '"one two three"'`),
      output('3'),
    ],
  },
  {
    id: 'scripts',
    label: 'Scripts',
    summary:
      'Deploy JavaScript handlers that run in V8 isolates, with CPU and memory limits per script. An edge route makes a script reachable from outside.',
    guide: 'guides/answer-http-requests-with-javascript',
    file: {
      name: 'index.js',
      lang: 'js',
      code: `export default {
  async fetch(request, env) {
    const name = new URL(request.url).searchParams.get('name') ?? 'world';
    return new Response(\`\${env.GREETING}, \${name}\\n\`);
  },
};`,
    },
    session: [
      command('capsid script deploy examples/scripts/hello'),
      command(`capsid script fetch hello '/?name=Ana'`),
      command('capsid route put hello --script hello'),
    ],
  },
  {
    id: 'durables',
    label: 'Durables',
    summary:
      'Give each key, such as a chat room or a customer, its own object with a SQLite database that persists between calls. In a cluster, writes are copied to other workers before a call returns.',
    guide: 'guides/give-each-user-a-sandbox',
    file: {
      name: 'rooms.py',
      lang: 'python',
      code: `import capsidpy

app = capsidpy.App("chat")


@app.durable(storage_mib=16, idle=30)
class Room:
    def __init__(self):
        self.storage.sql("CREATE TABLE IF NOT EXISTS messages (who, text)")

    def post(self, who, text):
        self.storage.sql("INSERT INTO messages VALUES (?, ?)", who, text)
        return self.storage.sql("SELECT count(*) AS n FROM messages")[0]["n"]


if __name__ == "__main__":
    app.deploy()
    print(Room.get("room-42").post.remote("ana", "hi"))`,
    },
    session: [command('python3 rooms.py'), output('1')],
  },
];

const facts = [
  {
    title: 'Isolation chosen per workload',
    text: 'Sandboxes run as Firecracker microVMs by default, each with its own kernel. A workload can use gVisor or Docker instead, trusted images can run as host processes, and JavaScript handlers run in V8 isolates inside a sandbox of their project.',
  },
  {
    title: 'One control plane',
    text: 'Every kind of workload shares the same projects, quotas, secrets, edge routes, events, and usage meters, managed through one CLI and API.',
  },
  {
    title: 'From one server to a cluster',
    text: 'Capsid starts on a single Linux server. Add workers when it fills up, and run three controllers so that losing one stops nothing.',
  },
];

const sections = [
  { title: 'Concepts', href: 'concepts', text: 'The kinds of workload and how they relate.' },
  { title: 'Guides', href: 'guides', text: 'Step-by-step instructions for one task each.' },
  { title: 'Reference', href: 'reference', text: 'Every command, manifest field, and limit.' },
  {
    title: 'Architecture',
    href: 'architecture',
    text: 'How the controllers, workers, and guests work.',
  },
];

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
      <main className="mx-auto flex w-full max-w-6xl flex-1 flex-col gap-20 px-5 pt-16 pb-24 md:px-8 md:pt-24">
        <section className="flex flex-col gap-6">
          <hgroup className="flex flex-col gap-3">
            <h1>
              <Logo className="h-14 md:h-20" />
            </h1>
            <p className="text-2xl font-medium tracking-tight text-balance md:text-3xl">
              Universal workload orchestrator
            </p>
          </hgroup>
          <p className="max-w-[62ch] text-lg leading-relaxed text-fd-muted-foreground">
            Capsid runs sandboxes for AI agents, services, batch jobs, Python functions, JavaScript
            handlers, and stateful objects on your own servers.
          </p>
          <div className="flex flex-wrap items-center gap-3">
            <Link
              to="/docs/$"
              params={{ _splat: 'quickstart' }}
              className="rounded-lg bg-fd-primary px-4 py-2 text-sm font-medium text-fd-primary-foreground transition-opacity hover:opacity-90 focus-visible:ring-2 focus-visible:ring-fd-ring focus-visible:ring-offset-2 focus-visible:ring-offset-fd-background focus-visible:outline-none"
            >
              Read the quickstart
            </Link>
            <Link
              to="/docs/$"
              params={{ _splat: 'installation' }}
              className="rounded-lg border px-4 py-2 text-sm font-medium transition-colors hover:bg-fd-accent focus-visible:ring-2 focus-visible:ring-fd-ring focus-visible:outline-none"
            >
              Install on a server
            </Link>
          </div>
        </section>

        <Examples />

        <section className="grid gap-x-10 gap-y-8 md:grid-cols-3">
          {facts.map((fact) => (
            <div key={fact.title} className="border-t pt-5">
              <h2 className="mb-2 font-semibold">{fact.title}</h2>
              <p className="text-sm leading-relaxed text-fd-muted-foreground">{fact.text}</p>
            </div>
          ))}
        </section>

        <nav
          aria-label="Documentation"
          className="grid gap-x-10 gap-y-6 sm:grid-cols-2 lg:grid-cols-4"
        >
          {sections.map((section) => (
            <div key={section.href} className="flex flex-col gap-1">
              <Link
                to="/docs/$"
                params={{ _splat: section.href }}
                className="font-medium underline decoration-fd-primary/50 underline-offset-4 hover:decoration-fd-primary focus-visible:rounded-sm focus-visible:ring-2 focus-visible:ring-fd-ring focus-visible:outline-none"
              >
                {section.title}
              </Link>
              <p className="text-sm text-fd-muted-foreground">{section.text}</p>
            </div>
          ))}
        </nav>
      </main>
    </HomeLayout>
  );
}

function Examples() {
  const [active, setActive] = useState(0);
  const tabs = useRef<(HTMLButtonElement | null)[]>([]);
  const example = examples[active];

  const select = (index: number) => {
    const next = (index + examples.length) % examples.length;
    setActive(next);
    tabs.current[next]?.focus();
  };

  const onKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    const moves: Record<string, number> = {
      ArrowRight: active + 1,
      ArrowLeft: active - 1,
      Home: 0,
      End: examples.length - 1,
    };
    if (event.key in moves) {
      event.preventDefault();
      select(moves[event.key]);
    }
  };

  return (
    <section aria-labelledby="examples-heading" className="flex flex-col gap-5">
      <h2 id="examples-heading" className="sr-only">
        What it looks like
      </h2>
      <div
        role="tablist"
        aria-label="Examples"
        className="-mx-5 flex [scrollbar-width:none] gap-1 overflow-x-auto overflow-y-hidden px-5 shadow-[inset_0_-1px_0_var(--color-fd-border)] md:mx-0 md:px-0"
      >
        {examples.map((item, index) => (
          <button
            key={item.id}
            ref={(element) => {
              tabs.current[index] = element;
            }}
            type="button"
            role="tab"
            id={`tab-${item.id}`}
            aria-selected={index === active}
            aria-controls={`panel-${item.id}`}
            tabIndex={index === active ? 0 : -1}
            onClick={() => setActive(index)}
            onKeyDown={onKeyDown}
            className={cn(
              'shrink-0 border-b-2 px-3 py-2.5 text-sm font-medium whitespace-nowrap transition-colors focus-visible:rounded-t-md focus-visible:bg-fd-accent focus-visible:outline-none',
              index === active
                ? 'border-fd-primary text-fd-foreground'
                : 'border-transparent text-fd-muted-foreground hover:text-fd-foreground',
            )}
          >
            {item.label}
          </button>
        ))}
      </div>

      <div
        role="tabpanel"
        id={`panel-${example.id}`}
        aria-labelledby={`tab-${example.id}`}
        className="flex flex-col gap-5"
      >
        <p className="max-w-[70ch] text-fd-muted-foreground">
          {example.summary}{' '}
          <Link
            to="/docs/$"
            params={{ _splat: example.guide }}
            className="font-medium whitespace-nowrap text-fd-foreground underline decoration-fd-primary/50 underline-offset-4 hover:decoration-fd-primary"
          >
            Read the guide
          </Link>
        </p>
        <div className={cn('grid min-w-0 gap-4', example.file && 'lg:grid-cols-[3fr_2fr]')}>
          {example.file && (
            <DynamicCodeBlock
              key={example.file.name}
              lang={example.file.lang}
              code={example.file.code}
              codeblock={{ title: example.file.name, className: 'my-0 min-w-0' }}
            />
          )}
          <Terminal lines={example.session} />
        </div>
      </div>
    </section>
  );
}

function Terminal({ lines }: { lines: Line[] }) {
  return (
    <figure className="min-w-0 self-start overflow-hidden rounded-xl border bg-fd-card">
      <figcaption className="border-b px-4 py-2 text-sm text-fd-muted-foreground">Shell</figcaption>
      <pre className="overflow-x-auto p-4 text-[13px] leading-6">
        <code>
          {lines.map((line, index) => (
            <span key={index} className="block">
              {line.kind === 'command' && (
                <>
                  <span aria-hidden className="text-fd-primary select-none">
                    ${' '}
                  </span>
                  {line.text}
                </>
              )}
              {line.kind === 'output' && (
                <span className="text-fd-muted-foreground">{line.text}</span>
              )}
            </span>
          ))}
        </code>
      </pre>
    </figure>
  );
}
