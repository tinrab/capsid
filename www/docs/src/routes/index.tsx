import { createFileRoute, Link } from '@tanstack/react-router';
import { DynamicCodeBlock } from 'fumadocs-ui/components/dynamic-codeblock';
import { HomeLayout } from 'fumadocs-ui/layouts/home';
import { type KeyboardEvent, useRef, useState } from 'react';

import { cn } from '@/lib/cn';
import { baseOptions } from '@/lib/layout.shared';

export const Route = createFileRoute('/')({
  component: Home,
});

type Line = { kind: 'command' | 'output' | 'note'; text: string };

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
const note = (text: string): Line => ({ kind: 'note', text });

// Commands and outputs come from the guides each example links to; keep
// them in step when a guide changes.
const examples: Example[] = [
  {
    id: 'sandboxes',
    label: 'Sandboxes',
    summary:
      'Give an agent a VM that stops itself after ten minutes, run its code there, and fork the VM from a checkpoint to try three ideas at once.',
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
      'Describe a service in a file and deploy it. Scale it, update it without downtime, and put it behind a host name.',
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
      command('curl http://127.0.0.1:8080'),
      command('capsid scale web --replicas 4'),
      command('capsid route put web --service web --port 80 --host web.example.com'),
    ],
  },
  {
    id: 'functions',
    label: 'Functions',
    summary:
      'Deploy Python functions from a script. Each call runs in a fresh VM, with retries and a limit on how many run at once.',
    guide: 'guides/deploy-python-functions',
    file: {
      name: 'texts.py',
      lang: 'python',
      code: `import capsid

app = capsid.App("texts")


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
    id: 'durables',
    label: 'State per key',
    summary:
      'A durable class gives each key its own object with a SQLite database. In a cluster, writes are copied to other servers, and the object moves when its server is lost.',
    guide: 'guides/keep-state-per-key',
    file: {
      name: 'rooms.py',
      lang: 'python',
      code: `import capsid

app = capsid.App("chat")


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
  {
    id: 'clusters',
    label: 'More servers',
    summary:
      'Start on one server. When it is full, turn it into a cluster and add workers; the commands you already use stay the same.',
    guide: 'guides/add-workers',
    session: [
      command('sudo capsid cluster init --endpoint 10.0.0.10:7000'),
      command('sudo capsid cluster token --output /root/worker-1.json'),
      note('On the new server, with the token copied over:'),
      command(
        'sudo capsid node join --state-dir /var/lib/capsid-worker \\\n    --enrollment-file /root/worker-1.json',
      ),
      command('sudo capsid cluster nodes'),
    ],
  },
];

const facts = [
  {
    title: 'A kernel per sandbox',
    text: 'Each instance is a Firecracker microVM with its own kernel and disk, and no network until you allow it. The same commands can start gVisor sandboxes or Docker containers instead.',
  },
  {
    title: 'The images you already have',
    text: 'Capsid pulls OCI images from a registry and turns them into VM disks, so there is nothing to rebuild.',
  },
  {
    title: 'One server, then many',
    text: 'A single Linux server with KVM runs everything. Add workers later, or three controllers to survive losing one.',
  },
];

const sections = [
  { title: 'Concepts', href: 'concepts', text: 'What instances, workloads, and durables are.' },
  { title: 'Guides', href: 'guides', text: 'One task each, from start to finish.' },
  { title: 'Reference', href: 'reference', text: 'Every command, field, and limit.' },
  { title: 'Architecture', href: 'architecture', text: 'How the parts work inside.' },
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
          <h1 className="max-w-4xl text-4xl leading-[1.05] font-semibold tracking-tight text-balance md:text-6xl">
            Run any Docker image in its own virtual machine.
          </h1>
          <p className="max-w-[62ch] text-lg leading-relaxed text-fd-muted-foreground">
            Capsid starts Firecracker microVMs from ordinary container images, and manages them with
            one CLI: sandboxes for AI agents, services, jobs, Python functions, and state that lives
            with a key.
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
            <span className="text-sm text-fd-muted-foreground">
              Alpha, for x86-64 Linux with KVM.
            </span>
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
          className="grid gap-px overflow-hidden rounded-xl border bg-fd-border sm:grid-cols-2 lg:grid-cols-4"
        >
          {sections.map((section) => (
            <Link
              key={section.href}
              to="/docs/$"
              params={{ _splat: section.href }}
              className="flex flex-col gap-1 bg-fd-background p-5 transition-colors hover:bg-fd-accent/60 focus-visible:bg-fd-accent focus-visible:outline-none"
            >
              <span className="font-medium">{section.title}</span>
              <span className="text-sm text-fd-muted-foreground">{section.text}</span>
            </Link>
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
        className="-mx-5 flex gap-1 overflow-x-auto border-b px-5 md:mx-0 md:px-0"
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
              '-mb-px shrink-0 border-b-2 px-3 py-2.5 text-sm font-medium whitespace-nowrap transition-colors focus-visible:rounded-t-md focus-visible:bg-fd-accent focus-visible:outline-none',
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
        className="flex flex-col gap-5 lg:min-h-[30rem]"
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
              {line.kind === 'note' && (
                <span className="text-fd-muted-foreground select-none"># {line.text}</span>
              )}
            </span>
          ))}
        </code>
      </pre>
    </figure>
  );
}
