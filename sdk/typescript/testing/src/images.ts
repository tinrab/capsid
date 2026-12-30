import { randomUUID } from 'node:crypto';

import { type Json, conflict, notFound } from './failure.ts';

type Files = Map<string, Buffer>;

interface Version {
  number: number;
  image: string;
  origin: Json;
  createdAt: number;
  files: Files;
}

interface Name {
  id: string;
  name: string;
  current: Version;
  versions: Version[];
}

// The images of a fake daemon, which are names with numbered versions. Each
// holds the files that its sandboxes start with.
export class FakeImages {
  private readonly names = new Map<string, Name>();

  private readonly project: string;

  constructor(project: string) {
    this.project = project;
  }

  // `tools` or `tools@3`; an image that no test made isn't here.
  private find(image: string): { name: Name; version: Version } {
    const [, base = image, number] = /^(.+)@(\d+)$/.exec(image) ?? [];
    const name = this.names.get(base);
    const version =
      number === undefined
        ? name?.current
        : name?.versions.find((found) => found.number === Number(number));
    if (name === undefined || version === undefined) {
      throw notFound(`image ${image}`);
    }
    return { name, version };
  }

  // What a sandbox of the image starts with.
  files(image: string): Files | undefined {
    return this.names.has(image.replace(/@\d+$/, '')) ? this.find(image).version.files : undefined;
  }

  // Makes the next version of a name.
  add(name: string, origin: Json, files: Files): Json {
    const known = this.names.get(name);
    const version: Version = {
      number: Math.max(0, ...(known?.versions ?? []).map(({ number }) => number)) + 1,
      image: `sha256:${randomUUID().replaceAll('-', '').repeat(2)}`,
      origin,
      createdAt: Date.now(),
      files: new Map(files),
    };
    if (known === undefined) {
      this.names.set(name, { id: randomUUID(), name, current: version, versions: [version] });
    } else {
      known.versions.unshift(version);
      known.current = version;
    }
    return this.tagged(name, version);
  }

  private tagged(name: string, { number, image }: Version): Json {
    return { name, number, image };
  }

  private version({ number, image, origin, createdAt, files }: Version): Json {
    const bytes = [...files.values()].reduce((sum, file) => sum + file.byteLength, 0);
    return { number, image, bytes, origin, created_at: createdAt };
  }

  private named({ id, name, current }: Name): Json {
    return {
      id,
      project: this.project,
      name,
      share: 'private',
      current: this.version(current),
    };
  }

  list(): Json {
    return { images: [...this.names.values()].map((name) => this.named(name)), requests: [] };
  }

  inspect(image: string): Json {
    const { name, version } = this.find(image);
    return {
      name: this.named(name),
      version: this.version(version),
      image: { manifest: { digest: version.image, bytes: 0 } },
    };
  }

  history(image: string): Json {
    const { name } = this.find(image);
    return {
      name: this.named(name),
      versions: name.versions.map((version) => this.version(version)),
    };
  }

  tag(image: string, name: string): Json {
    const { files } = this.find(image).version;
    return this.add(name, { kind: 'tag', image }, files);
  }

  rollback(image: string): Json {
    const { name, version } = this.find(image);
    const earlier = image.includes('@')
      ? version
      : name.versions.find(({ number }) => number < name.current.number);
    if (earlier === undefined) {
      throw conflict(`${image} has no version before its current one`);
    }
    name.current = earlier;
    return this.tagged(name.name, earlier);
  }

  remove(image: string): Json {
    const { name, version } = this.find(image);
    const removed = image.includes('@') ? [version] : name.versions;
    if (removed.length === name.versions.length) {
      this.names.delete(name.name);
    } else if (version === name.current) {
      throw conflict(`${image} is the current version of ${name.name}`);
    } else {
      name.versions = name.versions.filter((kept) => kept !== version);
    }
    return { versions: removed.map((gone) => this.tagged(name.name, gone)), steps: 0 };
  }
}
