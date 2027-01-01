import { randomUUID } from 'node:crypto';

import type {
  ImageHistory,
  ImageInspection,
  ImageList,
  NamedImage,
  RemovedImages,
  Tagged,
} from './generated/api.ts';
import { segment } from './route.ts';
import type { Transport } from './transport.ts';

// What `createSandbox` takes for this version, such as `tools@3`.
export function tagged({ name, number }: Tagged): string {
  return `${name}@${number}`;
}

// The names of images that the project sees, and their versions.
export class Images {
  private readonly transport: Transport;

  constructor(transport: Transport) {
    this.transport = transport;
  }

  async list(): Promise<NamedImage[]> {
    const { images } = await this.transport.call<ImageList>('GET', '/images');
    return images;
  }

  // An image by its name, by a version such as `tools@3`, or by its digest.
  inspect(image: string): Promise<ImageInspection> {
    return this.transport.call('GET', `/images/${segment(image)}`);
  }

  // The versions of a name, from the newest.
  history(name: string): Promise<ImageHistory> {
    return this.transport.call('GET', `/image-history/${segment(name)}`);
  }

  // Makes `image` the next version of `name`, and returns that version.
  async tag(image: string, name: string): Promise<string> {
    return tagged(
      await this.transport.call<Tagged>('POST', '/image-tags', {
        body: { request_id: randomUUID(), image, name },
      }),
    );
  }

  // Has a name lead to one of its versions again, such as `tools@3`, or without
  // a number to the one before its current one. Returns the version.
  async rollback(image: string): Promise<string> {
    return tagged(
      await this.transport.call<Tagged>('POST', '/image-rollbacks', {
        body: { request_id: randomUUID(), image },
      }),
    );
  }

  // Removes a name with all its versions, or one version, unless something
  // uses them.
  remove(image: string): Promise<RemovedImages> {
    return this.transport.call('POST', '/image-removals', { body: { image } });
  }
}
