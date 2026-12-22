import { Internal } from './errors.ts';

// A frame's length is a big-endian u32 before its bytes.
const LENGTH_BYTES = 4;

export function encodeFrame(body: Uint8Array): Buffer {
  const length = Buffer.alloc(LENGTH_BYTES);
  length.writeUInt32BE(body.byteLength);
  return Buffer.concat([length, body]);
}

export function encodeFrames(bodies: Uint8Array[]): Buffer {
  return Buffer.concat(bodies.map(encodeFrame));
}

// The first frame's body and what comes after it, or undefined while the
// frame isn't whole.
function split(data: Buffer, limit: number): [body: Buffer, rest: Buffer] | undefined {
  if (data.byteLength < LENGTH_BYTES) {
    return undefined;
  }
  const length = data.readUInt32BE(0);
  if (length > limit) {
    throw new Internal(`a frame of ${length} bytes, over the limit of ${limit}`);
  }
  const end = LENGTH_BYTES + length;
  return data.byteLength < end ? undefined : [data.subarray(LENGTH_BYTES, end), data.subarray(end)];
}

export function decodeFrames(data: Buffer): Buffer[] {
  const bodies: Buffer[] = [];
  let left = data;
  while (left.byteLength > 0) {
    const found = split(left, data.byteLength);
    if (found === undefined) {
      throw new Internal('a frame is cut short');
    }
    bodies.push(found[0]);
    left = found[1];
  }
  return bodies;
}

// The frames of a stream that began with `head`, until it ends.
export async function* readFrames(
  head: Buffer,
  chunks: AsyncIterable<Buffer>,
  limit: number,
): AsyncGenerator<Buffer> {
  const source = chunks[Symbol.asyncIterator]();
  let buffer = head;
  while (true) {
    for (let found = split(buffer, limit); found !== undefined; found = split(buffer, limit)) {
      buffer = found[1];
      yield found[0];
    }
    const next = await source.next();
    if (next.done) {
      return;
    }
    buffer = Buffer.concat([buffer, next.value]);
  }
}
