import type { Duplex } from 'node:stream';

import { Internal } from './errors.ts';
import type { ExitOutcome, SessionEvent, SessionInput, Size } from './generated/api.ts';

// The protocol of an attached command, as `capsid_host::net::http::EXEC_PROTOCOL`.
export const EXEC_PROTOCOL = 'capsid-exec-v1';

// A frame's length is a big-endian u32 before its JSON, at most 64 KiB.
const MAX_FRAME_BYTES = 64 * 1024;

const LENGTH_BYTES = 4;

// The most input bytes one frame carries, as the CLI sends them.
const CHUNK_BYTES = 4096;

export type Output = { stderr: boolean; bytes: Uint8Array };

// A command attached over `capsid-exec-v1`: write to its input, read its
// output, and wait for how it exited. Closing it detaches; the command runs on.
export class Session {
  private readonly socket: Duplex;

  private buffer: Buffer;

  // The offset of the next output byte, which `reattach` starts from.
  offset: number;

  constructor(socket: Duplex, head: Buffer, offset = 0) {
    this.socket = socket;
    this.buffer = head;
    this.offset = offset;
  }

  private send(input: SessionInput) {
    const body = Buffer.from(JSON.stringify(input));
    const length = Buffer.alloc(LENGTH_BYTES);
    length.writeUInt32BE(body.byteLength);
    this.socket.write(Buffer.concat([length, body]));
  }

  write(data: Uint8Array | string) {
    const bytes = typeof data === 'string' ? Buffer.from(data) : Buffer.from(data);
    for (let start = 0; start < bytes.byteLength; start += CHUNK_BYTES) {
      const chunk = bytes.subarray(start, start + CHUNK_BYTES);
      this.send({ kind: 'data', bytes: chunk.toString('base64') });
    }
  }

  // Ends the command's standard input.
  end() {
    this.send({ kind: 'eof' });
  }

  resize(size: Size) {
    this.send({ kind: 'resize', size });
  }

  signal(signal: number) {
    this.send({ kind: 'signal', signal });
  }

  close() {
    this.socket.destroy();
  }

  private async frame(chunks: AsyncIterator<Buffer>): Promise<SessionEvent | undefined> {
    while (true) {
      if (this.buffer.byteLength >= LENGTH_BYTES) {
        const length = this.buffer.readUInt32BE(0);
        if (length === 0 || length > MAX_FRAME_BYTES) {
          throw new Internal('internal', `a session frame of ${length} bytes`);
        }
        if (this.buffer.byteLength >= LENGTH_BYTES + length) {
          const body = this.buffer.subarray(LENGTH_BYTES, LENGTH_BYTES + length);
          this.buffer = this.buffer.subarray(LENGTH_BYTES + length);
          return JSON.parse(body.toString()) as SessionEvent;
        }
      }
      const next = await chunks.next();
      if (next.done) {
        return undefined;
      }
      this.buffer = Buffer.concat([this.buffer, next.value]);
    }
  }

  // The command's output as it comes, then how it exited.
  async *events(): AsyncGenerator<Output, ExitOutcome> {
    const chunks = this.socket[Symbol.asyncIterator]() as AsyncIterator<Buffer>;
    try {
      while (true) {
        const event = await this.frame(chunks);
        if (event === undefined) {
          throw new Internal('internal', 'the session ended before the command exited');
        }
        switch (event.kind) {
          case 'data': {
            const bytes = Buffer.from(event.bytes, 'base64');
            this.offset = event.offset + bytes.byteLength;
            yield { stderr: event.stderr, bytes };
            break;
          }
          case 'gap':
            this.offset = event.offset;
            break;
          case 'exit':
            return event.outcome;
          case 'error':
            throw new Internal('internal', event.message);
          default:
            break;
        }
      }
    } finally {
      this.socket.destroy();
    }
  }
}
