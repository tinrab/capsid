import type { Duplex } from 'node:stream';

import { Internal } from './errors.ts';
import { encodeFrame, readFrames } from './frame.ts';
import type { ExitOutcome, SessionEvent, SessionInput, Size } from './generated/api.ts';
import { MAX_FRAME_BYTES, SESSION_CHUNK_BYTES } from './generated/constants.ts';

export type Output = { stderr: boolean; bytes: Uint8Array };

// How a command ended, and whether its time limit ended it.
export type Exit = { outcome: ExitOutcome; timedOut: boolean };

// A command attached over `capsid-exec-v1`: write to its input, read its
// output, and wait for how it exited. Closing it detaches; the command runs on.
export class Session {
  private readonly socket: Duplex;

  private readonly head: Buffer;

  // The offset of the next output byte, for `Process.attach` to go on from.
  offset: number;

  constructor(socket: Duplex, head: Buffer, offset = 0) {
    this.socket = socket;
    this.head = head;
    this.offset = offset;
  }

  private send(input: SessionInput) {
    this.socket.write(encodeFrame(Buffer.from(JSON.stringify(input))));
  }

  write(data: Uint8Array | string) {
    const bytes = typeof data === 'string' ? Buffer.from(data) : Buffer.from(data);
    for (let start = 0; start < bytes.byteLength; start += SESSION_CHUNK_BYTES) {
      const chunk = bytes.subarray(start, start + SESSION_CHUNK_BYTES);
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

  // The command's output as it comes, then how it exited.
  async *events(): AsyncGenerator<Output, Exit> {
    try {
      for await (const frame of readFrames(this.head, this.socket, MAX_FRAME_BYTES)) {
        const event = JSON.parse(frame.toString()) as SessionEvent;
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
            return { outcome: event.outcome, timedOut: event.timed_out ?? false };
          case 'error':
            throw new Internal(event.message);
          default:
            break;
        }
      }
    } finally {
      this.socket.destroy();
    }
    throw new Internal('the session ended before the command exited');
  }
}
